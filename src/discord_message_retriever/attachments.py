"""Capture message attachments as compressed AVIF, in two decoupled stages.

Discord's CDN links are signed and expire about a day after they are issued, so there is
no back-filling an old log: attachments have to be pulled during the run that fetched the
messages, while the URLs are still valid. Downloading is therefore urgent; compressing is
not - the moment the bytes are on local disk, the clock stops.

The design follows that asymmetry:

  1. DOWNLOAD, interleaved with the message walk. A small thread pool spends signed URLs
     as pages arrive, hashing each attachment and spooling the bytes into
     `<dir>_to_be_compressed/` under their digest. Videos are reduced to a first-frame PNG
     (ffmpeg reads the URL directly, so the file itself is never transferred) and spooled
     the same way. Anything that is neither image nor video needs no compression and goes
     straight into the blob store.

  2. COMPRESS, whenever convenient. A process pool sweeps the spool and encodes each entry
     to AVIF in the store, deleting the spool copy once its fate is settled. Nothing in
     this stage touches the network, so it can be interrupted and resumed at any point with
     zero loss - re-running `discord-attachment-compress` always converges on an empty
     spool.

Storage is content-addressed. A blob lives at `<dir>/blobs/ab/abcd….avif`, named by the
SHA256 of the bytes that were *downloaded* rather than of the AVIF they become - so an
encoder upgrade cannot churn a single key, and "have we already compressed this?" is
answerable before a core is spent on it. The same image posted by two people is therefore
transferred twice (Discord's CDN offers no validator, so a duplicate cannot be recognised
before it arrives) but encoded and stored once.

That takes the attribution out of the filenames: a blob's name says what it contains and
not who posted it. So an append-only index beside the store, `<dir>.index.jsonl`, maps
attachment id -> digest. It is the first thing here that is a source of truth rather than
an optimisation, and two properties keep it from becoming a data-loss bug: entries are
appended only after the bytes are committed, so a crash leaves a blob nobody claims rather
than a claim with no blob; and it is authoritative for attribution but only advisory for
resume, so losing it costs bandwidth rather than data.
`discord-attachment-verify` reports either kind of inconsistency.

Compression is best-effort, never a condition of keeping the file. An image the encoder
will not take is stored unchanged instead, under a suffix sniffed from its own bytes - the
bytes are already downloaded, and the link they came from is dead by tomorrow, so
discarding them would lose the attachment for good. Saving something always beats saving
nothing.
"""

import argparse
import contextlib
import functools
import hashlib
import io
import itertools
import json
import os
import queue
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import uuid
from array import array
from bisect import bisect_left
from collections import Counter
from concurrent.futures import FIRST_COMPLETED
from concurrent.futures import wait as futures_wait
from dataclasses import dataclass

import httpx
from alive_progress import alive_bar
from loguru import logger
from PIL import Image, ImageOps

from discord_message_retriever import bounded, throttle

# Squoosh's "effort" slider counts the other way from Pillow's `speed`: effort 8 is
# speed 2. Quality maps straight through. These are the settings validated by eye on
# squoosh.app, so they are the defaults rather than something to tune for throughput.
DEFAULT_QUALITY = 40
DEFAULT_SPEED = 2

# Attachment bytes are held in memory to be decoded, so a cap keeps one absurd upload
# from dominating a run. Videos are exempt: they are never downloaded whole.
DEFAULT_MAX_BYTES = 50 * 1024 * 1024

# Attachments are fetched straight from the CDN, where the `hm` HMAC in the query string
# is the credential. No Discord token is involved, which is what lets the download
# threads and the compress subprocesses work without any shared session state.
# `read` bounds a silent connection - no bytes at all - per attempt. A connection that
# trickles bytes resets it forever, which is what bounded.Deadline exists to catch.
CDN_TIMEOUT = httpx.Timeout(connect=5.0, read=20.0, write=20.0, pool=20.0)
DOWNLOAD_CHUNK = 64 * 1024

# How many attempts one CDN fetch gets before it is recorded as failed. A multi-day run
# sees the occasional transport-level blip - a DNS lookup that briefly fails, a reset
# connection - that a moment's wait recovers; giving up after a single attempt turned
# every one of those into a permanently lost attachment. Kept small and fast: this is for
# absorbing a sub-second hiccup, not for waiting out a real outage.
DOWNLOAD_MAX_ATTEMPTS = 3
DOWNLOAD_RETRY_BASE = 1.0
# A 429 or 5xx is the CDN saying "not now" about a URL that is still good, so it is retried
# this many times. The cap is what lets all of them fit inside one bounded.Deadline.
DOWNLOAD_STATUS_RETRIES = 10
DOWNLOAD_RETRY_CAP = 5.0

# Downloads are I/O, not CPU, so this is a socket count rather than a core count. Eight
# concurrent fetches drain far faster than the rate-limited message walk produces work,
# which is the property that keeps the walk from ever waiting on this pool.
DEFAULT_DOWNLOAD_WORKERS = 8

# submit() never blocks: a job that cannot start yet simply queues, so a slow or stalled
# CDN can never stall the message walk behind it. A queued job is a few hundred bytes and
# its signed URL is good for about a day, so the queue costs nothing worth bounding - but
# a growing one is worth saying out loud, once it passes this many and then at most
# every BACKLOG_WARN_INTERVAL seconds.
BACKLOG_WARN_AT = 16 * DEFAULT_DOWNLOAD_WORKERS
BACKLOG_WARN_INTERVAL = 60.0

# How long an abandoned run waits for downloads already in flight. The rescue file is
# written before this wait begins, so giving up on them loses nothing; letting them land
# just saves the rescue run the work. Module-level so tests can shrink it.
DOWNLOAD_ABANDON_GRACE = 10.0

# ffmpeg gets one shot at producing a frame. Reading a frame means range-requesting a
# small prefix of the file, so anything slower than this is a stall, not real work.
FFMPEG_TIMEOUT = 120
# How often a running ffmpeg is checked against its deadline and the pool's stop flag.
FFMPEG_POLL = 0.25

# How old a staging file must be before it is assumed abandoned. A `.part` being written
# right now is minutes old at most; an hour is far past any live writer.
STALE_PARTIAL_AGE = 60 * 60

# The longest the compress stage waits on its workers before looking up again. Bounded so
# a Ctrl-C is acted on promptly however long the encode in hand takes, including where a
# blocking wait cannot be interrupted at all.
COMPRESS_POLL = 0.5

# How long an interrupted compress stage waits for the workers it killed to exit. A
# process that is still exiting holds its files open, and Windows will not delete an open
# file - so this is what lets the interrupt remove what they were writing.
WORKER_REAP_TIMEOUT = 5.0

# Discord leaves content_type null on a fair number of older uploads - in one 19,835
# message log, 15 of the 16 such attachments were video. Falling back to the extension is
# what stops those being downloaded in full as "unknown" files.
IMAGE_EXTENSIONS = {
    ".apng", ".avif", ".bmp", ".gif", ".heic", ".heif", ".jfif", ".jpeg", ".jpg",
    ".png", ".tif", ".tiff", ".webp",
}  # fmt: skip
VIDEO_EXTENSIONS = {
    ".3gp", ".avi", ".flv", ".m4v", ".mkv", ".mov", ".mp4", ".mpeg", ".mpg", ".qt",
    ".webm", ".wmv",
}  # fmt: skip

# Content types that carry no information, so the extension decides instead.
GENERIC_CONTENT_TYPES = {"", "application/octet-stream", "binary/octet-stream"}

# One store for everything, across every run and every guild. Blobs are named by the hash
# of their contents, so two runs of the same guild - or runs of different guilds that
# happen to share an image - converge on the same file rather than colliding.
DEFAULT_ATTACHMENT_DIR = "attachments"

# Blobs live one level down, so the store can hold its own subdirectories without them
# being mistaken for attachments by anything that lists the top level.
BLOB_DIR = "blobs"

# Writes into the store are staged here, not beside the blob they will become. The blob
# tree is 256 shards that grow without limit, so a staging file abandoned beside its blob
# could only be found again by walking the whole store; here, finding every one of them is
# one listing of a directory that holds nothing but writes in progress.
STAGING_DIR = ".staging"

# Pillow's format names are not all usable as suffixes. Only the ones that differ need
# listing; anything else becomes its lowercased format name.
SNIFFED_EXTENSIONS = {
    "JPEG": ".jpg",
    "JPEG2000": ".jp2",
    "TIFF": ".tif",
    "MPO": ".jpg",
    "PPM": ".ppm",
}

STATUS_OK = "ok"
# Raw bytes safely on local disk, awaiting the compress stage. Once a job reaches this
# state its expiring URL no longer matters.
STATUS_DOWNLOADED = "downloaded"
# An image that would not convert, stored as-is instead. Losing an attachment because the
# encoder disliked it would be the worst possible outcome: the bytes are already in hand,
# and the CDN link they came from will not work tomorrow.
STATUS_ORIGINAL = "kept-original"
# Downloaded, hashed, and found to be bytes the store already holds. The URL was spent -
# there is no way to know a duplicate without fetching it - but the encode and the write
# were not, which is the whole return on content addressing.
STATUS_DEDUPED = "duplicate"
STATUS_EXISTS = "skipped-exists"
STATUS_TOO_LARGE = "skipped-too-large"
STATUS_NO_FFMPEG = "skipped-no-ffmpeg"
STATUS_FAILED = "failed"

# Which outcomes put something in the store worth recording. The two skips are absent on
# purpose: raising --attachment-max-bytes, or installing ffmpeg, and re-running must still
# fetch what those passed over, and an index entry would make them unreachable forever.
# STATUS_DEDUPED must be here - it is the only thing that re-records an entry lost to a
# crash, and without it such an attachment stays unattributed for good.
REF_STATUSES = frozenset({STATUS_OK, STATUS_DOWNLOADED, STATUS_ORIGINAL, STATUS_DEDUPED})


@dataclass(frozen=True)
class AttachmentSettings:
    """Everything a worker needs. Frozen so it pickles cleanly into subprocesses."""

    quality: int = DEFAULT_QUALITY
    speed: int = DEFAULT_SPEED
    max_bytes: int = DEFAULT_MAX_BYTES
    workers: int = 0
    # libaom threads *per encode*. One thread each keeps N workers off each other's
    # cores; see run_compress_phase for why that beats fewer, wider encodes.
    max_threads: int = 1
    have_ffmpeg: bool = True


def classify(attachment):
    """Sort an attachment into "image", "video" or "other".

    Trusts content_type when it says something useful and falls back to the filename
    extension when it does not, so a .mov with a null content_type is still recognised as
    video instead of being downloaded whole as an unknown blob.
    """
    content_type = (attachment.get("content_type") or "").lower().split(";")[0].strip()

    if content_type not in GENERIC_CONTENT_TYPES:
        if content_type.startswith("image/"):
            return "image"
        if content_type.startswith("video/"):
            return "video"
        return "other"

    extension = os.path.splitext(attachment.get("filename") or "")[1].lower()
    if extension in IMAGE_EXTENSIONS:
        return "image"
    if extension in VIDEO_EXTENSIONS:
        return "video"
    return "other"


def message_attachments(message):
    """Every attachment `message` carries: its own, then those of anything it forwards.

    A forward's own list is empty. What it forwards rides in `message_snapshots`, each
    attachment there with a signed URL of its own.
    """
    yield from message.get("attachments") or []
    for snapshot in message.get("message_snapshots") or []:
        yield from (snapshot.get("message") or {}).get("attachments") or []


def collect_jobs(message):
    """Build one job dict per attachment on `message`. Returns [] when there are none.

    A forwarded attachment is filed under the forwarding message's own ids, since that is
    the message a later refetch has to ask for.
    """
    jobs = []
    message_id = message.get("id")
    if not message_id:
        return jobs
    channel_id = message.get("channel_id")

    for attachment in message_attachments(message):
        url = attachment.get("url")
        attachment_id = attachment.get("id")
        if not url or not attachment_id:
            continue
        jobs.append(
            {
                "message_id": str(message_id),
                "attachment_id": str(attachment_id),
                "channel_id": str(channel_id) if channel_id else "",
                "url": url,
                "filename": attachment.get("filename") or "",
                "size": attachment.get("size") or 0,
                "kind": classify(attachment),
            }
        )
    return jobs


_ATTACHMENT_URL_CHANNEL = re.compile(r"/attachments/(\d+)/\d+/")


def channel_id_from_url(url):
    """The channel id embedded in a Discord CDN attachment URL, or None.

    The path is `.../attachments/{channel_id}/{attachment_id}/{filename}` and never
    expires - only the `ex`/`is`/`hm` signature in the query string does - so this still
    works on a URL whose signature is long dead. It exists for jobs saved before
    `collect_jobs` started recording `channel_id` directly: an old `.failed.jsonl` or
    `.rescue.jsonl` file has no such field, only the URL it was found in.
    """
    match = _ATTACHMENT_URL_CHANNEL.search(url or "")
    return match.group(1) if match else None


def refresh_job_url(job, fetch_message):
    """Ask Discord for a live copy of `job`'s message and pull a freshly signed URL from it.

    Returns an updated job, or None if the attachment cannot be recovered this way - the
    message was deleted, the channel is no longer readable, or the attachment itself is
    gone from the message (an edit can drop one, though not the case that motivated this:
    a signed URL simply outliving the ~24h Discord gives it before the run that could have
    used it ever got to it).

    `fetch_message(channel_id, message_id)` is injected rather than imported: this module
    has no Discord client of its own, and the common case - a job whose stored URL is
    still valid - never needs one.
    """
    tag = f"Attachment {job['attachment_id']} ({job.get('filename') or 'unnamed'})"
    channel_id = job.get("channel_id") or channel_id_from_url(job.get("url"))
    if not channel_id:
        logger.warning(f"{tag}: no channel id on the job or embedded in its URL - cannot ask Discord to refresh it")
        return None
    message = fetch_message(channel_id, job["message_id"])
    if not message:
        logger.info(f"{tag}: message {job['message_id']} could not be refetched - deleted, or the channel is no longer readable")
        return None
    for attachment in message_attachments(message):
        if str(attachment.get("id")) == job["attachment_id"]:
            fresh_url = attachment.get("url")
            if not fresh_url:
                logger.warning(f"{tag}: message {job['message_id']} refetched fine but its own attachment record has no url")
                return None
            return {**job, "channel_id": channel_id, "url": fresh_url}
    logger.info(f"{tag}: message {job['message_id']} refetched fine, but no longer carries this attachment (likely edited)")
    return None


def verbatim_extension(filename):
    """A safe extension for a file saved as-is, defaulting to .bin."""
    extension = os.path.splitext(filename or "")[1].lower()
    # Extensions are attacker-controlled; anything odd becomes .bin rather than being
    # trusted into a filename.
    if 1 < len(extension) <= 10 and extension[1:].isalnum():
        return extension
    return ".bin"


def spool_dir(outdir):
    """Where downloaded-but-not-yet-compressed bytes wait, beside the store."""
    return f"{os.path.normpath(outdir)}_to_be_compressed"


def spool_path(digest, outdir):
    """Where bytes hashing to `digest` wait for compression.

    Named by the digest and nothing else - no extension. The name has to be a pure
    function of the content or duplicates miss each other: the same image arriving as
    `a.jpg` and `a.jpeg` would otherwise spool twice and be encoded twice, which is the
    exact waste content addressing exists to remove. The compress stage has the bytes in
    hand, so it can work out a fallback suffix itself if the encoder refuses them.
    """
    return os.path.join(spool_dir(outdir), digest)


def spooled_files(outdir):
    """Every spool entry awaiting compression, as full paths.

    Staging files (`*.part`) and dotfiles (.DS_Store and friends) are not work. The order
    is the directory's, which under content addressing is arbitrary rather than
    chronological - spool entries are independent, so nothing depends on it.
    """
    directory = spool_dir(outdir)
    try:
        names = sorted(os.listdir(directory))
    except FileNotFoundError:
        return []
    return [os.path.join(directory, name) for name in names if not name.endswith(".part") and not name.startswith(".")]


def largest_first(paths):
    """`paths` reordered so the slowest encodes are handed out first.

    With one libaom thread per encode, a sweep's wall time is set by whichever large image
    is still running after the rest have finished - on a many-core machine most cores sit
    idle through that tail. Starting the big ones first lets the small ones fill in around
    them. Pixel count, read from the header without decoding, predicts encode time far
    better than file size (a small JPEG can hold more pixels than a large PNG); size is
    only the fallback for anything Pillow cannot open.
    """

    def cost(path):
        try:
            with Image.open(path) as image:
                return image.width * image.height
        except Exception:  # noqa: BLE001 - an unreadable file still needs a place in line
            try:
                return os.path.getsize(path)
            except OSError:
                return 0

    return sorted(paths, key=cost, reverse=True)


# --- content addressing ---------------------------------------------------------------


def digest_of(raw):
    """The SHA256 hex digest that identifies `raw` in the store.

    The digest is always of the bytes that were *downloaded*, never of the AVIF they
    become. Two consequences worth knowing: an encoder upgrade cannot churn a single key,
    and "have we already compressed this?" is answerable before spending a core on it.

    For a video the downloaded bytes are ffmpeg's extracted frame rather than the video
    itself, which is never transferred. So video keys are only stable for as long as the
    ffmpeg build is: a different libpng could hash the same frame differently. Images are
    unaffected, and a re-posted video costs a frame extraction either way, since its key
    is unknowable without one.

    Every empty attachment shares one digest. That is correct - they are identical - and
    not worth special-casing.
    """
    return hashlib.sha256(raw).hexdigest()


def blob_dir(outdir):
    """Where content-addressed blobs live under `outdir`."""
    return os.path.join(outdir, BLOB_DIR)


def blob_path(digest, ext, outdir):
    """Where the blob for `digest` lives, sharded by its first two hex characters.

    256 directories of a few thousand entries each, rather than one directory with
    millions - the flat layout this replaces was already at the edge of what tools can
    list, and the archive is planned to be a thousand times larger.
    """
    return os.path.join(blob_dir(outdir), digest[:2], f"{digest}{ext}")


def staging_dir(outdir):
    """Where writes into the blob store are staged before they are published."""
    return os.path.join(outdir, STAGING_DIR)


def resolve_blob(digest, source_ext, outdir):
    """The stored blob for `digest`, or None if it is not in the store yet.

    Exactly two candidates, never more. Whether a blob is the encoded `.avif` or the
    original kept under its own suffix is decided by the compress stage, long after the
    download stage recorded the attachment - which is why an index entry holds the
    *source* extension rather than the stored one. The source extension is knowable the
    moment the bytes arrive, so both candidates can be rebuilt from an index line alone,
    without having the bytes in hand.
    """
    for ext in (".avif", source_ext):
        candidate = blob_path(digest, ext, outdir)
        if os.path.exists(candidate):
            return candidate
    return None


def index_path(outdir):
    """Where the id -> digest map lives, beside the store it describes."""
    return f"{os.path.normpath(outdir)}.index.jsonl"


def sniff_extension(raw):
    """The extension a kept-original of `raw` should carry, decided purely by the bytes.

    Purely, with no filename fallback, because two stages have to agree on it: the
    download stage records it, and the compress stage - which has only the bytes, the
    spool entry having no filename left by design - has to rebuild the same answer or the
    blob it wrote is invisible to every later lookup.

    That also protects dedup. Keying on the filename would put the same image arriving as
    `a.jpg` and as `a.jpeg` under two names and store it twice, silently. Pillow's format
    registry answers for anything it can open; bytes it cannot identify become `.bin`,
    which is honest - if neither Pillow nor ffmpeg can read them, we do not know what
    they are.
    """
    with contextlib.suppress(Exception):
        with Image.open(io.BytesIO(raw)) as image:
            fmt = (image.format or "").upper()
        if fmt:
            return SNIFFED_EXTENSIONS.get(fmt, f".{fmt.lower()}")
    return ".bin"


class AttachmentIndex:
    """Which attachments are already stored, and which blob holds each.

    Content addressing takes this answer out of the filenames. `blobs/ab/abcd….avif` says
    what it contains but not who posted it, so the id -> digest mapping has to be written
    down somewhere, and that makes this the first thing in the project that is a source of
    truth rather than an optimisation: lose a line and an attachment's identity is gone for
    good, because the CDN link that could re-derive it stopped working within a day.

    Two properties keep that from being a data-loss bug wearing a dedup fix's clothing:

      - Entries are appended *after* the bytes are committed, never before. A crash
        therefore leaves a blob nobody claims - detectable, bytes intact - rather than a
        claim with no blob, which resume would trust forever. The exposure is what finished
        since the last page rather than the length of the run, because results are drained
        once per page of messages.
      - It is authoritative for attribution but only advisory for resume. A missing entry
        costs a re-download and a re-hash, which the duplicate check then recognises, so a
        corrupt or deleted index costs bandwidth rather than data - and
        `discord-attachment-verify` can rebuild what is missing from the store itself.

    Keyed on attachment_id alone. It is a snowflake, so globally unique; the message id in
    the old filenames was there for legibility, not identity. Held as a sorted array of
    uint64 rather than a set of strings, which at a few million attachments is the
    difference between about 22 MB and about half a gigabyte.
    """

    def __init__(self, path, keys=None):
        self.path = path
        self._keys = keys if keys is not None else array("Q")
        self._added = set()
        self._handle = None

    @classmethod
    def load(cls, outdir):
        """Read the index for `outdir`, tolerating damage.

        A line that will not parse is skipped rather than fatal: the file is appended to
        while a run is in flight, so the last line of an interrupted one may be torn, and
        one lost entry costs a re-download.
        """
        path = index_path(outdir)
        keys = array("Q")
        skipped = 0
        try:
            handle = open(path, encoding="utf-8")  # noqa: SIM115 - closed by the with below
        except FileNotFoundError:
            return cls(path)
        except OSError as exc:
            logger.warning(f"Ignoring unreadable {path} ({exc}); nothing will be skipped")
            return cls(path)

        with handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    attachment_id = int(json.loads(line)["attachment_id"])
                except json.JSONDecodeError, KeyError, TypeError, ValueError:
                    skipped += 1
                    continue
                keys.append(attachment_id)

        if skipped:
            logger.warning(f"Skipped {skipped} unusable line(s) in {path}")
        # Sorted once so membership is a bisect rather than a scan.
        return cls(path, array("Q", sorted(keys)))

    def __contains__(self, attachment_id):
        try:
            key = int(attachment_id)
        except TypeError, ValueError:
            return False
        if key in self._added:
            return True
        position = bisect_left(self._keys, key)
        return position < len(self._keys) and self._keys[position] == key

    def __len__(self):
        return len(self._keys) + len(self._added)

    def append(self, record):
        """Record one attachment, flushed immediately.

        Opened lazily so a run that stores nothing leaves no index behind, and flushed
        per line because a multi-day run must not buffer the only durable record of what
        it fetched. One `write` of a short line under O_APPEND is atomic on a local
        filesystem, so concurrent runs sharing a store cannot tear each other's lines.
        """
        if self._handle is None:
            parent = os.path.dirname(self.path)
            if parent:
                os.makedirs(parent, exist_ok=True)
            self._handle = open(self.path, "a", encoding="utf-8")  # noqa: SIM115 - closed in close()
        self._handle.write(f"{json.dumps(record)}\n")
        self._handle.flush()
        with contextlib.suppress(TypeError, ValueError):
            self._added.add(int(record["attachment_id"]))

    def close(self):
        """Close the handle. Idempotent."""
        if self._handle is not None:
            with contextlib.suppress(OSError):
                self._handle.close()
            self._handle = None


def iter_index(outdir):
    """Every usable index record for `outdir`, in file order.

    Streamed rather than materialised: at archive scale this file is measured in hundreds
    of megabytes, and every consumer so far only needs one record at a time.
    """
    try:
        handle = open(index_path(outdir), encoding="utf-8")  # noqa: SIM115 - closed below
    except OSError:
        return
    with handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(record, dict) and record.get("attachment_id"):
                yield record


def _download(url, max_bytes):
    """Fetch `url` into memory, refusing to buffer more than `max_bytes`.

    Returns the bytes, or None if the response ran past the cap - streaming means an
    oversized attachment is abandoned partway rather than fully transferred first.

    Retries a transport-level failure - a dropped connection, a DNS lookup that briefly
    fails - a few times with a short backoff before giving up, and a 429 or 5xx for longer,
    waiting as long as `retry-after` asks. Any other error status (a dead or invalid signed
    URL, most often) is not retried here: hitting the same URL again cannot fix that, only
    a freshly signed one can.
    """
    # One wall-clock budget across every attempt and every retry pause: however the CDN
    # misbehaves, this call returns or raises within it (plus at most one read timeout).
    deadline = bounded.Deadline()
    for attempt in range(1, DOWNLOAD_STATUS_RETRIES + 2):
        deadline.check()
        wait = min(DOWNLOAD_RETRY_BASE * 2 ** (attempt - 1), DOWNLOAD_RETRY_CAP)
        try:
            with (
                httpx.Client(timeout=CDN_TIMEOUT, follow_redirects=True) as client,
                client.stream("GET", url) as response,
            ):
                if response.status_code != 429 and response.status_code < 500:
                    response.raise_for_status()
                    return bounded.read_capped(response, max_bytes, deadline, DOWNLOAD_CHUNK)
                retry_after = throttle.retry_after_seconds(response.headers)
                if retry_after > 0:
                    wait = retry_after
                # Out of retries, or told to wait past the deadline: the status is the failure.
                if attempt > DOWNLOAD_STATUS_RETRIES or wait > deadline.remaining():
                    response.raise_for_status()
        except httpx.TransportError:
            if attempt >= DOWNLOAD_MAX_ATTEMPTS:
                raise
        bounded.pause(min(wait, max(deadline.remaining(), 0)))


def _first_frame_png(source, stdin_bytes=None):
    """Extract one frame as PNG via ffmpeg, from a URL or from bytes on stdin.

    Handing ffmpeg the URL directly is the whole reason videos never get downloaded: it
    range-requests only as much of the file as it needs to decode the first frame, so a
    300 MB upload costs a few MB of transfer.
    """
    if stdin_bytes is None:
        command = ["ffmpeg", "-nostdin", "-loglevel", "error", "-i", source]
    else:
        command = ["ffmpeg", "-loglevel", "error", "-i", "pipe:0"]
    command += ["-frames:v", "1", "-f", "image2pipe", "-vcodec", "png", "pipe:1"]

    # Popen rather than run(timeout=...): the wait is sliced so a stopping pool kills
    # ffmpeg within a fraction of a second instead of sitting out the whole timeout.
    process = subprocess.Popen(
        command,
        stdin=subprocess.PIPE if stdin_bytes is not None else subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    deadline = bounded.Deadline(FFMPEG_TIMEOUT)
    pending_input = stdin_bytes
    try:
        while True:
            try:
                stdout, stderr = process.communicate(input=pending_input, timeout=FFMPEG_POLL)
                break
            except subprocess.TimeoutExpired:
                pending_input = None  # already being written; communicate() keeps feeding it
                deadline.check("ffmpeg frame extraction")
    except BaseException:
        process.kill()
        with contextlib.suppress(Exception):
            process.communicate(timeout=5)
        raise
    if process.returncode != 0 or not stdout:
        detail = stderr.decode("utf-8", errors="replace").strip().splitlines()
        raise RuntimeError(detail[-1] if detail else f"ffmpeg exited {process.returncode}")
    return stdout


def _normalise(image):
    """Coerce a decoded image into a mode AVIF can store, keeping alpha where present."""
    # Animated GIF and WebP land here too; frame 0 is the thumbnail we want.
    with contextlib.suppress(AttributeError, EOFError, ValueError):
        image.seek(0)
    # The EXIF is dropped on save, so the rotation it asks for has to be done here.
    ImageOps.exif_transpose(image, in_place=True)

    if image.mode.startswith("I;16"):
        # convert() clips rather than scales, which turns a 16-bit grey solid white.
        return image.convert("I").point(lambda value: value / 257).convert("L")
    if image.mode in ("I", "F"):
        # 32-bit pixels have no fixed range to scale from, so the original is kept instead.
        raise ValueError(f"cannot scale {image.mode} pixels to 8 bits")
    if "transparency" in image.info or image.mode in ("PA", "LA"):
        # A palette entry or PNG colour key marked transparent only survives as real alpha.
        return image.convert("RGBA")
    if image.mode in ("RGB", "RGBA", "L"):
        return image
    return image.convert("RGB")


def _ensure_parent(path):
    """Create the directory `path` will be written into.

    Called on the staging file before it is opened; _commit makes the destination's own
    directory, since a blob's shard (`blobs/3f/`) may not exist yet either.
    """
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)


def _unique_partial(destination, staging=None):
    """The staging name a write to `destination` goes through, unique to this writer.

    Content addressing makes the final name a pure function of the bytes, so two writers
    holding the same bytes agree on it - which is the entire point, and precisely why the
    staging name must not be a function of it too. A pid was enough while names carried
    {message_id}_{attachment_id} and were unique per job; it is not enough now, because
    two download threads in one process can hold identical bytes, stage into one file,
    and leave the loser renaming something that is no longer there.

    It lives in `staging` when given, beside `destination` otherwise - either way on the
    same filesystem, which is what keeps the publish atomic. The pid comes first in the
    suffix so an interrupted run can tell its killed workers' files from anyone else's;
    see _partial_owner.
    """
    directory = os.path.dirname(destination) if staging is None else staging
    name = f"{os.path.basename(destination)}.{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex[:8]}.part"
    return os.path.join(directory, name)


def _partial_owner(name):
    """The pid that wrote the staging file called `name`, or None if it is not one."""
    parts = name.rsplit(".", 4)
    if len(parts) == 5 and parts[4] == "part" and parts[1].isdigit():
        return int(parts[1])
    return None


def _commit(partial, destination):
    """Publish `partial` as `destination` unless something already holds that name.

    Returns True if this call created the blob, False if an equal one was already there.

    `os.link` is the whole mechanism: it either creates the name atomically or fails with
    FileExistsError, so "first writer wins, everyone else observes a duplicate" needs no
    lock and works across threads and across concurrent runs alike. `os.replace` cannot
    do that - it would overwrite a blob whose contents are already correct, churning its
    mtime for nothing and re-uploading it through whatever syncs the directory. The link
    is dropped immediately either way, so nothing is left sharing an inode.

    Filesystems without hardlinks fall back to a replace, which is what this always did.
    """
    parent = os.path.dirname(destination)
    if parent:
        os.makedirs(parent, exist_ok=True)
    try:
        os.link(partial, destination)
    except FileExistsError:
        return False
    except OSError:
        # No hardlink support (exFAT, some network mounts). Replacing is what the
        # id-keyed design did, and identical content makes it harmless here.
        os.replace(partial, destination)
        return True
    finally:
        _discard(partial)
    return True


def _encode_avif(raw, destination, settings, staging=None):
    """Decode `raw` and write it to `destination` as AVIF, atomically.

    The encode lands in a staging file and only a completed one is published. A final
    name must never hold a torso - a graceful failure can clean up after itself, but
    nothing cleans up after a SIGKILL or a power cut except never claiming the name early.
    """
    partial = _unique_partial(destination, staging)
    _ensure_parent(partial)
    try:
        with Image.open(io.BytesIO(raw)) as image:
            prepared = _normalise(image)
            # EXIF is deliberately not forwarded: phone uploads carry GPS coordinates,
            # and an archive of a chat log has no business preserving them.
            prepared.save(
                partial,
                format="AVIF",
                quality=settings.quality,
                speed=settings.speed,
                max_threads=settings.max_threads,
            )
        _commit(partial, destination)
    finally:
        _discard(partial)


def _write_bytes(raw, destination, staging=None):
    """Write `raw` to `destination` atomically, for the same reason _encode_avif does.

    Returns True if this call created the file, False if an equal one already existed.
    """
    partial = _unique_partial(destination, staging)
    _ensure_parent(partial)
    try:
        with open(partial, "wb") as handle:
            handle.write(raw)
        return _commit(partial, destination)
    finally:
        _discard(partial)


def _discard(path):
    """Remove a partially written file, so resume cannot mistake it for a finished one."""
    if os.path.exists(path):
        with contextlib.suppress(OSError):
            os.remove(path)


def _remove_quietly(path):
    """Delete a settled spool file. A failure here only means one redundant re-check."""
    with contextlib.suppress(OSError):
        os.remove(path)


def _encode_or_reason(raw, destination, settings, staging=None):
    """AVIF-encode `raw` into `destination`.

    Returns None on success, or a description of why it could not be done. Pillow gets
    first go; ffmpeg is tried on the same bytes afterwards, since it reads plenty of
    formats Pillow will not (HEIC without a plugin, for one).
    """
    reason = None
    sources = [lambda: raw]
    if settings.have_ffmpeg:
        sources.append(lambda: _first_frame_png(None, stdin_bytes=raw))

    for source in sources:
        try:
            _encode_avif(source(), destination, settings, staging)
            return None
        except Exception as exc:  # noqa: BLE001 - the reason is the return value
            # The encode is atomic, so a failure leaves nothing at the final name.
            reason = f"{type(exc).__name__}: {exc}"
    return reason


# --- stage one: spend the signed URLs -------------------------------------------------


def _index_record(job, digest, source_ext, size):
    """The index entry for a stored attachment. Always a fresh dict.

    Never a mutation of `job`: the pool still holds that dict in its pending map, and
    abandon() may be serialising it into the rescue file on another thread at this very
    moment. A dict that changes size mid-serialisation raises, write_rescue_file catches
    only OSError, and the escape would cost us the rescue file - which is the one loss
    this design calls unrecoverable.
    """
    return {
        "message_id": job["message_id"],
        "attachment_id": job["attachment_id"],
        "sha256": digest,
        "source_ext": source_ext,
        "bytes": size,
    }


def download_attachment(job, outdir, settings):
    """Fetch one attachment's bytes while its URL is still valid.

    Returns (job, status, detail, record), where `record` is the index entry to append or
    None when nothing new was stored. Runs on a pool thread, so it raises nothing: every
    failure comes back as a status for the caller to tally.

    Images and video frames go to the spool for the compress stage; anything else needs no
    compression and goes straight into the blob store. The digest is computed here, after
    the download, because Discord's CDN offers no validator to compute one from - so a
    duplicate always costs its transfer, and never costs an encode or a write.
    """
    try:
        if job["kind"] == "video":
            if not settings.have_ffmpeg:
                return job, STATUS_NO_FFMPEG, "ffmpeg not on PATH", None
            # Straight from the URL - the file itself is never downloaded.
            raw = _first_frame_png(job["url"])
        else:
            # Discord reports the size up front, so an oversized attachment is skipped
            # before a single byte moves.
            if job["size"] and job["size"] > settings.max_bytes:
                return job, STATUS_TOO_LARGE, f"{job['size']} bytes", None

            raw = _download(job["url"], settings.max_bytes)
            if raw is None:
                return (
                    job,
                    STATUS_TOO_LARGE,
                    f"exceeded {settings.max_bytes} bytes while streaming",
                    None,
                )

        digest = digest_of(raw)
        if job["kind"] in ("image", "video"):
            # Sniffed from the bytes with no filename fallback, because the compress stage
            # has to arrive at the same suffix for the same content and all it has is the
            # bytes. Consulting the filename here would let the two stages disagree, and a
            # kept-original stored under one suffix would be invisible to a lookup for the
            # other - re-encoded, and failing again, on every future run.
            source_ext = sniff_extension(raw)
        else:
            # Nothing to compress, so this stage is the only writer and the filename is
            # safe to trust - which keeps an .mp3 called .mp3 rather than .bin.
            source_ext = verbatim_extension(job["filename"])
        record = _index_record(job, digest, source_ext, len(raw))

        # Already held, either finished in the store or spooled and awaiting an encode.
        # The URL is spent regardless - there is no way to recognise a duplicate without
        # fetching it - but the encode and the write are not.
        if resolve_blob(digest, source_ext, outdir) or os.path.exists(spool_path(digest, outdir)):
            return job, STATUS_DEDUPED, "", record

        if job["kind"] in ("image", "video"):
            os.makedirs(spool_dir(outdir), exist_ok=True)
            created = _write_bytes(raw, spool_path(digest, outdir))
            # A concurrent writer beating us to the spool is a duplicate, not a failure.
            return job, STATUS_DOWNLOADED if created else STATUS_DEDUPED, "", record

        # Nothing to compress, so this is its own final form.
        created = _write_bytes(raw, blob_path(digest, source_ext, outdir), staging_dir(outdir))
        return job, STATUS_OK if created else STATUS_DEDUPED, "", record

    except Exception as exc:  # noqa: BLE001 - a bad attachment must not end the run
        # Every write above is atomic, so nothing half-finished can be left under a
        # blob or spool name for a later run to trust.
        return job, STATUS_FAILED, f"{type(exc).__name__}: {exc}", None


class DownloadPool:
    """A thread pool that spends signed URLs as the message walk produces them.

    The old design collected every job for a whole run and fetched them at the end. At
    archive scale that fails twice over: the list itself is hundreds of megabytes, and
    the CDN links collected on day one are dead before a multi-day walk finishes. This
    pool downloads in the background instead, so the gap between receiving a signed URL
    and spending it is seconds, not the length of the run.

    Downloading is deliberately all this does. The CPU-heavy AVIF encode belongs to the
    compress stage, which reads from the spool and therefore has no deadline at all.

    The executor is created lazily, on the first job actually submitted, so a run with
    the flag on and no attachments in it spawns nothing and leaves no directory behind.
    Everything that touches the terminal, the log or the failures file happens on the
    caller's thread in drain_results(); the completion callback does nothing but
    bookkeeping, because loguru and alive_progress writes from pool threads would
    garble the live bar.
    """

    def __init__(self, outdir, settings, workers=None, fetch_message=None):
        self._outdir = os.path.normpath(outdir)
        self._settings = settings
        self._workers = workers or DEFAULT_DOWNLOAD_WORKERS
        self._backlog_warned_at = 0.0
        # channel_id, message_id -> message, or None. Optional: without it a failed job is
        # just recorded as failed, exactly as before. See _tally for why refreshing runs
        # here on the caller's thread rather than on a pool thread.
        self._fetch_message = fetch_message
        self._refresh_attempted = set()  # (message_id, attachment_id) already given its one retry
        self._pool = None
        self._closed = False
        self._warned_ffmpeg = False
        self._lock = threading.Lock()
        self._pending = {}  # Future -> job, handed to the pool and not yet resolved
        self._unrun = []  # cancelled before starting; their URLs were never spent
        self._orphaned = []  # collected but never submitted (interrupt mid-submit)
        self._results = queue.SimpleQueue()
        self._failures_handle = None
        self._failure_count = 0
        self._bar = None
        self._bar_advance = False
        # Loaded on first submit rather than here: a run with the flag on and no
        # attachments should pay nothing, and at archive scale this read is not free.
        self._index = None
        self.counts = Counter()
        self.submitted = 0
        # Jobs the index already covered, so they never reached the pool. Counted
        # separately because `submitted` means "handed over" and drives the pool's
        # lifecycle, while this drives "did this run have any attachments at all".
        self.seen = 0

    # -- feeding -----------------------------------------------------------------------

    def submit(self, jobs):
        """Hand a message's attachments to the pool. Never blocks.

        A job that cannot start yet queues behind the running ones, so however slow the
        CDN is, the walk carries on at Discord's pace and never waits here. A growing
        queue is reported (see _warn_if_behind) rather than silently throttled.

        A KeyboardInterrupt can still land anywhere in here, so anything not yet handed
        over is recorded as orphaned before the exception is allowed out. Those URLs are
        live and unspent; losing them would be the one unrecoverable failure in the design.
        """
        if not jobs:
            return
        self.drain_results()
        for index, job in enumerate(jobs):
            try:
                self._submit_one(job)
            except BaseException:
                with self._lock:
                    self._orphaned.extend(jobs[index:])
                raise

    def _submit_one(self, job):
        # Checked before _closed, so a run being abandoned does not pad its rescue file
        # with attachments that were finished long ago.
        if job["attachment_id"] in self._ensure_index():
            # Known already: no URL spent, no thread occupied, not even a stat. Routed
            # through the tally anyway - returning here would leave the counts empty, the
            # progress bar short, and the run reporting that it found no attachments.
            self.seen += 1
            self._tally((job, STATUS_EXISTS, "", None))
            return

        if self._closed:
            # The run is being abandoned; route stragglers to the rescue file.
            with self._lock:
                self._orphaned.append(job)
            return

        self._ensure_pool()
        if job["kind"] == "video" and not self._settings.have_ffmpeg and not self._warned_ffmpeg:
            self._warned_ffmpeg = True
            logger.warning("ffmpeg not found on PATH - video attachments will be skipped")

        future = self._pool.submit(download_attachment, job, self._outdir, self._settings)
        # Registered before the callback: a job that finishes instantly invokes
        # _on_done synchronously, and it must find itself in _pending.
        with self._lock:
            self._pending[future] = job
        self.submitted += 1
        future.add_done_callback(functools.partial(self._on_done, job))
        self._warn_if_behind()

    def _warn_if_behind(self):
        """Say so when downloads are falling behind the walk. Caller's thread only."""
        queued = self._pool.backlog()
        now = time.monotonic()
        if queued >= BACKLOG_WARN_AT and now - self._backlog_warned_at >= BACKLOG_WARN_INTERVAL:
            self._backlog_warned_at = now
            logger.warning(
                f"Attachment downloads are behind the walk: {queued:,} queued behind {self._workers} running "
                f"(slow CDN or network). The walk carries on; every download has a deadline, and anything "
                f"still queued at a Ctrl-C goes to the rescue file."
            )

    def _ensure_index(self):
        """The index, read from disk on first use.

        Deferred out of the constructor so a run with the flag on and no attachments pays
        neither the read nor the memory - and at archive scale this file is measured in
        hundreds of megabytes.
        """
        if self._index is None:
            self._index = AttachmentIndex.load(self._outdir)
            if len(self._index):
                logger.info(f"{len(self._index):,} attachment(s) already recorded in the index")
        return self._index

    def _ensure_pool(self):
        if self._pool is None:
            os.makedirs(self._outdir, exist_ok=True)
            sweep_abandoned_partials(self._outdir)
            self._pool = bounded.DaemonPool(self._workers, "attachment-dl")
            logger.info(f"Downloading attachments into {self._outdir} using {self._workers} download thread(s)")

    def _on_done(self, job, future):
        """Runs on a pool thread. Bookkeeping only - no logging, no bar, no file I/O."""
        with self._lock:
            self._pending.pop(future, None)
        if future.cancelled():
            # Never ran: the URL is unspent, so this belongs in the rescue file rather
            # than in a tally of things that were tried and did not work.
            with self._lock:
                self._unrun.append(job)
            return
        try:
            self._results.put(future.result())
        except BaseException:  # noqa: BLE001 - callbacks must never raise
            with self._lock:
                self._unrun.append(job)

    # -- reporting ---------------------------------------------------------------------

    def drain_results(self):
        """Tally everything the pool has returned since the last call. Never blocks.

        Called once per page of messages, so the counts, the failures file and the bar
        text stay current while the walk is running rather than all arriving at the end.
        """
        while True:
            try:
                result = self._results.get_nowait()
            except queue.Empty:
                return
            self._tally(result)

    def _tally(self, result):
        job, status, detail, record = result
        if status == STATUS_FAILED and self._fetch_message is not None and self._try_refresh(job, detail):
            # Handed back to the pool under a fresh URL; its real outcome is a separate
            # result still to come, so nothing here - count, log, bar - happens twice.
            return
        self.counts[status] += 1
        if status == STATUS_FAILED:
            self._record_failure(job, detail)
            logger.warning(f"Attachment {job['attachment_id']} ({job['filename']}): {detail}")
        elif record is not None and status in REF_STATUSES:
            # Appended after the bytes are committed, never before: a crash here leaves a
            # blob nobody claims, which verify can find, rather than a claim with no blob,
            # which resume would trust forever.
            self._ensure_index().append(record)
        if self._bar is not None:
            if self._bar_advance:
                self._bar()
            self._bar.text = f"att: {sum(self.counts.values()):,} fetched, {len(self._pending)} in flight"

    def _try_refresh(self, job, detail):
        """On a failed download, try once for a freshly signed URL and retry with it.

        Runs here, on the caller's thread, never on a pool thread: refreshing calls into
        the retriever's shared session, which concurrent pool threads would not be safe to
        share - drain_results is the one place this class promises is single-threaded.

        Skipped once the pool is closing: abandon() must stay fast, and a job resubmitted
        this late would only be cancelled and end up in the rescue file anyway - which is
        exactly where an unrefreshed job that fails for the same reason ends up too, so
        nothing is lost by skipping. Also skipped on a job's second failure - one refresh
        attempt per attachment, so a URL that is genuinely bad cannot loop forever.

        Returns True if the job was handed back to the pool - the caller must not tally
        this result any further, a second outcome for it is coming - or False if the
        failure should be recorded as usual.
        """
        if self._closed:
            return False
        key = (job["message_id"], job["attachment_id"])
        if key in self._refresh_attempted:
            return False
        self._refresh_attempted.add(key)
        refreshed = refresh_job_url(job, self._fetch_message)
        if refreshed is None:
            return False
        logger.info(f"Attachment {job['attachment_id']} ({job['filename']}): refreshed URL after '{detail}', retrying")
        try:
            self._submit_one(refreshed)
        except BaseException:
            with self._lock:
                self._orphaned.append(refreshed)
            raise
        return True

    def _record_failure(self, job, detail):
        """Append one failure, flushed immediately - a multi-day run must not buffer these."""
        path = self.failures_path()
        self._failure_count += 1
        try:
            if self._failures_handle is None:
                self._failures_handle = open(path, "a+", encoding="utf-8")  # noqa: SIM115
            self._failures_handle.write(f"{json.dumps({**job, 'error': detail})}\n")
            self._failures_handle.flush()
        except OSError as exc:
            logger.error(f"Could not write {path}: {exc}")

    def failures_path(self):
        return f"{self._outdir}.failed.jsonl"

    @contextlib.contextmanager
    def report_to(self, bar, advance=False):
        """Show progress on `bar` for the duration of the block.

        The message walk owns its own bar, so this writes situational text into it
        rather than opening a second one - two live bars cannot share a terminal.
        Detaching on the way out matters: a bar handle written to after its context has
        closed prints into a terminal that has moved on.
        """
        self._bar, self._bar_advance = bar, advance
        try:
            yield
        finally:
            self._bar, self._bar_advance = None, False

    # -- winding down ------------------------------------------------------------------

    def finish(self):
        """Wait for everything already submitted.

        Bounded, never open-ended: every download carries its own deadline (see
        bounded.Deadline), so this is the queue's length times at most that. Usually it is
        seconds. Opens its own bar only when there is something to wait for and no live
        bar to report to. Lets KeyboardInterrupt out, so the caller can fall through to
        abandon(), which does not wait on anything stuck.
        """
        self.drain_results()
        with self._lock:
            remaining = len(self._pending)
        if not remaining:
            return
        if self._bar is not None:
            self._wait_for_pending()
            return
        with (
            alive_bar(total=remaining, title="Attachment downloads") as bar,
            self.report_to(bar, advance=True),
        ):
            self._wait_for_pending()

    def _wait_for_pending(self):
        while True:
            self.drain_results()
            with self._lock:
                if not self._pending:
                    return
            try:
                result = self._results.get(timeout=0.2)
            except queue.Empty:
                continue
            self._tally(result)

    def abandon(self):
        """Stop as fast as is safe, making certain no live URL is lost.

        In order: refuse further submissions; cancel everything queued but not started;
        tally what already came back so the summary is honest; write the rescue file
        BEFORE waiting on anything - a second Ctrl-C or a kill must not be able to lose
        those URLs; then give in-flight downloads a short grace to land. Duplicates in
        the rescue file cost nothing: load_jobs dedupes and finished files are skipped,
        so recording everything unresolved is the conservative and correct choice.

        After the grace, downloads still running are told to stop: each gives up at its
        next chunk, and a running ffmpeg is killed. One stuck in a silent socket read
        cannot be interrupted, but it no longer matters - the pool's threads are daemons,
        so the process exits without waiting for them, and the job is in the rescue file
        either way. Returns the rescue path, or None if nothing was unresolved.
        """
        self._closed = True
        with self._lock:
            in_flight = list(self._pending)
        for future in in_flight:
            future.cancel()
        self.drain_results()

        unresolved = self.unresolved_jobs()
        rescue = write_rescue_file(unresolved, self._outdir) if unresolved else None

        try:
            with contextlib.suppress(KeyboardInterrupt):
                with self._lock:
                    still_running = list(self._pending)
                if still_running:
                    futures_wait(still_running, timeout=DOWNLOAD_ABANDON_GRACE)
        finally:
            # In a finally, and outside the suppress, because this is what writes index
            # entries for downloads that already landed. A second Ctrl-C skipping it
            # would leave their bytes on disk with nothing recording whose they are.
            self.drain_results()

        if self._pool is not None:
            self._pool.stop()
            self._pool.shutdown(wait=False, cancel_futures=True)
        return rescue

    def unresolved_jobs(self):
        """Every job whose fate is unknown: in flight, cancelled, or never submitted."""
        with self._lock:
            return [*self._pending.values(), *self._unrun, *self._orphaned]

    def close(self):
        """Shut the pool down and close the files it was appending to. Idempotent. Never waits."""
        self._closed = True
        if self._pool is not None:
            self._pool.stop()
            self._pool.shutdown(wait=False, cancel_futures=True)
        if self._failures_handle is not None:
            with contextlib.suppress(OSError):
                self._failures_handle.close()
            self._failures_handle = None
        if self._index is not None:
            self._index.close()
        if self._failure_count:
            logger.error(f"{self._failure_count} attachment(s) failed; details in {self.failures_path()}")


# --- stage two: compress at leisure ---------------------------------------------------


def _init_worker():
    """Make a pool worker deaf to Ctrl-C, so the parent alone decides how a run ends.

    SIGINT reaches every process in the foreground group, so without this each worker
    raises KeyboardInterrupt inside whatever encode it was running, the pool breaks, and
    the parent's own handler races a pile of child tracebacks. Ignoring it here means a
    worker finishes the encode it holds and exits on the pool's own sentinel.

    The suppression is not defensive noise: under the test suite the "pool" is a
    ThreadPoolExecutor, where signal.signal off the main thread raises ValueError, and
    an initializer that raises breaks the pool.
    """
    with contextlib.suppress(ValueError, OSError):
        signal.signal(signal.SIGINT, signal.SIG_IGN)


def compress_spooled(spool_file, outdir, settings):
    """Encode one spooled download into `outdir`, deleting the spool copy once settled.

    Returns (spool_file, status, detail). Runs in a pool subprocess, so it shares
    nothing with the parent and raises nothing. The spool file is removed only after
    its bytes exist under a final name, so an interrupt at any point loses nothing and
    a re-run converges: worst case is one redundant re-encode.
    """
    digest = os.path.basename(spool_file)
    staging = staging_dir(outdir)
    try:
        try:
            with open(spool_file, "rb") as handle:
                raw = handle.read()
        except FileNotFoundError:
            # Another run sharing this spool settled it between our listing and now.
            # Nothing but a settlement deletes a spool entry, so gone means done - and
            # calling it a failure would fail a run that lost nothing.
            return spool_file, STATUS_EXISTS, ""
        # The suffix a kept-original would take, from the bytes rather than any filename -
        # the spool entry has no filename left to consult, by design.
        source_ext = sniff_extension(raw)

        # Both candidates, not just the AVIF: a spool entry whose kept-original blob
        # already exists would otherwise be re-encoded on every sweep, forever, failing
        # identically each time.
        if resolve_blob(digest, source_ext, outdir):
            # An earlier run stored these bytes but was stopped before the delete.
            _remove_quietly(spool_file)
            return spool_file, STATUS_EXISTS, ""

        reason = _encode_or_reason(raw, blob_path(digest, ".avif", outdir), settings, staging)
        if reason is None:
            _remove_quietly(spool_file)
            return spool_file, STATUS_OK, ""

        # Fail safe. The link these bytes came from is long dead, so a conversion that
        # will not work is no reason to lose the attachment: store them whole, under their
        # own extension, and never retry it.
        _write_bytes(raw, blob_path(digest, source_ext, outdir), staging)
        _remove_quietly(spool_file)
        return spool_file, STATUS_ORIGINAL, reason

    except Exception as exc:  # noqa: BLE001 - one bad file must not end the sweep
        # The spool file stays put, so the next run retries it.
        return spool_file, STATUS_FAILED, f"{type(exc).__name__}: {exc}"


def _compress_worker(args):
    """Unpack one pool task. A module-level function so it pickles."""
    return compress_spooled(*args)


def _stop_pool_now(pool):
    """Tear a process pool down without waiting for in-flight encodes. Returns their pids.

    The children are snapshotted first because ProcessPoolExecutor.shutdown() nulls its
    _processes dict even with wait=False. Killing mid-encode is safe - every write is
    staged as .part and renamed, so a killed worker leaves litter, never a torso under
    a final name - and the killed children are reaped before returning, so the caller can
    clear that litter away. Under the test suite the pool is thread-based and has no
    _processes, in which case there is nothing to kill and the running task simply
    finishes.
    """
    survivors = list((getattr(pool, "_processes", None) or {}).values())
    pids = {process.pid for process in survivors}
    pool.shutdown(wait=False, cancel_futures=True)
    for process in survivors:
        if process.is_alive():
            process.kill()
    for process in survivors:
        # The executor's own management thread may be reaping these too.
        with contextlib.suppress(ValueError, OSError):
            process.join(timeout=WORKER_REAP_TIMEOUT)
    return pids


def _clear_already_encoded(files, outdir, counts):
    """Settle every spool entry whose AVIF is already stored; return the ones left to encode.

    A blob from `--spot`, or from a run stopped between its write and the spool delete, is
    found by its digest alone - one stat, no read - so clearing these here keeps them out
    of the pool, and out of the progress bar, whose count and rate should be real encodes.
    A kept-original blob needs the bytes sniffed to name it, so compress_spooled still
    catches that rarer case itself.
    """
    remaining = []
    for spool_file in files:
        if os.path.exists(blob_path(os.path.basename(spool_file), ".avif", outdir)):
            _remove_quietly(spool_file)
            counts[STATUS_EXISTS] += 1
        else:
            remaining.append(spool_file)
    if counts[STATUS_EXISTS]:
        logger.info(f"Cleared {counts[STATUS_EXISTS]} spooled attachment(s) already compressed (by --spot or an earlier run)")
    return remaining


def run_compress_phase(outdir, settings, order=None):
    """Encode everything in the spool into `outdir`, leaving the spool empty.

    `order`, if given, reorders the spool listing before work is handed out - see
    largest_first. Without it the order is the directory's, which is fine for a handful of
    workers and costs a long idle tail on a many-core machine.

    Returns a Counter of statuses. Fully resumable: nothing here touches the network,
    spool files are deleted only after their bytes exist under a final name, and a
    KeyboardInterrupt propagates to the caller after the pool is stopped and what its
    workers were writing is removed - re-running (or `discord-attachment-compress` later)
    picks up exactly where this stopped.
    """
    # Imported lazily so importing this module does not pull in multiprocessing, and so
    # the test suite can swap the pool for threads.
    from concurrent.futures import ProcessPoolExecutor

    counts = Counter()
    sweep_abandoned_partials(outdir)
    files = _clear_already_encoded(spooled_files(outdir), outdir, counts)
    if not files:
        _remove_spool_dir_if_empty(outdir)
        return counts
    if order is not None:
        files = order(files)

    workers = settings.workers or (os.cpu_count() or 4)
    workers = max(1, min(workers, len(files)))
    os.makedirs(outdir, exist_ok=True)
    logger.info(f"Compressing {len(files)} spooled attachment(s) into {outdir} using {workers} worker(s)")

    unsubmitted = iter(files)
    pool = ProcessPoolExecutor(max_workers=workers, initializer=_init_worker)

    def hand_out(count):
        return {pool.submit(_compress_worker, (path, outdir, settings)) for path in itertools.islice(unsubmitted, count)}

    try:
        with alive_bar(total=len(files), title="Compressing") as bar:
            # Taken in the order they finish, never the order they were handed out. In
            # submission order - which is what pool.map yields - one large photo near the
            # head of the list holds back every result behind it: the bar sits at 0/s
            # while the workers finish dozens, then jumps when that one finally lands.
            # Two per worker keeps each one fed without the parent in the way, and keeps
            # both the wait and a Ctrl-C's cancellations small however long the spool.
            in_flight = hand_out(2 * workers)
            while in_flight:
                done, in_flight = futures_wait(in_flight, timeout=COMPRESS_POLL, return_when=FIRST_COMPLETED)
                for future in done:
                    path, status, detail = future.result()
                    counts[status] += 1
                    if status == STATUS_ORIGINAL:
                        # Kept, not lost - but worth saying out loud, since it is the one
                        # case where an attachment does not get compressed.
                        logger.info(f"Kept {os.path.basename(path)} uncompressed; would not convert ({detail})")
                    elif status == STATUS_FAILED:
                        logger.warning(f"Could not compress {path}: {detail}")
                    bar()
                in_flight |= hand_out(len(done))
    except KeyboardInterrupt:
        # Every worker we just killed was mid-encode, so each left a staging file that is
        # certainly abandoned rather than merely old. Clearing them now means a Ctrl-C
        # leaves nothing behind; without it they waited an hour for the age sweep.
        _discard_partials_of(_stop_pool_now(pool), staging_dir(outdir))
        raise
    finally:
        pool.shutdown(wait=False, cancel_futures=True)
        _remove_spool_dir_if_empty(outdir)

    return counts


def sweep_abandoned_partials(outdir):
    """Delete staging files left by killed runs, everywhere this store stages writes.

    Downloads stage in the spool, beside what they spool; blobs stage in the store's
    staging directory. Neither grows with the store - one holds only what awaits
    compression, the other only writes in progress - so this is cheap enough to run as
    each stage starts. That is what makes a hard kill, a power cut or a closed terminal
    cost an hour of litter rather than litter forever.
    """
    for directory in (spool_dir(outdir), staging_dir(outdir)):
        _sweep_stale_partials(directory)


def _discard_partials_of(pids, directory):
    """Remove the staging files in `directory` written by any process in `pids`.

    Only for processes known to be dead, which is the one case where a staging file is
    certainly abandoned whatever its age. Matching on the writer's pid is what keeps a
    concurrent run's files - alive, and not ours to touch - out of it.
    """
    if not pids:
        return
    with contextlib.suppress(OSError):
        for entry in os.scandir(directory):
            if _partial_owner(entry.name) in pids:
                _discard(entry.path)


def _sweep_stale_partials(directory, max_age=STALE_PARTIAL_AGE):
    """Delete staging files old enough that no live writer could still own them.

    A killed worker skips its own cleanup, and abandon() makes kills routine rather than
    a power-cut curiosity. Under content addressing the leftovers are anonymous - the name
    is a hash, not a message id - so nothing else could ever work out what they were or
    remove them. Age is the only safe test: a `.part` being written right now is minutes
    old at most, so anything older belongs to a process that is gone.
    """
    cutoff = time.time() - max_age
    with contextlib.suppress(OSError):
        for entry in os.scandir(directory):
            if not entry.name.endswith(".part"):
                continue
            with contextlib.suppress(OSError):
                if entry.stat().st_mtime < cutoff:
                    os.remove(entry.path)


def _remove_spool_dir_if_empty(outdir):
    """Drop an emptied spool directory, so a finished archive leaves no residue."""
    with contextlib.suppress(OSError):
        os.rmdir(spool_dir(outdir))


# --- whole-list orchestration (the rescue tool's shape) -------------------------------


def run_attachment_phase(jobs, outdir, settings, compress=True, fetch_message=None):
    """Download every job, then compress what was spooled. Returns a merged Counter.

    Kept for discord-attachment-rescue, which genuinely has the whole list up front and
    wants a bar sized to it. Interleaved runs feed a DownloadPool directly instead. In
    the merged tally a job that was downloaded and then encoded counts once, as ok.
    """
    merged = Counter()
    if not jobs:
        return merged

    pool = DownloadPool(outdir, settings, fetch_message=fetch_message)
    try:
        with (
            alive_bar(total=len(jobs), title="Downloading") as bar,
            pool.report_to(bar, advance=True),
        ):
            pool.submit(jobs)
            pool.finish()
    finally:
        pool.close()

    merged.update({status: n for status, n in pool.counts.items() if status != STATUS_DOWNLOADED})
    if compress:
        merged.update(run_compress_phase(outdir, settings))
    return merged


# --- store maintenance ----------------------------------------------------------------


def legacy_files(outdir):
    """Pre-content-addressing files: `{message_id}_{attachment_id}.{ext}` at the top level.

    Only the top level, and only names of that exact shape - `blobs/` is a directory and
    is skipped, as are staging files and dotfiles.
    """
    found = []
    try:
        entries = sorted(os.scandir(outdir), key=lambda e: e.name)
    except OSError:
        return found
    for entry in entries:
        if not entry.is_file() or entry.name.startswith(".") or entry.name.endswith(".part"):
            continue
        stem = os.path.splitext(entry.name)[0]
        message_id, _, attachment_id = stem.partition("_")
        if message_id.isdigit() and attachment_id.isdigit():
            found.append((entry.name, message_id, attachment_id))
    return found


def reindex_legacy(outdir):
    """Give every pre-content-addressing file an index entry, in place. Returns the count.

    Files named `{message_id}_{attachment_id}.{ext}` predate the blob store and stay
    exactly where they are: moving a 200 GB archive to rename it would be a long, risky
    no-op. They get `legacy` entries instead, which say where the bytes are without
    claiming a digest.

    Deliberately without one. A legacy file is already *encoded* AVIF, so its hash could
    never match the hash of a freshly downloaded original - they are outside the dedup
    domain by construction, and hashing them would only produce keys nothing will ever
    look up. Resume is all these entries are for.

    Idempotent: attachment ids already in the index are skipped, so it can be re-run.
    """
    files = legacy_files(outdir)
    if not files:
        logger.info(f"No pre-content-addressing files found in {outdir}")
        return 0

    index = AttachmentIndex.load(outdir)
    added = 0
    try:
        for name, message_id, attachment_id in files:
            if attachment_id in index:
                continue
            index.append(
                {
                    "message_id": message_id,
                    "attachment_id": attachment_id,
                    "legacy": True,
                    "stored_as": name,
                }
            )
            added += 1
    finally:
        index.close()

    skipped = len(files) - added
    logger.info(
        f"Recorded {added:,} pre-existing attachment(s) in {index_path(outdir)}" + (f"; {skipped:,} already known" if skipped else "")
    )
    return added


def verify_store(outdir):
    """Cross-check the index against the store. Returns (counts, orphans, dangling).

    The one window content addressing cannot close is a crash between committing bytes and
    appending their index entry, which leaves a blob nobody claims. Nothing else in the
    system can see that - a blob's name says what it contains, not who posted it - so this
    exists to make it visible and countable rather than silent.

    `orphans` are stored blobs no entry refers to: the bytes are intact, only the
    attribution is lost. `dangling` are entries whose bytes are nowhere to be found. Both
    are reported, neither is repaired here.

    An entry whose bytes are still in the spool is neither: it is simply not compressed
    yet, which is the normal state of every attachment fetched with --defer-compression.
    """
    counts = Counter()
    referenced = set()
    dangling = []
    awaiting = {os.path.basename(path) for path in spooled_files(outdir)}

    for record in iter_index(outdir):
        counts["entries"] += 1
        if record.get("legacy"):
            counts["legacy"] += 1
            stored = os.path.join(outdir, record.get("stored_as") or "")
            if not os.path.exists(stored):
                dangling.append(record)
            continue
        digest = record.get("sha256")
        if not digest:
            dangling.append(record)
            continue
        resolved = resolve_blob(digest, record.get("source_ext") or ".bin", outdir)
        if resolved is not None:
            referenced.add(os.path.realpath(resolved))
        elif digest in awaiting:
            counts["pending"] += 1
        else:
            dangling.append(record)

    orphans = []
    for root, _, names in os.walk(blob_dir(outdir)):
        for name in names:
            if name.endswith(".part"):
                continue
            path = os.path.realpath(os.path.join(root, name))
            counts["blobs"] += 1
            if path not in referenced:
                orphans.append(path)

    counts["spooled"] = len(spooled_files(outdir))
    counts["orphans"] = len(orphans)
    counts["dangling"] = len(dangling)
    return counts, orphans, dangling


# --- rescue files ---------------------------------------------------------------------


def rescue_path(outdir):
    """Where unfetched jobs are saved when a run cannot finish its downloads."""
    return f"{os.path.normpath(outdir)}.rescue.jsonl"


def write_rescue_file(jobs, outdir):
    """Save `jobs` so their signed URLs survive the run that could not fetch them.

    An interrupted run - especially a top-up in --append mode, whose cursor has already
    moved past the fetched messages - would otherwise lose these attachments for good:
    no later run revisits those messages, and the CDN links expire within about a day.
    Returns the path written, or None if even that failed.
    """
    if not jobs:
        return None
    path = rescue_path(outdir)
    try:
        with open(path, "a+", encoding="utf-8") as handle:
            for job in jobs:
                handle.write(f"{json.dumps(job)}\n")
    except OSError as exc:
        logger.error(f"Could not save attachment jobs to {path}: {exc}")
        return None
    logger.warning(
        f"{len(jobs)} attachment(s) were not fetched; their URLs are saved in {path}. "
        f"Run `discord-attachment-rescue {path}` within ~24 hours, before the links expire."
    )
    return path


def load_jobs(path):
    """Attachment jobs from a rescue (or failures) file, skipping unusable lines.

    Duplicates are dropped: an interrupted rescue appends the same jobs again, and
    although a repeat is harmless - finished files are skipped - it wastes a worker.
    """
    jobs = []
    seen = set()
    skipped = 0
    try:
        handle = open(path, encoding="utf-8")  # noqa: SIM115 - the error path exits
    except OSError as exc:
        logger.error(f"Could not read {path}: {exc}")
        sys.exit(1)

    with handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                skipped += 1
                continue
            if not all(record.get(key) for key in ("message_id", "attachment_id", "url")):
                skipped += 1
                continue
            key = (record["message_id"], record["attachment_id"])
            if key in seen:
                continue
            seen.add(key)
            jobs.append(
                {
                    "message_id": str(record["message_id"]),
                    "attachment_id": str(record["attachment_id"]),
                    "channel_id": str(record["channel_id"]) if record.get("channel_id") else "",
                    "url": record["url"],
                    "filename": record.get("filename") or "",
                    "size": record.get("size") or 0,
                    "kind": record.get("kind") or "other",
                }
            )

    if skipped:
        logger.warning(f"Skipped {skipped} line(s) that were not usable attachment jobs")
    return jobs


# --- CLI entry points -----------------------------------------------------------------


def _build_fetch_message():
    """A `channel_id, message_id -> message` callable for the rescue tool, or None.

    Imported lazily rather than at module scope: retriever.py imports this module at load
    time, so importing it back here at the top would be circular. By the time this runs -
    inside main(), the CLI entry point - both modules have already finished loading, so
    the import resolves immediately with no cycle.

    A stored URL is usually still good - Discord signs one for close to 24 hours, and
    most rescues run well within that - so the common case never touches the network here
    at all; without a token, only a job whose link has already died gives up refreshable.
    """
    from discord_message_retriever import envfile

    token = envfile.get("DISCORD_TOKEN")
    if not token:
        logger.warning(
            "No DISCORD_TOKEN set (environment or .env) - a job whose link has already expired cannot be "
            "refreshed via the Discord API, only recorded as failed again."
        )
        return None

    from discord_message_retriever import retriever as retriever_module

    retriever_module.HTTPX_CLIENT = retriever_module.build_client(token)
    return retriever_module.get_message


def main():
    """Entry point for discord-attachment-rescue: fetch jobs saved by an earlier run."""
    parser = argparse.ArgumentParser(
        description=(
            "Fetch attachment jobs saved by an interrupted run (attachments.rescue.jsonl) "
            "or recorded as failures (attachments.failed.jsonl), while their CDN links are "
            "still valid. Needs no Discord token when every link still is; set DISCORD_TOKEN "
            "to also refresh links that have already expired via the Discord API."
        )
    )
    parser.add_argument("jobfile", help="A .rescue.jsonl or .failed.jsonl file from an earlier run")
    add_arguments(parser)
    args = parser.parse_args()
    validate_arguments(args)

    jobs = load_jobs(args.jobfile)
    if not jobs:
        logger.error(f"No usable attachment jobs in {args.jobfile}")
        sys.exit(1)

    try:
        counts = run_attachment_phase(
            jobs,
            args.attachment_dir,
            settings_from_args(args),
            compress=not args.defer_compression,
            fetch_message=_build_fetch_message(),
        )
    except KeyboardInterrupt:
        logger.warning("Interrupted - re-run to continue; finished files are skipped")
        sys.exit(130)

    logger.info(f"Attachments: {summarise(counts)}")
    if counts[STATUS_FAILED]:
        logger.error(f"{counts[STATUS_FAILED]} attachment(s) failed; re-run while the links last")
        sys.exit(1)
    logger.info(f"Every job is settled; {args.jobfile} is no longer needed")


def compress_main():
    """Entry point for discord-attachment-compress: sweep the spool, whenever convenient.

    The spool holds bytes that are already safe on local disk, so unlike the rescue tool
    there is no deadline here - this can run days after the retrieval, be interrupted
    with Ctrl-C at any point, and re-run until it reports an empty spool.
    """
    # Imported here, not at the top: spot.py is the only module that needs the optional
    # `spot` extra, and its own imports of boto3 and cryptography are deferred too.
    from . import spot

    parser = argparse.ArgumentParser(
        description=(
            "Compress downloaded attachments waiting in the spool directory "
            "(<attachment-dir>_to_be_compressed) into their final AVIF form. Fully "
            "resumable: interrupt it whenever, re-run it whenever. With --spot, the images "
            "are encoded on an EC2 Spot instance first and only the remainder locally."
        )
    )
    add_tuning_arguments(parser)
    spot.add_spot_arguments(parser)
    args = parser.parse_args()
    validate_arguments(args)
    if args.spot and not args.spot_log:
        logger.error("--spot needs --spot-log: the log whose attachment URLs filled the spool")
        sys.exit(1)

    if not spooled_files(args.attachment_dir):
        logger.info(f"Nothing awaiting compression in {spool_dir(args.attachment_dir)}")
        return

    settings = settings_from_args(args)
    try:
        # Built only for --spot: a DISCORD_TOKEN lets expired URLs be re-signed rather than left local.
        fetch_message = _build_fetch_message() if args.spot else None
        spot.run_best_effort(args.attachment_dir, settings, args, args.spot_log, fetch_message=fetch_message)
    except KeyboardInterrupt:
        sys.exit(130)

    try:
        counts = run_compress_phase(args.attachment_dir, settings)
    except KeyboardInterrupt:
        logger.warning("Interrupted - nothing is lost; re-run to continue where this stopped")
        sys.exit(130)

    logger.info(f"Compression: {summarise(counts)}")
    if counts[STATUS_FAILED]:
        logger.error(f"{counts[STATUS_FAILED]} file(s) would not compress and stay spooled; re-run to retry them")
        sys.exit(1)


def reindex_main():
    """Entry point for discord-attachment-reindex: index files stored before hashing.

    Run this once on an attachment directory that predates content addressing. Without it
    those files are invisible to resume, and a later run would fetch and store them a
    second time under their content hash.
    """
    parser = argparse.ArgumentParser(
        description=(
            "Record pre-content-addressing attachments in the index so future runs know "
            "they are already stored. Files are left exactly where they are; nothing is "
            "moved, hashed or re-encoded. Idempotent."
        )
    )
    parser.add_argument(
        "--attachment-dir",
        default=DEFAULT_ATTACHMENT_DIR,
        help=f"Attachment directory to index (default: {DEFAULT_ATTACHMENT_DIR})",
    )
    args = parser.parse_args()
    reindex_legacy(args.attachment_dir)


def verify_main():
    """Entry point for discord-attachment-verify: does the index match the store?

    Exits 1 when anything is inconsistent, so it can be run from cron.
    """
    parser = argparse.ArgumentParser(
        description=(
            "Cross-check the attachment index against the blob store. Reports blobs no "
            "index entry refers to (bytes intact, attribution lost - the residue of a "
            "crash between storing and recording) and entries whose blob is missing."
        )
    )
    parser.add_argument(
        "--attachment-dir",
        default=DEFAULT_ATTACHMENT_DIR,
        help=f"Attachment directory to check (default: {DEFAULT_ATTACHMENT_DIR})",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        help="Print every orphan and dangling entry, not just the counts",
    )
    args = parser.parse_args()

    counts, orphans, dangling = verify_store(args.attachment_dir)
    logger.info(
        f"{counts['entries']:,} index entr(ies) ({counts['legacy']:,} pre-hashing), "
        f"{counts['blobs']:,} blob(s), {counts['spooled']:,} awaiting compression"
        + (f" covering {counts['pending']:,} entr(ies)" if counts["pending"] else "")
    )

    if args.list:
        for path in orphans:
            logger.warning(f"Orphan blob (no index entry): {path}")
        for record in dangling:
            logger.warning(f"Dangling entry (blob missing): attachment {record.get('attachment_id')} of message {record.get('message_id')}")

    if not orphans and not dangling:
        logger.info("Index and store agree")
        return

    if orphans:
        logger.error(
            f"{len(orphans):,} blob(s) have no index entry. The bytes are safe but nothing "
            f"records which message they came from - the residue of a run that died between "
            f"storing and recording."
        )
    if dangling:
        logger.error(
            f"{len(dangling):,} index entr(ies) point at a blob that is not there. The "
            f"index has outlived its store, or a line was torn by a crash mid-append."
        )
    sys.exit(1)


def add_tuning_arguments(parser):
    """The encoder and directory flags, shared by every tool that touches attachments."""
    parser.add_argument(
        "--attachment-dir",
        default=DEFAULT_ATTACHMENT_DIR,
        help=(
            f"Flat directory to store attachments in (default: {DEFAULT_ATTACHMENT_DIR}). "
            f"Anything already there is left alone, so a re-run only fetches what is missing."
        ),
    )
    parser.add_argument(
        "--attachment-workers",
        type=int,
        default=0,
        help="Parallel compression workers (default: one per CPU core)",
    )
    parser.add_argument(
        "--attachment-quality",
        type=int,
        default=DEFAULT_QUALITY,
        help=f"AVIF quality, 0-100 (default: {DEFAULT_QUALITY})",
    )
    parser.add_argument(
        "--attachment-effort",
        type=int,
        default=10 - DEFAULT_SPEED,
        help=(f"AVIF encoder effort, 0-10, matching the squoosh.app slider (default: {10 - DEFAULT_SPEED})"),
    )


def add_arguments(parser):
    """Attach the attachment flags to `parser`.

    Shared so the retriever and the top-up take exactly the same options; a flag added
    here shows up in both without anyone having to remember the second one.
    """
    parser.add_argument(
        "--download-attachments",
        action="store_true",
        help=(
            "Also save attachments. Downloads run in the background while messages are "
            "fetched - CDN links expire about a day after a run, so this cannot be done "
            "later - and images are compressed to AVIF once the walk finishes."
        ),
    )
    add_tuning_arguments(parser)
    parser.add_argument(
        "--attachment-max-bytes",
        type=int,
        default=DEFAULT_MAX_BYTES,
        help=(
            f"Skip attachments larger than this when bytes have to be downloaded "
            f"(default: {DEFAULT_MAX_BYTES}). Videos are exempt: only their first frame "
            f"is ever read."
        ),
    )
    parser.add_argument(
        "--defer-compression",
        action="store_true",
        help=(
            "Download only; leave the AVIF encoding for a later "
            "`discord-attachment-compress` run. The spool holds the original bytes, so "
            "there is no deadline - useful when archiving many servers back to back."
        ),
    )


def validate_arguments(args):
    """Reject out-of-range encoder settings, before a long run rather than after it."""
    if not 0 <= args.attachment_quality <= 100:
        logger.error("--attachment-quality must be between 0 and 100")
        sys.exit(1)
    if not 0 <= args.attachment_effort <= 10:
        logger.error("--attachment-effort must be between 0 and 10")
        sys.exit(1)


def settings_from_args(args):
    """Build AttachmentSettings from parsed arguments, probing for ffmpeg once."""
    return AttachmentSettings(
        quality=args.attachment_quality,
        # Squoosh counts effort the opposite way round from Pillow's speed.
        speed=10 - args.attachment_effort,
        max_bytes=getattr(args, "attachment_max_bytes", DEFAULT_MAX_BYTES),
        workers=args.attachment_workers,
        have_ffmpeg=ffmpeg_available(),
    )


def ffmpeg_available():
    """Whether an ffmpeg binary is on PATH. Videos are skipped, not failed, without it."""
    return shutil.which("ffmpeg") is not None


def summarise(counts):
    """One-line human summary of a phase, in a stable order."""
    # Every status must appear here or it is silently never printed: the comprehension
    # below filters the Counter down to this list.
    order = [
        STATUS_OK,
        STATUS_DOWNLOADED,
        STATUS_ORIGINAL,
        STATUS_DEDUPED,
        STATUS_EXISTS,
        STATUS_TOO_LARGE,
        STATUS_NO_FFMPEG,
        STATUS_FAILED,
    ]
    parts = [f"{status}={counts.get(status, 0)}" for status in order if counts.get(status)]
    return ", ".join(parts) if parts else "nothing to do"
