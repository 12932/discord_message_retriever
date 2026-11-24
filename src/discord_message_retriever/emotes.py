"""Save the custom emotes and stickers a log refers to.

A message that is nothing but `<:forsenScoots:1053336389900582952>` is unreadable
without the image, so these are as much a part of the archive as the attachments are.

This reads like a stripped-down `attachments.py`, and the reason is one fact: emote and
sticker CDN URLs carry no signature and never expire. There is no `?ex=&hm=`, no
twenty-four hour clock, and no token needed - the CDN is unauthenticated. Nothing here
is urgent and nothing here can be lost, which removes most of what `attachments.py` is:
no rescue file, no `abandon()`, no two-stage spool. An interrupt costs only the work
already in flight, and re-running converges on doing nothing.

It also removes content addressing. An emote's id *is* its identity - globally unique,
stable across renames, never edited - so a file named `{name}_{id}.{ext}` is already
keyed correctly, and hashing it would only buy dedup between ids that are by
construction never duplicates. That is why there is no blob store and no index here.

Everything is discovered from the messages themselves rather than from the guild emoji
endpoint, so this works on a log from two years ago for a guild we were thrown out of,
and costs no rate-limited requests.

Two lookups stand between a message and the network, and the common case never reaches
either disk or CDN:

  1. `EmotePool._seen`, every id this run has already decided about. At archive scale
     roughly 99% of jobs stop here, at the cost of one dict lookup.
  2. `AssetDirectory`, every id an earlier run already stored, from exactly one
     `os.scandir()` per directory for the whole run.
"""

import argparse
import contextlib
import functools
import json
import os
import queue
import re
import sys
import threading
import time
import unicodedata
from collections import Counter
from dataclasses import dataclass

import httpx
from alive_progress import alive_bar
from loguru import logger

from discord_message_retriever import bounded
from discord_message_retriever.cli import entry_point
from discord_message_retriever.logfile import iter_log

EMOJI_CDN = "https://cdn.discordapp.com/emojis"
STICKER_CDN = "https://cdn.discordapp.com/stickers"
# GIF stickers are the one kind cdn.discordapp.com does not carry.
STICKER_MEDIA = "https://media.discordapp.net/stickers"

DEFAULT_EMOTE_DIR = "emotes"
DEFAULT_STICKER_DIR = "stickers"

# Bounded by sockets rather than cores: this waits on the network, never on a CPU. These
# are tiny, edge-cached files, so the whole cost is round trips and the only way to go
# faster is to have more in the air. 32 is the width the Rust reference settled on, and
# its note is worth heeding - past that Discord's CDN starts dropping connections, so
# raising this costs files rather than saving time.
DEFAULT_EMOTE_WORKERS = 32

# How often the submit loop tallies what has come back. The standalone tool hands over
# every asset in a single submit() call, so without this nothing would be counted until
# finish() - leaving the progress bar frozen and its ETA meaningless while thousands of
# downloads completed behind it.
DRAIN_EVERY = 32

# `read` bounds a silent connection per attempt; bounded.Deadline bounds a trickling one.
CDN_TIMEOUT = httpx.Timeout(connect=5.0, read=20.0, write=20.0, pool=20.0)
DOWNLOAD_CHUNK = 64 * 1024

# Discord caps emoji at 256 KB and stickers at 512 KB, so this should never fire. It is
# a sanity ceiling against a redirect landing somewhere unexpected, not a policy knob,
# which is why there is no flag for it.
MAX_ASSET_BYTES = 8 * 1024 * 1024

# How old a staging file must be before it is assumed abandoned, as in attachments.py. An
# emote is written in milliseconds, so an hour is far past any live writer.
STALE_PARTIAL_AGE = 60 * 60

# 404: there is no file of that type. 415: there is a file but it will not be served as
# that type. Both are real answers about which formats exist, so both mean "try the next
# candidate". Everything else says nothing about formats and must not be read as one.
NO_SUCH_FORMAT = frozenset({404, 415})

# Discord's sticker format_type enum.
STICKER_PNG = 1
STICKER_APNG = 2
STICKER_LOTTIE = 3
STICKER_GIF = 4

STATUS_OK = "ok"
# Already on disk from an earlier run, found by id rather than by filename.
STATUS_EXISTS = "skipped-exists"
# Every candidate answered 404 or 415: the emote was deleted, or this server never had
# that format. Not a failure - a re-run produces the identical answer - so it must not
# drive a nonzero exit that nobody could ever clear.
STATUS_UNAVAILABLE = "unavailable"
# A sticker format_type this code does not know. Reported rather than guessed at.
STATUS_UNKNOWN_FORMAT = "unknown-format"
# A transport error, a 5xx, or a write that would not go through. The only status a
# re-run can clear, and so the only one that fails the run.
STATUS_FAILED = "failed"


@dataclass(frozen=True)
class EmoteSettings:
    """Everything a worker needs. Frozen, matching AttachmentSettings."""

    max_bytes: int = MAX_ASSET_BYTES


# --- naming ---------------------------------------------------------------------------

# The characters the reference implementation replaces, and only those. Deliberately not
# retriever.ILLEGAL_CHARS, which is a different set - it has no '#' and adds '〡' and '·'.
# Filenames here have to match the Rust downloader byte for byte so the two tools can
# share a directory, which makes this list a specification rather than a preference.
ILLEGAL_NAME_CHARS = '\\/?:<>|*#"'

# Mapped one for one, so the result is exactly as long as the name. No squeezing runs of
# separators, no truncation, no collision suffix: the id in the filename already makes
# every name unique, so none of that machinery would earn its complexity.
_SANITISE_TABLE = {ord(char): "_" for char in ILLEGAL_NAME_CHARS}
_SANITISE_TABLE.update({cp: "_" for cp in range(0x00, 0xA0) if unicodedata.category(chr(cp)) == "Cc"})


def sanitise_name(name):
    """A filesystem-safe form of `name`, matching the reference implementation exactly.

    Unicode and spaces survive untouched - a sticker called "Furry Snow Leopard Hmmm"
    keeps its spaces and a Japanese emote keeps its kana. Only characters that genuinely
    cannot appear in a path component are replaced.

    Trailing spaces and dots are preserved for that parity, which is fine on macOS and
    Linux and produces names Windows cannot open. Sticker names really do end in spaces.
    """
    return (name or "").translate(_SANITISE_TABLE)


def asset_filename(job, ext):
    """`{sanitised name}_{id}{ext}` - the reference layout, byte for byte."""
    return f"{sanitise_name(job.get('name'))}_{job['asset_id']}{ext}"


# --- where the bytes live ---------------------------------------------------------------


def emote_candidates(asset_id, animated):
    """(extension, url) pairs to try in order for one custom emoji.

    WebP must come before PNG for animated emotes, and the order is not cosmetic:
    Discord answers 415 for some animated GIFs while happily serving an animated WebP of
    the same emote. Asking for the PNG first would succeed, raise nothing, and silently
    store a single frame - the worst kind of failure, because nothing afterwards looks
    wrong. PNG stays last so an emote with neither animated form is still saved.

    No `size` parameter anywhere: omitting it is what makes the CDN hand over the stored
    original, which is what an archive wants.
    """
    if not animated:
        return [(".png", f"{EMOJI_CDN}/{asset_id}.png")]
    return [
        (".gif", f"{EMOJI_CDN}/{asset_id}.gif"),
        (".webp", f"{EMOJI_CDN}/{asset_id}.webp?animated=true"),
        (".png", f"{EMOJI_CDN}/{asset_id}.png"),
    ]


def sticker_candidates(asset_id, format_type):
    """(extension, url) pairs for one sticker, decided by format_type alone.

    Switching on the declared format rather than probing is not an optimisation. An APNG
    sticker also serves valid Lottie JSON from its .json URL, so a probe that tried
    .json first would store a vector animation for a raster sticker and never notice.

    An unknown format returns [], which the worker reports rather than guessing at.
    """
    if format_type in (STICKER_PNG, STICKER_APNG):
        # Both plain PNG and APNG stickers live at .png; an APNG is a real animation.
        return [(".png", f"{STICKER_CDN}/{asset_id}.png")]
    if format_type == STICKER_LOTTIE:
        # Vector animations served as Bodymovin JSON, stored raw. The CDN has no raster
        # form at all, so this is the whole asset rather than a fallback, and rendering
        # it would need a Lottie engine and throw away the source worth keeping.
        return [(".json", f"{STICKER_CDN}/{asset_id}.json")]
    if format_type == STICKER_GIF:
        # The CDN 404s these; media.discordapp.net is where they actually live. It also
        # appears to downscale to 128px by default, while Discord stores them at 320, so
        # the size is asked for first and the bare URL kept as a fallback in case that
        # parameter is ever rejected. The CDN trails both in case it ever carries them.
        return [
            (".gif", f"{STICKER_MEDIA}/{asset_id}.gif?size=320"),
            (".gif", f"{STICKER_MEDIA}/{asset_id}.gif"),
            (".gif", f"{STICKER_CDN}/{asset_id}.gif"),
        ]
    return []


def candidates_for(job):
    """Every (extension, url) to try for `job`, in order. Empty means "do not guess"."""
    if job["kind"] == "emote":
        return emote_candidates(job["asset_id"], job["animated"])
    return sticker_candidates(job["asset_id"], job["format_type"])


# --- discovery --------------------------------------------------------------------------

# Bounded on every axis, which is what makes it safe over a hundred thousand arbitrary
# content strings: a fixed character class capped at 64, an id capped at 25 digits, and
# no alternation to backtrack through, so a pathological message cannot make this
# quadratic. Validated against 200k real messages - it finds exactly the same id set as
# a permissive `[^:<>]+` pattern, because Discord restricts emoji names to this charset.
EMOTE_PATTERN = re.compile(r"<(a?):([A-Za-z0-9_~]{1,64}):(\d{15,25})>")


def emote_job(asset_id, name, animated):
    return {
        "kind": "emote",
        "asset_id": str(asset_id),
        "name": name or "",
        "animated": bool(animated),
        "format_type": 0,
    }


def sticker_job(asset_id, name, format_type):
    return {
        "kind": "sticker",
        "asset_id": str(asset_id),
        "name": name or "",
        "animated": False,
        "format_type": format_type,
    }


def merge_jobs(jobs, into=None):
    """Fold `jobs` into a dict keyed (kind, id), with animated evidence winning.

    Animated is a one-way merge for a reason. An inline `<a:` marker is unambiguous, but
    a reaction's `animated` key is present only when true, so its absence means "not
    stated" rather than "static". Letting a later static-looking sighting overwrite a
    positive one would flatten an animation to a single frame.
    """
    merged = {} if into is None else into
    for job in jobs:
        key = (job["kind"], job["asset_id"])
        existing = merged.get(key)
        if existing is None:
            merged[key] = dict(job)
        elif job["animated"]:
            existing["animated"] = True
    return merged


def _is_snowflake(asset_id):
    """Whether `asset_id` is plain digits, the only thing safe to put in a filename and a URL."""
    asset_id = str(asset_id or "")
    return asset_id.isascii() and asset_id.isdigit()


def _merge_emoji(emoji, merged):
    """Fold in one emoji object, the shape reactions, poll answers and buttons all carry."""
    # A unicode emoji has a null `id` and the character itself in `name`: nothing to fetch.
    if _is_snowflake(emoji.get("id")):
        merge_jobs([emote_job(emoji["id"], emoji.get("name"), emoji.get("animated"))], merged)


def _merge_emotes_under(node, merged):
    """Fold in every emote beneath `node`: markup in any string, and any `emoji` object."""
    if isinstance(node, str):
        for animated, name, asset_id in EMOTE_PATTERN.findall(node):
            merge_jobs([emote_job(asset_id, name, animated == "a")], merged)
    elif isinstance(node, list):
        for item in node:
            _merge_emotes_under(item, merged)
    elif isinstance(node, dict):
        for key, value in node.items():
            if key == "emoji" and isinstance(value, dict):
                _merge_emoji(value, merged)
            else:
                _merge_emotes_under(value, merged)


def collect_jobs(message):
    """Every emote and sticker on `message`, deduped by id. Returns [] when there are none.

    Emotes come from the inline `<:name:id>` markup in the content and from the emoji on
    each reaction; skipping reactions would lose about a quarter of the distinct ids in
    a real log, because plenty of emotes are only ever reacted with. Embeds, polls and
    components are searched whole, since bots put markup in any of their text. Stickers
    come from `sticker_items` and from the legacy `stickers` array, which routinely
    carry the same sticker on one message.

    A forward is empty at the top level and carries the real message in
    `message_snapshots`, usually from another guild, so no other message would ever
    supply its ids.

    Unlike attachments.collect_jobs this does not record the message id. An emote has no
    attribution to preserve - it belongs to a guild, and the same id from two messages is
    one file.
    """
    merged = {}

    for key in ("content", "embeds", "poll", "components"):
        if message.get(key):
            _merge_emotes_under(message[key], merged)

    for reaction in message.get("reactions") or []:
        _merge_emoji(reaction.get("emoji") or {}, merged)

    for key in ("sticker_items", "stickers"):
        for sticker in message.get(key) or []:
            if not _is_snowflake(sticker.get("id")):
                continue
            # Defaults to 0, which no candidate table matches, so an entry without a
            # declared format is reported rather than guessed at.
            merge_jobs(
                [sticker_job(sticker["id"], sticker.get("name"), sticker.get("format_type", 0))],
                merged,
            )

    for snapshot in message.get("message_snapshots") or []:
        merge_jobs(collect_jobs(snapshot.get("message") or {}), merged)

    return list(merged.values())


# --- fetching ---------------------------------------------------------------------------


def _fetch(url, max_bytes, client=None):
    """Fetch `url`. Returns (bytes, None), or (None, status) when the format is absent.

    A 404 or a 415 is an answer about which formats exist, and comes back for the caller
    to act on. Anything else raises: a timeout or a 5xx says nothing about formats, so
    treating it as "try the next candidate" would store a WebP for an emote whose GIF was
    merely briefly unavailable - and the id-keyed skip check would then make that wrong
    answer permanent.

    Streamed with a cap rather than read whole, and the same seam attachments._download
    is: this is the single function the test suite stubs.
    """
    session = client if client is not None else httpx.Client(timeout=CDN_TIMEOUT, follow_redirects=True)
    deadline = bounded.Deadline()
    try:
        with session.stream("GET", url) as response:
            if response.status_code in NO_SUCH_FORMAT:
                return None, response.status_code
            response.raise_for_status()
            raw = bounded.read_capped(response, max_bytes, deadline, DOWNLOAD_CHUNK)
            if raw is None:
                raise ValueError(f"larger than {max_bytes} bytes")
        return raw, None
    finally:
        if client is None:
            session.close()


def _write_bytes(raw, destination):
    """Write `raw` to `destination` atomically.

    Staged and renamed for the reason backoff.py stages its state file: a final name must
    never hold a torso. A graceful failure can clean up after itself; nothing cleans up
    after a SIGKILL except never claiming the name early - and the skip check trusts any
    file it finds, so a truncated one would be believed forever.

    os.replace rather than the hardlink dance in attachments._commit: that exists only
    because content-derived names make two writers agree on a name for identical bytes.
    Here the name is a function of the id, one asset is fetched at most once per run, and
    two concurrent runs would write identical bytes anyway.
    """
    parent = os.path.dirname(destination)
    if parent:
        os.makedirs(parent, exist_ok=True)
    # The pid keeps two concurrent runs sharing a directory off each other's partials.
    partial = f"{destination}.{os.getpid()}.part"
    try:
        with open(partial, "wb") as handle:
            handle.write(raw)
        os.replace(partial, destination)
    finally:
        if os.path.exists(partial):
            with contextlib.suppress(OSError):
                os.remove(partial)


def _discard_if_abandoned(entry, max_age=STALE_PARTIAL_AGE):
    """Delete the staging file `entry` if it is old enough that no live writer owns it.

    The finally above covers every failure but a hard kill mid-write, which leaves its
    `.part` where nothing would ever look for it again. Age is the safe test for that: a
    concurrent run's staging file is younger than any cutoff worth having.
    """
    with contextlib.suppress(OSError):
        if entry.stat().st_mtime < time.time() - max_age:
            os.remove(entry.path)


def download_asset(job, outdir, settings, client=None):
    """Fetch one emote or sticker into `outdir`. Returns (job, status, detail, path).

    Runs on a pool thread, so it raises nothing: every outcome comes back as a status for
    the caller to tally, exactly as download_attachment does.

    Candidates are tried in order and the first one served wins.
    """
    candidates = candidates_for(job)
    if not candidates:
        return job, STATUS_UNKNOWN_FORMAT, f"format_type {job['format_type']!r}", None

    refused = []
    try:
        for ext, url in candidates:
            raw, code = _fetch(url, settings.max_bytes, client)
            if raw is None:
                refused.append(f"{code} for {ext}")
                continue
            destination = os.path.join(outdir, asset_filename(job, ext))
            _write_bytes(raw, destination)
            return job, STATUS_OK, "", destination
    except Exception as exc:  # noqa: BLE001 - one bad emote must not end the run
        return job, STATUS_FAILED, f"{type(exc).__name__}: {exc}", None

    # Every format refused. The emote was deleted from Discord, or this server never had
    # it. A re-run gets the same answer, so this is news rather than a failure.
    return job, STATUS_UNAVAILABLE, ", ".join(refused), None


# --- what is already on disk ------------------------------------------------------------


class AssetDirectory:
    """Which asset ids a directory already holds, from exactly one scan of it.

    One os.scandir() per directory for the whole run, held in a dict; every check after
    that is a dict lookup with no filesystem call at all. There is deliberately no stat,
    exists or glob per asset - with several thousand ids against a directory of several
    thousand entries, a glob per asset is tens of millions of dirent comparisons, and
    glob would also read a `[` in the *directory path* as pattern syntax and silently
    match nothing.

    Keyed on the id alone, never on `{name}_{id}`. Emotes get renamed upstream, and the
    reference implementation - which keys on the pair - has seventeen pairs of duplicate
    files on disk to show for it. The id is the identity; the name is decoration that
    happens to be in the filename.

    That also subsumes probing each candidate extension, and is strictly stronger than
    doing so: an animated emote saved as .webp last run is found without knowing which
    extensions were ever tried, so the .gif that was never there is never re-requested.

    Read lazily and exactly once. Nothing invalidates it and nothing needs to - this run
    is the only writer, and its own writes are already covered by the pool's seen map,
    which sits in front of this.

    The scan is also where abandoned staging files are cleared, since it passes every one
    of them anyway: a second listing just to sweep would break the one-scan promise. The
    only stat it adds is on those, never on an asset.
    """

    def __init__(self, path):
        self.path = path
        self._by_id = None

    def holds(self, asset_id):
        """The filename already storing `asset_id`, or None."""
        return self._scan().get(asset_id)

    def _scan(self):
        if self._by_id is None:
            self._by_id = {}
            with contextlib.suppress(OSError):  # an absent directory holds nothing
                for entry in os.scandir(self.path):
                    if entry.name.endswith(".part"):
                        _discard_if_abandoned(entry)
                        continue
                    if entry.name.startswith("."):
                        continue
                    # rpartition, not partition: an emote genuinely named `foo_123` with
                    # id 456 is stored as `foo_123_456.png`, and only the last segment
                    # is the id.
                    asset_id = os.path.splitext(entry.name)[0].rpartition("_")[2]
                    if asset_id.isdigit():
                        self._by_id[asset_id] = entry.name
            if self._by_id:
                logger.info(f"{len(self._by_id):,} already stored in {self.path}")
        return self._by_id


# --- the pool ---------------------------------------------------------------------------


class EmotePool:
    """A thread pool that fetches emotes and stickers as the walk produces them.

    Structurally DownloadPool with the urgency removed. What stays is the discipline that
    makes a background pool safe: the executor is created lazily so a run that meets no
    emotes spawns nothing, and everything touching the terminal, the log or the failures
    file happens on the caller's thread in drain_results() - the completion callback does
    bookkeeping only, because loguru and alive_progress writes from pool threads garble
    the live bar.

    What goes is abandon(), the rescue file and the orphan bookkeeping. Those exist in
    attachments.py because a lost signed URL is unrecoverable. These URLs never expire,
    so an interrupt drops the tail and the next run picks it up.
    """

    def __init__(self, emote_dir, sticker_dir, settings, workers=None):
        self._dirs = {
            "emote": os.path.normpath(emote_dir),
            "sticker": os.path.normpath(sticker_dir),
        }
        self._scans = {kind: AssetDirectory(path) for kind, path in self._dirs.items()}
        self._settings = settings
        self._workers = workers or DEFAULT_EMOTE_WORKERS
        self._pool = None
        self._client = None
        self._closed = False
        self._lock = threading.Lock()
        self._pending = {}  # Future -> job, handed to the pool and not yet resolved
        self._results = queue.SimpleQueue()
        self._failures = {}  # path -> open handle
        self._failure_count = 0
        self._bar = None
        self._bar_advance = False
        self._bar_text = True
        # (kind, id) -> job, for everything this run has already decided about. A plain
        # dict rather than the array+bisect of AttachmentIndex: that exists because
        # attachment ids run to the millions, where 22 MB beats 500. Here the population
        # is a few thousand, so O(1) on the hottest path in the module beats O(log n).
        self._seen = {}
        self.counts = Counter()
        self.submitted = 0
        # Distinct assets an earlier run already stored, and occurrences of an id this
        # run had already handled. Kept apart because `submitted` drives the pool's
        # lifecycle while these two answer "did this run find anything at all".
        self.seen = 0
        self.repeats = 0

    # -- feeding -----------------------------------------------------------------------

    def submit(self, jobs):
        """Hand a message's emotes and stickers to the pool. Never blocks - see DownloadPool.submit.

        No orphan bookkeeping on the way out, unlike DownloadPool.submit: an interrupt
        here loses nothing that cannot simply be fetched again.
        """
        if not jobs:
            return
        self.drain_results()
        for index, job in enumerate(jobs):
            # The walk calls this once per message and drains again per page, so this
            # only bites the standalone tool, which hands over every asset at once. One
            # drain at the top of an 11,000-job call means nothing is tallied until
            # finish(): the bar sits still, its rate reads an order of magnitude low, and
            # the ETA is nonsense - while the downloads themselves run at full speed.
            if index and not index % DRAIN_EVERY:
                self.drain_results()
            self._submit_one(job)

    def _submit_one(self, job):
        key = (job["kind"], job["asset_id"])
        if key in self._seen:
            # The overwhelmingly common case - a few thousand distinct emotes recurring
            # across hundreds of thousands of messages - so it has to cost one dict
            # lookup and nothing else. Deliberately not routed through _tally: counting
            # every occurrence would bury the real numbers under a six-figure "skipped"
            # and make the progress bar mostly no-ops.
            self.repeats += 1
            return
        # Recorded before the disk check, so even an already-stored asset is looked up
        # once rather than once per occurrence.
        self._seen[key] = job

        existing = self._scans[job["kind"]].holds(job["asset_id"])
        if existing is not None:
            # Routed through the tally rather than returned quietly, so the summary can
            # say the run found emotes and simply had them all already.
            self.seen += 1
            self._tally((job, STATUS_EXISTS, "", existing))
            return

        if self._closed:
            return

        self._ensure_pool()
        future = self._pool.submit(download_asset, job, self._dirs[job["kind"]], self._settings, self._client)
        # Registered before the callback: a job that finishes instantly invokes _on_done
        # synchronously, and it must find itself in _pending.
        with self._lock:
            self._pending[future] = job
        self.submitted += 1
        future.add_done_callback(functools.partial(self._on_done, job))

    def _ensure_pool(self):
        if self._pool is None:
            for path in self._dirs.values():
                os.makedirs(path, exist_ok=True)
            # One client shared by every worker, unlike attachments._download's per-call
            # one. For a 4 MB photo a TLS handshake is noise; for a 20 KB emote it is the
            # whole cost, and the standalone tool would otherwise spend its runtime
            # handshaking several thousand times. httpx.Client is thread-safe.
            self._client = httpx.Client(
                timeout=CDN_TIMEOUT,
                follow_redirects=True,
                limits=httpx.Limits(max_connections=self._workers),
            )
            self._pool = bounded.DaemonPool(self._workers, "emote-dl")
            logger.info(
                f"Downloading emotes into {self._dirs['emote']} and stickers into "
                f"{self._dirs['sticker']} using {self._workers} download thread(s)"
            )

    def _on_done(self, job, future):
        """Runs on a pool thread. Bookkeeping only - no logging, no bar, no file I/O."""
        with self._lock:
            self._pending.pop(future, None)
        if future.cancelled():
            return
        try:
            self._results.put(future.result())
        except BaseException as exc:  # noqa: BLE001 - callbacks must never raise
            # download_asset catches Exception itself, so reaching here is pathological.
            # It still goes to the tally rather than being dropped: a job that vanished
            # silently would leave the counts not adding up to what was submitted.
            self._results.put((job, STATUS_FAILED, f"{type(exc).__name__}: {exc}", None))

    # -- reporting ---------------------------------------------------------------------

    def drain_results(self):
        """Tally everything the pool has returned since the last call. Never blocks."""
        while True:
            try:
                result = self._results.get_nowait()
            except queue.Empty:
                return
            self._tally(result)

    def _tally(self, result):
        job, status, detail, _path = result
        self.counts[status] += 1
        if status == STATUS_FAILED:
            self._record_failure(job, detail)
            logger.warning(f"{job['kind']} {job['name']} ({job['asset_id']}): {detail}")
        elif status == STATUS_UNKNOWN_FORMAT:
            self._record_failure(job, detail)
            logger.warning(f"Sticker {job['name']} ({job['asset_id']}) has unknown {detail}; not guessing a URL for it")
        if self._bar is not None:
            if self._bar_advance:
                self._bar()
            if self._bar_text:
                self._bar.text = f"emo: {sum(self.counts.values()):,} fetched, {len(self._pending)} in flight"

    def _record_failure(self, job, detail):
        """Append one failure, flushed immediately, to the file for its kind."""
        path = self.failures_path(job["kind"])
        self._failure_count += 1
        try:
            if path not in self._failures:
                self._failures[path] = open(path, "a+", encoding="utf-8")  # noqa: SIM115
            self._failures[path].write(f"{json.dumps({**job, 'error': detail})}\n")
            self._failures[path].flush()
        except OSError as exc:
            logger.error(f"Could not write {path}: {exc}")

    def failures_path(self, kind):
        return f"{self._dirs[kind]}.failed.jsonl"

    @contextlib.contextmanager
    def report_to(self, bar, advance=False, text=True):
        """Show progress on `bar` for the duration of the block.

        `text` is what lets this share a walk with the attachment pool: alive_progress
        offers one text slot per bar, so when both pools are running only one may write
        it, and the attachment pool wins because it is the one racing a clock.
        """
        self._bar, self._bar_advance, self._bar_text = bar, advance, text
        try:
            yield
        finally:
            self._bar, self._bar_advance, self._bar_text = None, False, True

    # -- winding down ------------------------------------------------------------------

    def finish(self):
        """Wait for everything already submitted.

        Bounded by each download's own deadline, never open-ended; usually seconds.
        Opens its own bar only when there is something to wait for and no live bar to
        report into.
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
            alive_bar(total=remaining, title="Emote downloads") as bar,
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

    def close(self):
        """Shut the pool down and close what it was appending to. Idempotent.

        Drains first, which DownloadPool.close can skip only because abandon() has always
        drained before it. Here there is no abandon(), so anything that landed while the
        caller was winding down would otherwise go untallied.
        """
        self._closed = True
        self.drain_results()
        if self._pool is not None:
            self._pool.stop()
            self._pool.shutdown(wait=False, cancel_futures=True)
        if self._client is not None:
            with contextlib.suppress(Exception):
                self._client.close()
            self._client = None
        for handle in self._failures.values():
            with contextlib.suppress(OSError):
                handle.close()
        self._failures = {}
        if self._failure_count:
            logger.error(f"{self._failure_count} emote/sticker download(s) failed")


# --- reporting --------------------------------------------------------------------------


def summarise(counts):
    """One-line human summary, in a stable order.

    Its own order list rather than attachments.summarise's: that one is hardcoded to its
    own statuses, and a status missing from the list is silently never printed. The test
    suite asserts every STATUS_ constant in this module appears below, so adding one
    without listing it fails loudly instead of disappearing.
    """
    order = (STATUS_OK, STATUS_EXISTS, STATUS_UNAVAILABLE, STATUS_UNKNOWN_FORMAT, STATUS_FAILED)
    parts = [f"{status}={counts[status]}" for status in order if counts.get(status)]
    return ", ".join(parts) if parts else "nothing to do"


# --- command line -----------------------------------------------------------------------


def add_tuning_arguments(parser):
    """The directory and worker flags, shared by every tool that touches emotes."""
    parser.add_argument(
        "--emote-dir",
        default=DEFAULT_EMOTE_DIR,
        help=f"Directory to save emotes into, created if needed (default: {DEFAULT_EMOTE_DIR})",
    )
    parser.add_argument(
        "--sticker-dir",
        default=DEFAULT_STICKER_DIR,
        help=(f"Directory to save stickers into, created if needed (default: {DEFAULT_STICKER_DIR})"),
    )
    parser.add_argument(
        "--emote-workers",
        type=int,
        default=DEFAULT_EMOTE_WORKERS,
        help=f"Parallel emote/sticker downloads (default: {DEFAULT_EMOTE_WORKERS})",
    )


def add_arguments(parser):
    """Attach the emote flags to `parser`. One flag covers emotes and stickers both.

    On by default, unlike --download-attachments, and the asymmetry is deliberate.
    Attachments are an open-ended bet on bandwidth and disk that only the person running
    it can size; a guild's whole emote set is a few thousand files of a few KB, fetched
    once and skipped by an id lookup forever after. A message that is nothing but
    `<:forsenScoots:1053336389900582952>` is unreadable without the image, so the archive
    is incomplete without them, and the cost of collecting them is close to nothing.

    Off is still one flag away, and nothing is lost by turning it off either - the URLs
    never expire, so `discord-emote-download` can fill the gap from the log afterwards.
    """
    parser.add_argument(
        "--download-emotes",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "Save the custom emotes and stickers the messages refer to, found in the "
            "messages themselves rather than from the guild (default: on; "
            "--no-download-emotes turns it off). Unlike attachments there is no "
            "deadline: these CDN links are unsigned and never expire, so an interrupt "
            "loses nothing and a re-run skips whatever is already on disk."
        ),
    )
    add_tuning_arguments(parser)


def validate_arguments(args):
    """Reject an unusable worker count, before a long run rather than after it."""
    if args.emote_workers < 1:
        logger.error("--emote-workers must be at least 1")
        sys.exit(1)


def settings_from_args(_args):
    return EmoteSettings()


def scan_log_for_assets(path):
    """Every distinct emote and sticker in the log at `path`, animated evidence merged.

    A whole pass before anything is fetched, which is what makes bulk downloading
    correct. Animated-ness is only knowable from the data - an inline `<a:` says so
    outright, a reaction says so only when it is true - so deciding on the first sighting
    would flatten an emote whose first appearance happened to be a reaction that omitted
    the flag. Seeing every sighting first removes that whole class of error.

    Affordable because the ids are few: a hundred thousand messages yield a few thousand
    distinct assets, so this holds thousands of small dicts, not the log.
    """
    merged = {}
    messages = 0
    with alive_bar(title="Scanning log") as bar:
        for message in iter_log(path):
            messages += 1
            bar()
            merge_jobs(collect_jobs(message), merged)
    logger.info(f"{messages:,} message(s) refer to {len(merged):,} distinct emote(s) and sticker(s)")
    return list(merged.values())


@entry_point
def main():
    """Entry point for discord-emote-download: pull every asset an existing log refers to.

    Nothing like discord-attachment-rescue, despite the shape. That tool races a
    twenty-four hour clock against expiring signatures; these URLs carry no signature at
    all, so a log from 2024 yields exactly what this morning's does, this can be
    interrupted at any point, and re-running converges on doing nothing.
    """
    parser = argparse.ArgumentParser(
        description=(
            "Download the custom emotes and stickers referenced by an existing JSONL "
            "log. Needs no Discord token: the CDN URLs are unauthenticated and never "
            "expire. Interruptible and idempotent - anything already saved is skipped."
        )
    )
    parser.add_argument("logfile", help="A log from discord-message-retriever: plain .jsonl or zstd .jsonl.zst")
    add_tuning_arguments(parser)
    args = parser.parse_args()
    validate_arguments(args)

    jobs = scan_log_for_assets(args.logfile)
    if not jobs:
        logger.info("No emotes or stickers are referenced by this log")
        return

    pool = EmotePool(args.emote_dir, args.sticker_dir, settings_from_args(args), workers=args.emote_workers)
    interrupted = False
    try:
        with alive_bar(total=len(jobs), title="Emotes") as bar, pool.report_to(bar, advance=True):
            pool.submit(jobs)
            pool.finish()
    except KeyboardInterrupt:
        interrupted = True
        logger.warning("Interrupted - nothing is lost; re-run to carry on where this stopped")
    finally:
        pool.close()

    logger.info(f"Emotes and stickers: {summarise(pool.counts)}")

    if interrupted:
        sys.exit(130)
    if pool.counts[STATUS_FAILED]:
        logger.error(
            f"{pool.counts[STATUS_FAILED]} download(s) failed; re-run whenever suits - these URLs never expire, so nothing was lost"
        )
        sys.exit(1)


if __name__ == "__main__":
    main()
