import argparse
import contextlib
import datetime
import json
import os
import queue
import re
import sys
import threading
import time
import urllib.parse
from collections import Counter
from typing import NamedTuple

import arrow
import emoji
import httpx
from alive_progress import alive_bar
from loguru import logger

from discord_message_retriever import attachments as attachments_module
from discord_message_retriever import emotes as emotes_module

# Constants
DISCORD_API_ENDPOINT = "https://discord.com/api/v9"
DISCORD_EPOCH = 1420070400000
MSG_LIMIT = 100
ILLEGAL_CHARS = ["<", ">", ":", '"', "/", "\\", "|", "?", "*", "〡", "·"]

# All four phases are bounded. A bare (connect, read) tuple leaves write and pool as
# None, i.e. unlimited - which can hang a run indefinitely now that failures retry
# instead of bailing out on the first error.
DEFAULT_TIMEOUT = httpx.Timeout(connect=3.3, read=9.3, write=9.3, pool=9.3)

# Retry policy. Discord rate limits message listing aggressively, and a 429 or a
# blip must never be mistaken for "this channel has no more messages".
MAX_ATTEMPTS = 5
ACCESS_DENIED_STATUS = {401, 403, 404}
BACKOFF_BASE = 1.5
MAX_BACKOFF = 60.0
# A wait the server explicitly asked for is trusted well past our own backoff cap -
# Discord sometimes wants minutes - but still bounded, so a garbage retry-after header
# cannot park a run for hours.
MAX_SERVER_DELAY = 15 * 60.0


def is_retryable_status(status_code):
    """Whether a response status is worth retrying.

    429 is Discord pushing back. Anything >= 500 covers both Discord's own 5xx and the
    Cloudflare edge in front of it, whose 520-524 blips used to be treated as fatal and
    truncate a channel mid-run.
    """
    return status_code == 429 or status_code >= 500


# Channel types that can be asked for messages directly, from Discord's channel type
# enum. Categories (4) and directories (14) hold nothing; forums (15) and media (16)
# hold their content in threads, which /guilds/{id}/channels does not list - those are
# reached through the thread listings below instead.
MESSAGE_CHANNEL_TYPES = {
    0,  # GUILD_TEXT
    2,  # GUILD_VOICE (voice channels carry a text chat)
    5,  # GUILD_ANNOUNCEMENT
    13,  # GUILD_STAGE_VOICE
}

# DM-ness comes from the type field. It used to be inferred from a missing "name" key,
# which broke on group DMs: their objects carry name: null until someone sets one.
DM_CHANNEL_TYPES = {
    1,  # DM
    3,  # GROUP_DM
}

# Threads are ordinary channels once their ids are known - same /messages endpoint,
# same pagination - they are just listed differently.
THREAD_TYPES = {
    10,  # ANNOUNCEMENT_THREAD
    11,  # PUBLIC_THREAD
    12,  # PRIVATE_THREAD
}

# Channel types whose threads can be listed. Voice channels cannot hold threads; for
# forums and media the threads are the only content there is.
THREAD_PARENT_TYPES = {0, 5, 15, 16}

# The write worker drains write_queue, and all_lines collects formatted text lines
# when a whole guild is being merged into one sorted file.
write_queue: queue.Queue = queue.Queue()
all_lines: list[str] = []

# Pushed onto write_queue to tell the worker to flush and exit.
WRITE_SENTINEL = object()

# Set when the writer cannot write at all, so a run that produced no output on disk
# cannot exit 0 claiming success.
writer_failed = threading.Event()

# Most filesystems cap a single name at 255 bytes.
MAX_FILENAME_BYTES = 255

# Generated logs land here rather than scattering across the working directory. Relative,
# so it follows wherever the tool is run from.
DEFAULT_LOG_DIR = "logs"

HTTPX_CLIENT: httpx.Client | None = None


class DiscordApiError(RuntimeError):
    """A Discord API request could not be completed."""


class DiscordAccessError(DiscordApiError):
    """Discord refused the request outright (missing permissions, or gone)."""


def get_auth_token():
    token = os.environ.get("DISCORD_TOKEN")
    if not token:
        logger.error(
            "No Discord token found. Set the DISCORD_TOKEN environment variable, e.g. "
            "DISCORD_TOKEN=... discord-message-retriever <id> txt channel"
        )
        sys.exit(1)
    return token


def build_client(token):
    headers = {
        # Matches what the Electron client the user-agent claims to be actually sends.
        # The br and zstd decoders only exist because httpx is installed with the
        # [brotli,zstd] extras - advertising an encoding whose decoder is missing makes
        # httpx raise on the response body rather than fall back.
        "accept-encoding": "gzip, deflate, br, zstd",
        "accept-language": "en-US",
        "authorization": token,
        "accept": "*/*",
        "authority": "discord.com",
        "user-agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) discord/0.0.402 Chrome/138.0.7204.251 Electron/37.6.0 Safari/537.36",
    }
    return httpx.Client(headers=headers, timeout=DEFAULT_TIMEOUT)


def retry_delay(response, attempt):
    """Seconds to wait before retrying, preferring Discord's own advice.

    The server's number is honoured even when it exceeds our own backoff cap: sleeping
    shorter than asked just spends another attempt on a guaranteed 429.
    """
    for header in ("retry-after", "x-ratelimit-reset-after"):
        value = response.headers.get(header)
        if value:
            try:
                return min(float(value), MAX_SERVER_DELAY)
            except ValueError:
                pass
    return backoff_delay(attempt)


def backoff_delay(attempt):
    return min(BACKOFF_BASE**attempt, MAX_BACKOFF)


def sanitise_string(text):
    return strip_emoji_from_string(text).translate({ord(c): None for c in ILLEGAL_CHARS})


def strip_emoji_from_string(text):
    """Remove emoji from `text`, leaving every other script intact.

    This defers to Unicode's emoji data instead of hand-rolled codepoint ranges. The
    previous character class spanned U+24C2-U+1F251, which covers all of CJK Unified
    Ideographs, so any Chinese, Japanese or Korean name was silently deleted. It also
    handles whole sequences - ZWJ families, skin tone modifiers, flags, keycaps - rather
    than leaving orphaned joiners and variation selectors behind in the filename.
    """
    return emoji.replace_emoji(text, replace="")


def timestamp_from_snowflake(message_id):
    """UTC datetime a snowflake encodes. Every Discord id carries its own creation time."""
    milliseconds = (int(message_id) >> 22) + DISCORD_EPOCH
    return datetime.datetime.fromtimestamp(milliseconds / 1000, datetime.UTC)


# Super simple json to dumb text, attachment links are appended to the text
def parse_jsonmsg_to_text(jsonmsg, channel_name):
    # Every other field here is read defensively; the id was not, so one malformed
    # message could kill a multi-hour scrape with a KeyError.
    message_id = jsonmsg.get("id")
    # The placeholder must parse as a real datetime: the merged-file sort reads these
    # timestamps back, and the old "0000-00-00" crashed strptime at the very end of a
    # run. The epoch predates every Discord message, so it sorts first.
    timestamp_human = timestamp_from_snowflake(message_id).strftime("%Y-%m-%d %H:%M:%S") if message_id else "1970-01-01 00:00:00"
    author = jsonmsg.get("author", {})
    author_name = author.get("username", "Unknown").replace(" ", "")
    discriminator = author.get("discriminator", "0000")
    author_id = author.get("id", "Unknown")
    content = jsonmsg.get("content", "")

    for attachment in jsonmsg.get("attachments", []):
        content += f" {attachment.get('url', '')}"

    return f"[{timestamp_human} UTC] #{channel_name} <{author_id}> {author_name}#{discriminator}: {content}"


def request_api_data(url):
    """GET `url`, retrying rate limits and transient failures.

    Returns the decoded JSON body. Raises DiscordAccessError if Discord refuses the
    request, or DiscordApiError if it could not be completed. Never returns None, so
    callers cannot mistake a failed request for an empty result.
    """
    last_error = None

    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            response = HTTPX_CLIENT.get(url)
        except httpx.RequestError as exc:
            last_error = f"transport error ({exc})"
            delay = backoff_delay(attempt)
        else:
            if response.status_code in ACCESS_DENIED_STATUS:
                raise DiscordAccessError(f"HTTP {response.status_code} for {url}")
            if not is_retryable_status(response.status_code):
                if response.is_error:
                    raise DiscordApiError(f"HTTP {response.status_code} for {url}: {response.text[:200]}")
                try:
                    return response.json()
                except json.JSONDecodeError as exc:
                    raise DiscordApiError(f"malformed JSON from {url}") from exc
            last_error = f"HTTP {response.status_code}"
            delay = retry_delay(response, attempt)

        if attempt == MAX_ATTEMPTS:
            break
        logger.warning(f"{last_error} for {url} - retrying in {delay:.1f}s (attempt {attempt}/{MAX_ATTEMPTS})")
        time.sleep(delay)

    raise DiscordApiError(f"gave up on {url} after {MAX_ATTEMPTS} attempts: {last_error}")


def get_api_data(url):
    """Best-effort GET for optional metadata, where a default is an acceptable answer.

    Returns None on failure. Do not use on the message pagination path, where None is
    indistinguishable from "no more messages" - use request_api_data there.
    """
    try:
        return request_api_data(url)
    except DiscordApiError as exc:
        logger.error(exc)
        return None


def get_guild_channels(guild_id):
    """Every channel object in the guild.

    Raises DiscordApiError if the listing could not be fetched. An empty guild and a
    failed request must not look alike, or a guild run would exit 0 having read
    nothing - the exact ambiguity request_api_data exists to prevent.
    """
    return request_api_data(f"{DISCORD_API_ENDPOINT}/guilds/{guild_id}/channels") or []


def message_channel_ids(channels):
    """Ids of the channels in `channels` that can be asked for messages directly.

    Forums and media channels are skipped here but not lost: their content lives in
    threads, which collect_threads picks up.
    """
    ids = [c.get("id") for c in channels if c.get("type") in MESSAGE_CHANNEL_TYPES and c.get("id")]
    skipped = len(channels) - len(ids)
    if skipped:
        logger.info(f"Skipping {skipped} channel(s) that cannot hold messages directly")
    return ids


def get_channels(guild_id):
    """Ids of the guild's directly readable channels. Raises like get_guild_channels."""
    return message_channel_ids(get_guild_channels(guild_id))


class ThreadSummary(NamedTuple):
    """What a thread listing already told us, reduced to the fields callers use.

    These listings are walked on every top-up anyway. Extracting only the id threw away
    last_message_id, which is the whole difference between a thread that has gone quiet
    and one that has just been revived - and it costs nothing to keep.
    """

    id: str
    # Highest message snowflake Discord reports for the thread, or None when absent.
    # Compared against the log's cursor it is a free "there is something new here"
    # signal; absent means "no idea", never "nothing".
    last_message_id: int | None
    # Whether the object's declared type really is a thread type. These endpoints return
    # threads by definition, so a missing type is trusted; a present and wrong one is
    # not. This may only ever withhold a deferral, never a fetch.
    is_thread: bool


def _thread_summary(thread):
    declared = thread.get("type")
    return ThreadSummary(
        thread["id"],
        _parse_snowflake(thread.get("last_message_id")),
        declared is None or declared in THREAD_TYPES,
    )


def get_active_threads(guild_id, parent_id=None):
    """The guild's active threads, optionally only those under `parent_id`.

    One request covers the whole guild. Raises like request_api_data: a listing that
    failed must not read as a guild with no threads.
    """
    data = request_api_data(f"{DISCORD_API_ENDPOINT}/guilds/{guild_id}/threads/active")
    threads = (data.get("threads") or []) if isinstance(data, dict) else []
    if parent_id is not None:
        threads = [t for t in threads if t.get("parent_id") == str(parent_id)]
    return [_thread_summary(t) for t in threads if t.get("id")]


def get_archived_threads(channel_id):
    """`channel_id`'s public archived threads, walking the pagination.

    Pages are keyed by archive timestamp, newest first, 100 per page. Raises like the
    message walk: what a failure means depends on the caller. Private archived threads
    use a different, membership-based endpoint and are not covered.

    archive_timestamp drives the pagination and deliberately does not reach the record:
    it dates the archiving rather than the last message, and last_message_id answers
    that question exactly.
    """
    threads_found = []
    seen = set()
    before = None

    while True:
        url = f"{DISCORD_API_ENDPOINT}/channels/{channel_id}/threads/archived/public?limit=100"
        if before:
            # The cursor is an ISO timestamp whose "+00:00" would decode as a space.
            url += f"&before={urllib.parse.quote(before)}"
        data = request_api_data(url)
        threads = (data.get("threads") or []) if isinstance(data, dict) else []
        for thread in threads:
            thread_id = thread.get("id")
            if thread_id and thread_id not in seen:
                seen.add(thread_id)
                threads_found.append(_thread_summary(thread))

        if not threads or not data.get("has_more"):
            return threads_found
        cursor = (threads[-1].get("thread_metadata") or {}).get("archive_timestamp")
        if not cursor or cursor == before:
            # A page that does not advance would walk against Discord forever.
            logger.error(f"Archive cursor stuck in channel {channel_id}; stopping")
            return threads_found
        before = cursor


def collect_threads(guild_id, channels, parent_id=None):
    """Every reachable thread under `channels`: active plus publicly archived.

    Threads are ordinary channels once their ids are known, so this is all it takes to
    bring forum posts and text-channel threads into the archive.

    Returns (threads, failures) as ThreadSummary records. Access denials are skipped
    quietly - a channel we cannot read has unreadable threads too - but API failures are
    reported, because a thread listing that quietly vanished would make the archive
    incomplete without saying so. `guild_id` may be None; the guild-wide active listing
    is skipped then.

    On a duplicate the first record wins, and the guild-wide active listing runs first,
    so a thread appearing in both keeps the active one - which is the fresher of the two.
    """
    threads_found = []
    seen = set()
    failures = []

    def add(threads):
        for thread in threads:
            if thread.id not in seen:
                seen.add(thread.id)
                threads_found.append(thread)

    if guild_id:
        try:
            add(get_active_threads(guild_id, parent_id))
        except DiscordAccessError:
            pass
        except DiscordApiError as exc:
            failures.append(f"active threads: {exc}")

    for channel in channels:
        channel_id = channel.get("id")
        if not channel_id or channel.get("type") not in THREAD_PARENT_TYPES:
            continue
        try:
            add(get_archived_threads(channel_id))
        except DiscordAccessError:
            continue
        except DiscordApiError as exc:
            failures.append(f"archived threads of channel {channel_id}: {exc}")

    return threads_found, failures


def get_message_count(channel_id, channel_type, guild_id=None, min_id=None):
    """Roughly how many messages the search index holds for this channel above `min_id`.

    `min_id` is a snowflake, so callers that already have a cursor - a top-up resuming
    from the last logged message - can ask directly without inventing a timestamp.

    The result is an estimate: search is indexed rather than live, so a message posted
    seconds ago may not be counted yet. It sizes a progress bar and nothing else.

    Returns None when the count could not be obtained - search needs permissions plain
    message listing does not - as distinct from 0, which means the channel really has
    nothing new. Both are falsy, so callers that only want "a number or nothing" can keep
    treating them alike.
    """
    if channel_type == "DM":
        # max_id is an upper snowflake bound on the search. This constant decodes to
        # 2030-02-09, i.e. "everything" - it is a far-future sentinel, not a real limit.
        # It excludes nothing today and only skews the progress bar if it ever expires.
        url = f"{DISCORD_API_ENDPOINT}/channels/{channel_id}/messages/search?max_id=1999999992378852352&include_nsfw=true"
    else:
        url = f"{DISCORD_API_ENDPOINT}/guilds/{guild_id}/messages/search?channel_id={channel_id}&include_nsfw=true"

    if min_id:
        url += f"&min_id={min_id}"

    data = get_api_data(url)
    return data.get("total_results", 0) if data else None


def get_first_message_id(channel_id, after_id=None):
    """Cursor positioned just before the first message we want from this channel.

    With after_id this is the first message past that cursor; without it, the channel id
    minus one is a snowflake predating every message in the channel. Returns None only
    when the channel is inaccessible or genuinely empty.
    """
    url = f"{DISCORD_API_ENDPOINT}/channels/{channel_id}/messages?limit=100"
    # Explicitly against None: zero is a legitimate cursor meaning "older than any
    # message", which is what a pre-2015 --after clamps to.
    if after_id is not None:
        url += f"&after={after_id}"
    else:
        url += f"&after={int(channel_id) - 1}"

    try:
        messages = request_api_data(url)
    except DiscordAccessError:
        return None

    # Discord returns the messages closest to the cursor, newest first, so the last
    # entry is the oldest one we want; step back by one to make the cursor exclusive.
    return int(messages[-1].get("id", 0)) - 1 if messages else None


def get_guild_id_from_channel_id(channel_id):
    data = get_api_data(f"{DISCORD_API_ENDPOINT}/channels/{channel_id}")
    return data.get("guild_id") if data else None


def get_guild_name(guild_id):
    data = get_api_data(f"{DISCORD_API_ENDPOINT}/guilds/{guild_id}")
    return data.get("name", "Unknown Guild") if data else "Unknown Guild"


def get_channel(channel_id):
    """The raw channel object, or None if it could not be fetched."""
    return get_api_data(f"{DISCORD_API_ENDPOINT}/channels/{channel_id}")


class ChannelDescription(NamedTuple):
    """What one `GET /channels/{id}` answers, reduced to the fields callers use."""

    name: str
    is_dm: int
    guild_id: str | None
    # Highest message snowflake Discord reports for the channel, or None when absent.
    # Moves forward on every message create, but may point at a since-deleted message -
    # it can overstate activity, so it is a hint for planning, never a gate on fetching.
    last_message_id: int | None


def _parse_snowflake(value):
    """`value` as an int snowflake, or None when it is absent or not one."""
    try:
        return int(value)
    except TypeError, ValueError:
        return None


def describe_channel_object(data):
    """A ChannelDescription from a channel object already in hand.

    DM-ness is decided by the type field, with the presence of a recipients list as a
    fallback - never by the absence of a "name" key, which is how unnamed group DMs
    (name: null, the default) used to crash the run with a None channel name.
    """
    if not data:
        return ChannelDescription("Unknown Channel", 0, None, None)
    last_message_id = _parse_snowflake(data.get("last_message_id"))
    if data.get("type") in DM_CHANNEL_TYPES or "recipients" in data:
        # Group DMs may carry a custom name; without one, label them by their members.
        recipients = data.get("recipients") or []
        names = ", ".join(r.get("username", "Unknown User") for r in recipients)
        return ChannelDescription(data.get("name") or names or "Unknown User", 1, None, last_message_id)
    return ChannelDescription(data.get("name") or "Unknown Channel", 0, data.get("guild_id"), last_message_id)


def describe_channel(channel_id):
    """A ChannelDescription from a single request.

    The channel object carries everything the description needs. Fetching it once
    matters when a caller needs the guild too - asking for the name and then the guild
    id separately doubles the requests for information that arrived together the first
    time.
    """
    return describe_channel_object(get_channel(channel_id))


def try_describe_channel(channel_id):
    """describe_channel, but saying *why* it failed. Returns (description, status).

    `description` is a ChannelDescription on success and None otherwise; `status` is
    "ok", "no-access" or "error".

    describe_channel goes through get_api_data, which flattens every failure into None.
    That is right when a default name is an acceptable answer, and useless to a caller
    that must tell "we have lost access to this channel" from "Discord rate-limited us".
    The top-up's access backoff turns on exactly that distinction: treating a 429 as lost
    access would silently stop reading channels we can still read.
    """
    try:
        data = request_api_data(f"{DISCORD_API_ENDPOINT}/channels/{channel_id}")
    except DiscordAccessError:
        return None, "no-access"
    except DiscordApiError as exc:
        logger.warning(f"Could not describe channel {channel_id}: {exc}")
        return None, "error"
    return describe_channel_object(data), "ok"


def get_channel_name(channel_id):
    description = describe_channel(channel_id)
    return (description.name, description.is_dm)


def truncate_to_bytes(text, limit):
    """Trim `text` to at most `limit` UTF-8 bytes without splitting a character."""
    encoded = text.encode("utf-8")
    if len(encoded) <= limit:
        return text
    return encoded[: max(limit, 0)].decode("utf-8", errors="ignore")


def log_filename(prefix, channel_or_guild_id, logname, extension, directory=DEFAULT_LOG_DIR):
    """Build an output path that is guaranteed to fit the filesystem's name limit.

    Guild names are user-controlled and can be long enough to blow past 255 bytes, which
    makes open() fail and throws away the entire run. The name is the only part that can
    safely be shortened, so it absorbs the truncation. The budget covers the name alone -
    the limit is per path component, not per path.
    """
    utcnow_timestamp = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%d_%H_%M_%S")
    head = f"{prefix}_{channel_or_guild_id}_"
    tail = f"_{utcnow_timestamp}.{extension}"
    budget = MAX_FILENAME_BYTES - len(head.encode("utf-8")) - len(tail.encode("utf-8"))
    name = f"{head}{truncate_to_bytes(sanitise_string(logname), budget)}{tail}"
    return os.path.join(directory, name) if directory else name


def worker_filename(channel_or_guild_id, logname, extension, directory=DEFAULT_LOG_DIR):
    return log_filename("discord_log", channel_or_guild_id, logname, extension, directory)


def ensure_parent_dir(path):
    """Create the directory `path` lives in, if it has one.

    Called just before the first write rather than up front, so a run that produces no
    output leaves neither a file nor an empty directory behind.
    """
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)


def human_size(size):
    """A byte count as a human-readable figure: 575 B, 3.5 KiB, 230.1 MiB.

    Binary units, because that is what disks and file managers report; one decimal,
    because "230.1 MiB" answers the only question the sign-off exists to answer -
    roughly how big was the thing I just produced.
    """
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if size < 1024 or unit == "TiB":
            return f"{size:,.1f} {unit}" if unit != "B" else f"{size} B"
        size /= 1024


def report_outputs(paths):
    """Log where the run's output actually landed, as absolute paths.

    The old sign-off was "Work complete!", which left you to work out which of several
    dated files in which directory had just been written.
    """
    if not paths:
        logger.warning("Run produced no output")
        return

    for path in paths:
        absolute = os.path.abspath(path)
        if os.path.isdir(absolute):
            # scandir, not listdir: at archive scale this directory holds millions of
            # entries, and materialising a list of their names just to count them is
            # real memory for no information.
            count = sum(1 for _ in os.scandir(absolute))
            logger.info(f"Attachments ({count} file(s)): {absolute}")
        else:
            logger.info(f"Log written ({human_size(os.path.getsize(absolute))}): {absolute}")


def write_worker(filename):
    """Append queued lines to `filename` until WRITE_SENTINEL arrives.

    The file is opened once, on the first line actually written, so a run that produces
    no output leaves no empty file behind. The worker keeps draining the queue even after
    a write failure, so a join() on the queue can never hang.
    """
    outfile = None
    failed = False

    try:
        while True:
            msg_to_write = write_queue.get()
            try:
                if msg_to_write is WRITE_SENTINEL:
                    return
                if failed:
                    continue
                if outfile is None:
                    ensure_parent_dir(filename)
                    # Deliberately outlives this block; closed in the finally below.
                    outfile = open(filename, "a+", encoding="utf-8")  # noqa: SIM115
                outfile.write(f"{msg_to_write}\n")
            except OSError as exc:
                logger.error(f"Write worker failed on {filename}, discarding output: {exc}")
                failed = True
                writer_failed.set()
            except Exception as exc:
                logger.error(f"Error in write worker: {exc}")
            finally:
                write_queue.task_done()
    finally:
        if outfile is not None:
            outfile.close()


def stop_writer(writer_thread):
    """Signal the worker to flush and exit, then wait for it."""
    write_queue.put(WRITE_SENTINEL)
    writer_thread.join(timeout=30)
    if writer_thread.is_alive():
        logger.error("Write worker did not shut down in 30s; output may be incomplete")


def merge_sort_key(line):
    """The timestamp a formatted text line sorts by, tolerating a malformed one.

    A crash here would throw away the merged file at the very end of a multi-hour run;
    an odd line sorting to the front loses nothing.
    """
    try:
        return datetime.datetime.strptime(line.split("]")[0], "[%Y-%m-%d %H:%M:%S UTC")
    except ValueError:
        return datetime.datetime.min


def snowflake_from_time(when):
    """Convert a datetime to a Discord snowflake ID.

    Clamped at zero: a date before the Discord epoch (2015-01-01) would otherwise
    produce a negative snowflake, which the API rejects with a 400. Zero means "older
    than any message", which is what asking for pre-2015 messages actually means.
    """
    milliseconds = int(when.timestamp() * 1000) - DISCORD_EPOCH
    return str(max(milliseconds, 0) << 22)


# Discord ids have been 18-19 digits since 2015. The longest all-digit form anyone would
# plausibly type as a date is YYYYMMDD (8) or a millisecond unix timestamp (13), so
# nothing shorter than this can be an id and nothing this long can be a date. Deciding
# on length rather than magnitude is what keeps `--after 20230101` reading as a date.
MIN_SNOWFLAKE_DIGITS = 17

# arrow.dehumanize wants the article form for a quantity of one: "a day ago" parses and
# "1 day ago" raises ValueError. Every unit takes "a" except "hour".
RELATIVE_UNITS = ("second", "minute", "hour", "day", "week", "month", "year")
_SINGULAR_RELATIVE = re.compile(rf"^\s*1\s+({'|'.join(RELATIVE_UNITS)})s?\b", re.IGNORECASE)

# Units coarse enough that a day boundary is the friendlier reading. "2 months ago" means
# a rough starting point, and flooring it keeps a re-run's cursor stable; "3 hours ago"
# means three hours, and flooring that to midnight would reach back much further.
COARSE_UNITS = ("day", "week", "month", "year")


def normalise_relative(text):
    """Rewrite "1 day ago" into the "a day ago" form arrow.dehumanize accepts."""

    def article(match):
        unit = match.group(1).lower()
        return f"{'an' if unit == 'hour' else 'a'} {unit}"

    return _SINGULAR_RELATIVE.sub(article, text.strip())


def parse_after(text):
    """`--after` as an exclusive snowflake cursor: everything newer than this is wanted.

    Accepts a Discord message id, an absolute date, or a relative time. Raises ValueError
    naming the accepted forms if none of them fit.

    A message id is passed through untouched rather than routed through a datetime.
    snowflake_from_time zeroes the low 22 bits, so that round trip lands fractionally
    *before* the message named and would fetch it a second time - which, with
    --download-attachments, means downloading its attachments again too.
    """
    text = text.strip()

    if text.isdigit() and len(text) >= MIN_SNOWFLAKE_DIGITS:
        return int(text)

    with contextlib.suppress(arrow.parser.ParserError, ValueError):
        return int(snowflake_from_time(arrow.get(text)))

    normalised = normalise_relative(text)
    try:
        moment = arrow.utcnow().dehumanize(normalised)
    except ValueError as exc:
        raise ValueError(
            f"Could not read {text!r} as a time or a message id. Give a Discord message "
            f"id (1380972639073472543), a date (2023-01-01), or a relative time "
            f'("2 months ago", "1 day ago", "3 hours ago").'
        ) from exc

    if any(unit in normalised.lower() for unit in COARSE_UNITS):
        moment = moment.floor("day")
    return int(snowflake_from_time(moment))


def iter_message_pages(channel_id, after_id, until_id=None):
    """Walk a channel forwards from `after_id`, yielding pages oldest-first.

    Stops when the channel runs out, or once `until_id` is passed if one is given.
    Errors propagate as DiscordApiError / DiscordAccessError: what a failure means
    depends on the caller, so this deliberately does not decide.
    """
    cursor = int(after_id)

    while True:
        url = f"{DISCORD_API_ENDPOINT}/channels/{channel_id}/messages?after={cursor}&limit={MSG_LIMIT}"
        page = request_api_data(url)
        if not page:
            return

        page.reverse()  # Discord returns newest-first; callers want chronological

        # Ids drive the cursor and the bound. Real Discord always sends them, but one
        # malformed entry hours into a run must not end it - the same tolerance
        # parse_jsonmsg_to_text already has - so messages without ids cannot steer the
        # walk, and without any at all there is no way to advance.
        ids = [int(m["id"]) for m in page if m.get("id")]
        if not ids:
            logger.error(f"Page without message ids in channel {channel_id}; stopping")
            return

        reached_bound = False
        if until_id is not None:
            reached_bound = any(i > until_id for i in ids)
            # Id-less messages are dropped here: a bounded caller compares by id and
            # could do nothing with them anyway.
            page = [m for m in page if m.get("id") and int(m["id"]) <= until_id]

        if page:
            advanced = max(ids)
            if advanced <= cursor:
                # Cannot happen against a healthy API, but a stuck cursor would spin
                # this loop against Discord forever, so refuse to continue.
                logger.error(f"Cursor stuck at {cursor} in channel {channel_id}; stopping")
                return
            cursor = advanced
            yield page

        if reached_bound:
            return


def fetch_messages(
    channel_id,
    json_format,
    global_append=False,
    after_id=None,
    pipeline=None,
    emote_pipeline=None,
):
    """Retrieve one channel. Returns True if the channel was read to the end.

    A False return means the output for this channel is truncated - the caller is
    expected to surface that rather than treat the run as successful.

    `after_id` is an exclusive snowflake cursor from parse_after, or None for the whole
    channel.

    `pipeline` is a DownloadPool when attachments are wanted: each message's attachments
    are handed to it as the message arrives, so their signed URLs are spent while fresh
    instead of queueing until the end of a walk they might not outlive.

    `emote_pipeline` is an EmotePool when emotes and stickers are wanted. It rides along
    with the walk for tidiness rather than urgency - those URLs are unsigned and never
    expire, so unlike the attachments there is nothing to outrun.
    """
    try:
        first_message_id = get_first_message_id(channel_id, after_id)
    except DiscordApiError as exc:
        logger.error(f"Could not start channel {channel_id}: {exc}")
        return False

    if not first_message_id:
        logger.warning(f"Couldn't get first message of channel {channel_id}. (Our current roles likely don't allow access to it)")
        return True

    # One request for name, DM-ness and guild id together, rather than three.
    channel_name, is_dm, guild_id, _ = describe_channel(channel_id)
    # Without a guild there is no guild-search endpoint to ask, so do not invent a
    # /guilds/None/... URL - the top-up planner has the same guard.
    if is_dm or guild_id:
        total_message_count = get_message_count(
            channel_id,
            "DM" if is_dm else "channel",
            None if is_dm else guild_id,
            after_id,
        )
    else:
        total_message_count = None

    # The search endpoint needs permissions that plain message listing does not, so an
    # unavailable count is normal. It drives the progress bar and nothing else - it must
    # never decide whether a channel gets read.
    if not total_message_count:
        logger.info(f"Message count unavailable for #{channel_name} (search may be restricted); progress will be unbounded")

    total_processed = 0

    # after_time already seeded first_message_id; from here we only follow the cursor.
    with (
        alive_bar(total=total_message_count or None) as bar,
        pipeline.report_to(bar) if pipeline else contextlib.nullcontext(),
        # A bar has one text slot, so only one pool may write it. The attachment pool
        # wins when both are running: it is the one racing expiring URLs, so its
        # progress is the one worth watching.
        emote_pipeline.report_to(bar, text=pipeline is None) if emote_pipeline else contextlib.nullcontext(),
    ):
        try:
            for page in iter_message_pages(channel_id, first_message_id):
                total_processed += len(page)
                bar(len(page))

                for message in page:
                    # Written first, submitted second: the writer queue never blocks and
                    # the pipeline can, so anything whose attachment we started fetching
                    # is guaranteed to already be in the log.
                    if json_format:
                        write_queue.put(json.dumps(message))
                    else:
                        formatted = parse_jsonmsg_to_text(message, channel_name)
                        if global_append:
                            all_lines.append(formatted.replace("\n", " ").strip())
                        else:
                            write_queue.put(formatted.replace("\n", " ").strip())
                    if pipeline is not None:
                        pipeline.submit(attachments_module.collect_jobs(message))
                    if emote_pipeline is not None:
                        emote_pipeline.submit(emotes_module.collect_jobs(message))

                if pipeline is not None:
                    # Keeps the tally, the failures file and the bar text moving even
                    # through stretches of messages that carry no attachments.
                    pipeline.drain_results()
                if emote_pipeline is not None:
                    emote_pipeline.drain_results()
        except DiscordApiError as exc:
            logger.error(f"Channel {channel_id} truncated after {total_processed} messages: {exc}")
            return False

    if not total_processed:
        logger.info(f"No messages found in #{channel_name} for the requested range.")

    return True


def main():
    global HTTPX_CLIENT

    parser = argparse.ArgumentParser(description="Retrieve Discord messages with optional time filter.")
    parser.add_argument("id", help="Channel or guild ID")
    parser.add_argument("format", choices=["json", "txt"], help="Output format")
    parser.add_argument("id_type", choices=["guild", "channel", "dm"], help="ID type")
    parser.add_argument(
        "--after",
        help=(
            "Retrieve only messages newer than this. Takes a Discord message id "
            "(1380972639073472543), a date (2023-01-01), or a relative time "
            "('2 months ago', '1 day ago', '3 hours ago')."
        ),
    )
    parser.add_argument(
        "--output-dir",
        default=DEFAULT_LOG_DIR,
        help=(
            f"Directory to write the log into, created if needed (default: {DEFAULT_LOG_DIR}). Pass '' to write to the working directory."
        ),
    )
    attachments_module.add_arguments(parser)
    emotes_module.add_arguments(parser)

    args = parser.parse_args()
    attachments_module.validate_arguments(args)
    emotes_module.validate_arguments(args)

    HTTPX_CLIENT = build_client(get_auth_token())

    channel_or_guild_id = args.id
    is_json_format = args.format == "json"
    id_type = args.id_type

    after_id = None
    if args.after:
        try:
            after_id = parse_after(args.after)
        except ValueError as exc:
            logger.error(exc)
            sys.exit(1)
        logger.info(f"Fetching only messages posted after {timestamp_from_snowflake(after_id):%Y-%m-%d %H:%M:%S} UTC")

    file_extension = "jsonl" if is_json_format else "txt"

    # Listings that could not be completed; reported at the end so the run cannot claim
    # to be a full archive when threads may be missing from it.
    thread_failures = []

    if id_type == "guild":
        guild_name = get_guild_name(channel_or_guild_id)
        try:
            guild_channels = get_guild_channels(channel_or_guild_id)
        except DiscordApiError as exc:
            logger.error(
                f"Could not list channels for guild {channel_or_guild_id}: {exc}. "
                "A failed listing is not an empty guild, so this run stops rather than "
                "writing nothing and claiming success."
            )
            sys.exit(1)
        channel_ids = message_channel_ids(guild_channels)
        logger.info("Listing threads (active plus archived, one request per channel)...")
        threads, thread_failures = collect_threads(channel_or_guild_id, guild_channels)
        if threads:
            logger.info(f"Found {len(threads)} thread(s) to archive")
        channel_ids += [t.id for t in threads]
    elif id_type in ["channel", "dm"]:
        channel = get_channel(channel_or_guild_id)
        guild_name, is_dm, channel_guild_id, _ = describe_channel_object(channel)
        channel_type = (channel or {}).get("type")
        if is_dm:
            guild_name += "DM"
        # Forum and media channels hold no messages themselves - only their threads do.
        if channel_type in THREAD_PARENT_TYPES and channel_type not in MESSAGE_CHANNEL_TYPES:
            channel_ids = []
        else:
            channel_ids = [channel_or_guild_id]
        if not is_dm and channel_type in THREAD_PARENT_TYPES:
            threads, thread_failures = collect_threads(channel_guild_id, [channel], parent_id=channel_or_guild_id)
            if threads:
                logger.info(f"Found {len(threads)} thread(s) to archive")
            channel_ids += [t.id for t in threads]
    else:
        logger.error("Invalid channel type (must be guild, channel, or dm)")
        sys.exit(1)

    filename = worker_filename(channel_or_guild_id, guild_name, file_extension, args.output_dir)
    # Every artefact the run produced, reported by absolute path at the end. A guild in
    # text format yields two: the per-channel file and the merged, sorted one.
    written_paths = []
    writer_thread = threading.Thread(target=write_worker, args=[filename], daemon=True)
    writer_thread.start()

    # Downloads run in the background while messages are fetched: the signed CDN URLs in
    # each page expire within about a day, so they are spent as they arrive. The
    # CPU-heavy AVIF encoding is a separate, local-only phase after the walk.
    pipeline = None
    if args.download_attachments:
        pipeline = attachments_module.DownloadPool(args.attachment_dir, attachments_module.settings_from_args(args))

    # Emotes and stickers ride along with the walk for tidiness rather than urgency: their
    # CDN links carry no signature and never expire, so an interrupt here loses nothing
    # and `discord-emote-download` can always redo the work from the log afterwards.
    emote_pipeline = None
    if args.download_emotes:
        emote_pipeline = emotes_module.EmotePool(
            args.emote_dir,
            args.sticker_dir,
            emotes_module.settings_from_args(args),
            workers=args.emote_workers,
        )

    # Text lines from a multi-channel run are buffered in memory and merged into one
    # chronologically sorted file. JSON is not: a guild's worth of it will not fit in
    # memory, so it streams straight to the writer thread, grouped by channel and
    # chronological within each. Sort the jsonl afterwards if you need it interleaved.
    merge_to_single_file = len(channel_ids) > 1 and not is_json_format
    if len(channel_ids) > 1 and is_json_format:
        logger.info(f"Writing all channels to {filename} (per-channel order, not merged)")

    truncated_channels = []
    interrupted = False
    try:
        for channel_id in channel_ids:
            if not fetch_messages(
                channel_id,
                is_json_format,
                merge_to_single_file,
                after_id,
                pipeline=pipeline,
                emote_pipeline=emote_pipeline,
            ):
                truncated_channels.append(channel_id)
    except KeyboardInterrupt:
        interrupted = True
        logger.info("Exiting because of CTRL-C - flushing buffered messages first")
    finally:
        stop_writer(writer_thread)

    # The writer opens lazily, so the file exists only if something was actually written.
    if os.path.exists(filename):
        written_paths.append(filename)

    if merge_to_single_file and not interrupted:
        logger.info("Sorting messages...")
        all_lines.sort(key=merge_sort_key)
        logger.info("Sorting complete")

        merged_filename = log_filename(
            "discordLog",
            channel_or_guild_id,
            guild_name.replace(" ", "_"),
            file_extension,
            args.output_dir,
        )

        try:
            ensure_parent_dir(merged_filename)
            with open(merged_filename, "a+", encoding="utf-8") as outfile:
                for line in all_lines:
                    outfile.write(f"{line}\n")
            written_paths.append(merged_filename)
        except Exception as e:
            logger.error(f"Error writing to file: {e}")
            logger.info("Dumping to alternative file")
            # Deliberately in the working directory: the configured one is what just
            # failed, so falling back into it would fail the same way.
            fallback = f"discordLog_{channel_or_guild_id}.{file_extension}"
            with open(fallback, "a+", encoding="utf-8") as outfile:
                for line in all_lines:
                    outfile.write(f"{line}\n")
            written_paths.append(fallback)

    # The downloads have been running alongside the walk, so what is left is only the
    # tail still in flight. On a Ctrl-C the queued work is cancelled and everything
    # unresolved is saved for discord-attachment-rescue: those URLs are live now and
    # dead within a day. Compression is local-only and deadline-free, so an interrupt
    # there loses nothing - the spool is picked up by discord-attachment-compress.
    download_counts = Counter()
    compress_counts = Counter()
    if pipeline is not None:
        try:
            if interrupted:
                pipeline.abandon()
            else:
                pipeline.finish()
        except KeyboardInterrupt:
            interrupted = True
            logger.warning("Interrupted while downloads were draining")
            pipeline.abandon()
        finally:
            pipeline.close()

        download_counts = pipeline.counts
        if pipeline.submitted or pipeline.seen:
            logger.info(f"Attachment downloads: {attachments_module.summarise(download_counts)}")
        else:
            logger.info("No attachments found in the retrieved messages")

        if not interrupted and not args.defer_compression:
            try:
                compress_counts = attachments_module.run_compress_phase(args.attachment_dir, attachments_module.settings_from_args(args))
            except KeyboardInterrupt:
                interrupted = True
                logger.warning("Compression interrupted - nothing is lost; resume any time with `discord-attachment-compress`")
            else:
                if compress_counts:
                    logger.info(f"Attachment compression: {attachments_module.summarise(compress_counts)}")

        remaining_spool = attachments_module.spooled_files(args.attachment_dir)
        if remaining_spool:
            logger.info(
                f"{len(remaining_spool)} downloaded attachment(s) await compression; run "
                f"`discord-attachment-compress` whenever convenient - the bytes are local, "
                f"so there is no deadline"
            )
        if os.path.isdir(args.attachment_dir):
            written_paths.append(args.attachment_dir)

    emote_counts = Counter()
    if emote_pipeline is not None:
        try:
            # No abandon() to mirror: an interrupt here strands no URL, so the tail is
            # simply dropped and close() tallies whatever already landed. Anything missed
            # is still in the log, and `discord-emote-download` will pick it up.
            if not interrupted:
                emote_pipeline.finish()
        except KeyboardInterrupt:
            interrupted = True
            logger.warning("Interrupted while emote downloads were draining - nothing is lost")
        finally:
            emote_pipeline.close()

        emote_counts = emote_pipeline.counts
        if emote_pipeline.submitted or emote_pipeline.seen:
            logger.info(f"Emotes and stickers: {emotes_module.summarise(emote_counts)}")
        else:
            logger.info("No emotes or stickers found in the retrieved messages")
        for directory in (args.emote_dir, args.sticker_dir):
            if os.path.isdir(directory):
                written_paths.append(directory)

    if writer_failed.is_set():
        logger.error(f"Output was NOT written: the writer could not use {filename}")
        sys.exit(1)

    # Reported before the failure exits below: a truncated or interrupted run still
    # produced a file, and where it landed is exactly what you need to know then.
    report_outputs(written_paths)

    if interrupted:
        logger.warning("Interrupted - output is incomplete")
        sys.exit(130)

    if download_counts[attachments_module.STATUS_FAILED]:
        logger.error(
            f"{download_counts[attachments_module.STATUS_FAILED]} attachment download(s) failed. "
            "Re-run soon to retry them - CDN links expire about a day after they are issued."
        )
        sys.exit(1)

    if compress_counts[attachments_module.STATUS_FAILED]:
        logger.error(
            f"{compress_counts[attachments_module.STATUS_FAILED]} attachment(s) would not "
            "compress and stay spooled; retry with `discord-attachment-compress` - no "
            "deadline, the bytes are local."
        )
        sys.exit(1)

    # Only STATUS_FAILED reaches here. A deleted emote (unavailable) or an unrecognised
    # sticker format would answer the same on every future run, so failing the run for
    # them would be an exit code nobody could ever clear.
    if emote_counts[emotes_module.STATUS_FAILED]:
        logger.error(
            f"{emote_counts[emotes_module.STATUS_FAILED]} emote/sticker download(s) failed. "
            "Re-run whenever suits, or point `discord-emote-download` at the log - these "
            "URLs never expire, so nothing was lost."
        )
        sys.exit(1)

    if truncated_channels:
        logger.error(
            f"Output is INCOMPLETE: {len(truncated_channels)} of {len(channel_ids)} channel(s) "
            f"could not be read to the end: {', '.join(map(str, truncated_channels))}"
        )
        sys.exit(1)

    if thread_failures:
        logger.error(
            f"Output is INCOMPLETE: {len(thread_failures)} thread listing(s) failed, so "
            f"threads may be missing - {'; '.join(thread_failures)}"
        )
        sys.exit(1)


if __name__ == "__main__":
    main()
