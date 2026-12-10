import argparse
import atexit
import calendar
import contextlib
import datetime
import itertools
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

import httpx
from alive_progress import alive_bar
from curl_cffi import CurlError
from curl_cffi import requests as curl_requests
from loguru import logger

from discord_message_retriever import attachments as attachments_module
from discord_message_retriever import client as client_module
from discord_message_retriever import emotes as emotes_module
from discord_message_retriever import exclude as exclude_module
from discord_message_retriever import history as history_module
from discord_message_retriever import logfile as logfile_module
from discord_message_retriever import throttle as throttle_module
from discord_message_retriever.cli import entry_point

# Constants
DISCORD_API_ENDPOINT = "https://discord.com/api/v9"
DISCORD_EPOCH = 1420070400000
# The API's maximum, and deliberately not what a real client asks for - the web client pages
# at 50, and at 10 on first load. This is a considered trade rather than an oversight: the
# page size is one weak signal on a request whose TLS, HTTP/2 and header story now all check
# out, whereas halving it would double the number of requests for the same messages, and
# sustained request rate is the thing that actually draws rate limits. Nothing else in the
# read path paces itself, so the volume is worth more than the fidelity here.
MSG_LIMIT = 100
# Same trade, same reasoning: the client pages archived threads more finely, but these walks
# are per-channel and a smaller page size multiplies them across a whole guild.
ARCHIVE_PAGE_LIMIT = 100
ILLEGAL_CHARS = ["<", ">", ":", '"', "/", "\\", "|", "?", "*", "〡", "·"]

# curl_cffi takes (connect, total) rather than httpx's four phases. Both are bounded, which
# is the part that matters: an unbounded read can hang a run indefinitely now that failures
# retry instead of bailing out on the first error.
CONNECT_TIMEOUT = 3.3
TOTAL_TIMEOUT = 30.0

# The API path and the test suite raise from different libraries. Production uses curl_cffi;
# the tests keep injecting httpx clients backed by MockTransport, because curl_cffi has no
# equivalent and the response surface the code touches is identical across the two.
TRANSPORT_ERRORS = (CurlError, httpx.RequestError)

# Retry policy. Discord rate limits message listing aggressively, and a 429 or a
# blip must never be mistaken for "this channel has no more messages".
MAX_ATTEMPTS = 5
# Refusals about one channel. 401 is deliberately absent: it means the token itself was
# rejected, which is DiscordAuthError and ends the run.
ACCESS_DENIED_STATUS = {403, 404}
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

# Named for what it used to be. Production now puts a curl_cffi Session here, but the tests
# still inject httpx clients backed by MockTransport, and every request site in this package
# reaches for this one global - renaming it would touch four modules and ~20 test call sites
# to buy nothing.
HTTPX_CLIENT = None


class ApiIdentity(NamedTuple):
    """What every authenticated request needs to describe itself, resolved once per run."""

    token: str
    identity: client_module.Identity
    super_properties: str


# Set by build_client, beside HTTPX_CLIENT and for the same reason. Left as None when a test
# injects a client directly, which is what makes request_headers a no-op on that path.
API_IDENTITY: ApiIdentity | None = None

# Channel id -> guild id, filled in as the run learns them, so a bare /channels/{id} request
# can still name its guild in the Referer. Populated only where a guild id was already being
# read off a response, so it costs no extra requests.
CHANNEL_GUILDS: dict[str, str] = {}

# Proactive per-route pacing that learns each endpoint's tolerable rate, so the search
# endpoint stops 429ing on nearly every call. A route that never 429s stays at zero spacing,
# so this costs the message walk nothing. One instance per process; reset between tests.
THROTTLE = throttle_module.AdaptiveThrottle()


class DiscordApiError(RuntimeError):
    """A Discord API request could not be completed."""


class DiscordAccessError(DiscordApiError):
    """Discord refused the request outright (missing permissions, or gone)."""


class DiscordAuthError(Exception):
    """Discord rejected the token itself (HTTP 401).

    Not a DiscordApiError, so none of the per-channel handlers can swallow it: a dead
    token read as "no access to this channel" let a top-up exit 0 having fetched nothing
    and put every channel on a month-long access backoff.
    """


def get_auth_token():
    """DISCORD_TOKEN from the environment, or else from the project's .env (see envfile)."""
    from discord_message_retriever import envfile

    token = envfile.get("DISCORD_TOKEN")
    if not token:
        logger.error(
            f"No Discord token found. Put DISCORD_TOKEN=... in {envfile.ENV_FILE}, or set the "
            "DISCORD_TOKEN environment variable for a one-off run"
        )
        sys.exit(1)
    return token


def build_client(token, data_dir=client_module.DEFAULT_DATA_DIR):
    """A session that looks like the client it claims to be, and remembers being it.

    curl_cffi handles the parts a header dict cannot reach - a BoringSSL ClientHello, so the
    JA3/JA4 fingerprint matches the User-Agent, and a real Chrome HTTP/2 SETTINGS frame over
    a connection that actually negotiates h2. See client.py for what was wrong before and
    why each piece of it mattered.

    Cookies are loaded from the previous run and the installation id is persisted, so a
    scheduled top-up presents as one long-lived installation rather than as a new device
    every time. The build number is resolved through this same session before the token is
    ever used: those are unauthenticated page loads, which is exactly what a browser does
    first, and curl_cffi's navigation-shaped default headers are correct for them.
    """
    global API_IDENTITY

    identity = client_module.Identity.load(data_dir)
    session = curl_requests.Session(
        impersonate=client_module.IMPERSONATE,
        timeout=(CONNECT_TIMEOUT, TOTAL_TIMEOUT),
        cookies=client_module.load_cookies(data_dir),
    )
    build_number = identity.resolve_build_number(session)
    API_IDENTITY = ApiIdentity(token, identity, client_module.build_super_properties(build_number))
    # Registered here rather than called from each main(): five entry points reach this
    # function and between them they exit from a dozen places, so hanging the teardown off
    # the one construction site is the only version that cannot be missed. Everything it
    # writes is an optimisation, so the paths atexit does not cover cost nothing.
    atexit.register(save_session_state, data_dir)
    return session


def request_headers(method, url):
    """Per-request headers, or None when no identity was resolved.

    None is the test path: a suite that injects its own client never calls build_client, and
    both httpx and curl_cffi treat headers=None as "nothing to add".
    """
    if API_IDENTITY is None:
        return None
    return client_module.build_headers(
        method,
        url,
        API_IDENTITY.token,
        API_IDENTITY.super_properties,
        API_IDENTITY.identity.installation_id,
        CHANNEL_GUILDS,
    )


def save_session_state(data_dir=client_module.DEFAULT_DATA_DIR):
    """Persist what should outlive the run. Safe to call when nothing was set up."""
    if API_IDENTITY is None:
        return
    API_IDENTITY.identity.save()
    if HTTPX_CLIENT is not None:
        client_module.save_cookies(HTTPX_CLIENT, data_dir)


def retry_delay(response, attempt):
    """Seconds to wait before retrying, preferring Discord's own advice.

    The server's number is honoured even when it exceeds our own backoff cap: sleeping
    shorter than asked just spends another attempt on a guaranteed 429.
    """
    asked = throttle_module.retry_after_seconds(response.headers)
    return min(asked, MAX_SERVER_DELAY) if asked else backoff_delay(attempt)


def backoff_delay(attempt):
    return min(BACKOFF_BASE**attempt, MAX_BACKOFF)


def sanitise_string(text):
    """`text` without the characters a filename cannot hold."""
    return text.translate({ord(c): None for c in ILLEGAL_CHARS})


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
    request, DiscordAuthError if it rejects the token, or DiscordApiError if the request
    could not be completed. Never returns None, so callers cannot mistake a failed
    request for an empty result.
    """
    last_error = None

    for attempt in range(1, MAX_ATTEMPTS + 1):
        # Proactive spacing: this route may have learned, from earlier 429s, to hold off a
        # moment before the next request - which is what keeps the next one from 429ing.
        THROTTLE.wait(url)
        try:
            response = HTTPX_CLIENT.get(url, headers=request_headers("GET", url))
        except TRANSPORT_ERRORS as exc:
            last_error = f"transport error ({exc})"
            delay = backoff_delay(attempt)
        else:
            # Feed the outcome back before anything else, so a 429 widens this route's
            # spacing and a success lets it ease off - see throttle.AdaptiveThrottle.
            THROTTLE.observe(url, response.status_code, response.headers)
            if response.status_code == 401:
                raise DiscordAuthError(f"Discord rejected the token (HTTP 401 for {url})")
            if response.status_code in ACCESS_DENIED_STATUS:
                raise DiscordAccessError(f"HTTP {response.status_code} for {url}")
            if not is_retryable_status(response.status_code):
                # Not httpx's is_error: curl_cffi spells the same question `ok`, and the
                # comparison works on both, which matters while the tests still inject httpx.
                if response.status_code >= 400:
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
    # The parent channel's id, as a string, or None when the listing omitted it. Carried
    # so a thread can be excluded along with its parent - skip a forum channel and its
    # posts, which *are* threads, go with it - without a second lookup.
    parent_id: str | None = None
    # Carried so a thread never has to be asked for by id just to learn what it is called.
    name: str | None = None
    # The thread object as listed, for the history file (its name, tags, archived state).
    raw: dict | None = None


def _thread_summary(thread):
    declared = thread.get("type")
    parent = thread.get("parent_id")
    return ThreadSummary(
        thread["id"],
        _parse_snowflake(thread.get("last_message_id")),
        declared is None or declared in THREAD_TYPES,
        str(parent) if parent is not None else None,
        thread.get("name"),
        thread,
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
        url = f"{DISCORD_API_ENDPOINT}/channels/{channel_id}/threads/archived/public?limit={ARCHIVE_PAGE_LIMIT}"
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


def remember_guild(channel_id, guild_id):
    """Note which guild a channel belongs to, for the Referer on later requests about it."""
    if channel_id and guild_id:
        CHANNEL_GUILDS[str(channel_id)] = str(guild_id)


def get_guild_id_from_channel_id(channel_id):
    data = get_api_data(f"{DISCORD_API_ENDPOINT}/channels/{channel_id}")
    guild_id = data.get("guild_id") if data else None
    remember_guild(channel_id, guild_id)
    return guild_id


def get_guild(guild_id):
    """The guild object - name, icon, banner, roles, emojis, stickers, member counts - or None."""
    data = get_api_data(f"{DISCORD_API_ENDPOINT}/guilds/{guild_id}?with_counts=true")
    return data if isinstance(data, dict) else None


def get_guild_name(guild_id):
    data = get_guild(guild_id)
    return data.get("name", "Unknown Guild") if data else "Unknown Guild"


def get_channel(channel_id):
    """The raw channel object, or None if it could not be fetched."""
    return get_api_data(f"{DISCORD_API_ENDPOINT}/channels/{channel_id}")


def get_message(channel_id, message_id):
    """One message by id, or None if it - or the channel - can no longer be read.

    Exists to mint a freshly signed attachment URL when a stored one has expired: the
    message object carries the same attachments with a newly signed `url`, since Discord
    re-signs on every fetch. A deleted message and a channel we have lost access to look
    the same here - both mean the attachment cannot be recovered this way - so both come
    back as None rather than as a distinction callers have no use for.
    """
    try:
        return request_api_data(f"{DISCORD_API_ENDPOINT}/channels/{channel_id}/messages/{message_id}")
    except DiscordAccessError:
        return None
    except (DiscordApiError, DiscordAuthError) as exc:
        # Called from download worker threads, where a rejected token must cost this one
        # refresh rather than escape as an exception nobody is positioned to catch.
        logger.warning(f"Could not refresh message {message_id}: {exc}")
        return None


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
    remember_guild(data.get("id"), data.get("guild_id"))
    last_message_id = _parse_snowflake(data.get("last_message_id"))
    if data.get("type") in DM_CHANNEL_TYPES or "recipients" in data:
        # Group DMs may carry a custom name; without one, label them by their members.
        recipients = data.get("recipients") or []
        names = ", ".join(r.get("username", "Unknown User") for r in recipients)
        return ChannelDescription(data.get("name") or names or "Unknown User", 1, None, last_message_id)
    return ChannelDescription(data.get("name") or "Unknown Channel", 0, data.get("guild_id"), last_message_id)


def describe_listed(guild_id, channels=(), threads=()):
    """{channel id: ChannelDescription} for channel objects and ThreadSummary records in hand.

    The guild and thread listings already carry every field a description needs, so
    nothing they returned has to be asked for again by id - which used to be one request
    per channel and thread, on every run.
    """
    described = {}
    for channel in channels:
        if channel.get("id"):
            described[str(channel["id"])] = describe_channel_object({**channel, "guild_id": guild_id or channel.get("guild_id")})
    for thread in threads:
        remember_guild(thread.id, guild_id)
        described[thread.id] = ChannelDescription(thread.name or "Unknown Channel", 0, guild_id, thread.last_message_id)
    return described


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


def jsonl_extension(no_zstd=False):
    """The extension a new JSONL log is written under: zstd-compressed unless asked otherwise."""
    return "jsonl" if no_zstd else "jsonl.zst"


def add_zstd_argument(parser):
    parser.add_argument(
        "--no-zstd",
        action="store_true",
        help="Write the JSONL log as plain .jsonl instead of zstd-compressed .jsonl.zst (about 20x smaller).",
    )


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
    no output leaves no empty file behind. A `.zst` name (or an existing zstd log being
    appended to) is written as zstd frames; anything else as plain text. The worker keeps
    draining the queue even after a write failure, so a join() on the queue can never hang.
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
                    outfile = logfile_module.LogWriter(filename)
                outfile.write_line(msg_to_write)
            except Exception as exc:
                logger.error(f"Write worker failed on {filename}, discarding output: {exc}")
                failed = True
                writer_failed.set()
            finally:
                write_queue.task_done()
    finally:
        if outfile is not None:
            # A short run's only real write is this one - a zstd frame ends every 1,000
            # lines and plain text sits in a buffer - so a full disk first shows here.
            try:
                outfile.close()
            except Exception as exc:
                logger.error(f"Could not finish writing {filename}: {exc}")
                writer_failed.set()


def stop_writer(writer_thread):
    """Signal the worker to flush and exit, then wait for it."""
    write_queue.put(WRITE_SENTINEL)
    writer_thread.join(timeout=30)
    if writer_thread.is_alive():
        logger.error("Write worker did not shut down in 30s; output may be incomplete")
        writer_failed.set()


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

# The one relative form accepted, matched whole: a count and a unit. Anything looser
# guesses, and a guess here silently fetches the wrong range.
_RELATIVE = re.compile(r"(\d+|an?)\s+(second|minute|hour|day|week|month|year)s?\s+ago", re.IGNORECASE)

# Units coarse enough that a day boundary is the friendlier reading. "2 months ago" means
# a rough starting point, and flooring it keeps a re-run's cursor stable; "3 hours ago"
# means three hours, and flooring that to midnight would reach back much further.
COARSE_UNITS = ("day", "week", "month", "year")


def months_before(when, months):
    """`when` moved back by whole calendar months, clamped to the month's last day."""
    year, month = divmod(when.year * 12 + when.month - 1 - months, 12)
    return when.replace(year=year, month=month + 1, day=min(when.day, calendar.monthrange(year, month + 1)[1]))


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

    # ISO dates and datetimes, plus a bare year or year-month; without an offset, UTC.
    for candidate in (text, f"{text}-01", f"{text}-01-01"):
        with contextlib.suppress(ValueError):
            when = datetime.datetime.fromisoformat(candidate)
            return int(snowflake_from_time(when if when.tzinfo else when.replace(tzinfo=datetime.UTC)))

    match = _RELATIVE.fullmatch(text)
    if not match:
        raise ValueError(
            f"Could not read {text!r} as a time or a message id. Give a Discord message "
            f"id (1380972639073472543), a date (2023-01-01), or a relative time "
            f'("2 months ago", "1 day ago", "3 hours ago").'
        )

    count = 1 if match[1].lower() in ("a", "an") else int(match[1])
    unit = match[2].lower()
    now = datetime.datetime.now(datetime.UTC)
    if unit in ("month", "year"):
        moment = months_before(now, count * (12 if unit == "year" else 1))
    else:
        moment = now - datetime.timedelta(**{f"{unit}s": count})
    if unit in COARSE_UNITS:
        moment = moment.replace(hour=0, minute=0, second=0, microsecond=0)
    return int(snowflake_from_time(moment))


def iter_message_pages(channel_id, after_id, until_id=None):
    """Walk a channel forwards from `after_id`, yielding pages oldest-first.

    Stops when the channel runs out, or once `until_id` is reached if one is given.
    Errors propagate as DiscordApiError / DiscordAccessError: what a failure means
    depends on the caller, so this deliberately does not decide.
    """
    cursor = int(after_id)

    while True:
        url = f"{DISCORD_API_ENDPOINT}/channels/{channel_id}/messages?after={cursor}&limit={MSG_LIMIT}"
        page = request_api_data(url)
        if not page:
            return
        # Discord fills a page whenever it can, so a short one is the end of the channel.
        # Asking again to be told so cost one request per channel and thread, every run.
        last_page = len(page) < MSG_LIMIT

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
            reached_bound = any(i >= until_id for i in ids)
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

        if reached_bound or last_page:
            return


def fetch_messages(
    channel_id,
    json_format,
    global_append=False,
    after_id=None,
    pipeline=None,
    emote_pipeline=None,
    description=None,
    history=None,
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

    `description` is the channel's ChannelDescription when a listing already supplied
    one; without it the channel is asked for, once it is known to hold something.

    `history` is a history.History: every author, mention and replied-to author on these
    messages is a profile snapshot, recorded when it differs from the last one.
    """
    # Explicitly against None: zero is a legitimate cursor meaning "older than any
    # message", which is what a pre-2015 --after clamps to. With no cursor, the channel
    # id minus one is a snowflake predating every message in the channel.
    cursor = after_id if after_id is not None else int(channel_id) - 1
    pages = iter_message_pages(channel_id, cursor)

    # The first page comes before anything else is asked about the channel. Most threads
    # are short or empty, and for those this one request is the whole job: no access and
    # nothing in range are both settled here, and a short page is its own exact count.
    try:
        first_page = next(pages, None)
    except DiscordAccessError as exc:
        logger.warning(f"No access to channel {channel_id}, skipping it ({exc})")
        return True
    except DiscordApiError as exc:
        logger.error(f"Could not start channel {channel_id}: {exc}")
        return False

    channel_name, is_dm, guild_id, _ = description or describe_channel(channel_id)
    if first_page is None:
        logger.info(f"No messages found in #{channel_name} for the requested range.")
        return True

    if len(first_page) < MSG_LIMIT:
        total_message_count = len(first_page)
    elif is_dm or guild_id:
        # Only a channel with more than one page is worth a search to size its bar. The
        # search endpoint is the most tightly rate-limited one there is, and it needs
        # permissions plain message listing does not, so an unavailable count is normal.
        # It drives the progress bar and nothing else - it never decides what is read.
        total_message_count = get_message_count(channel_id, "DM" if is_dm else "channel", None if is_dm else guild_id, after_id)
        if not total_message_count:
            logger.info(f"Message count unavailable for #{channel_name} (search may be restricted); progress will be unbounded")
    else:
        # Without a guild there is no guild-search endpoint to ask, so do not invent a
        # /guilds/None/... URL - the top-up planner has the same guard.
        total_message_count = None

    total_processed = 0

    with (
        alive_bar(total=total_message_count or None) as bar,
        pipeline.report_to(bar) if pipeline else contextlib.nullcontext(),
        # A bar has one text slot, so only one pool may write it. The attachment pool
        # wins when both are running: it is the one racing expiring URLs, so its
        # progress is the one worth watching.
        emote_pipeline.report_to(bar, text=pipeline is None) if emote_pipeline else contextlib.nullcontext(),
    ):
        try:
            for page in itertools.chain([first_page], pages):
                if writer_failed.is_set():
                    return False  # nothing fetched from here on could be kept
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
                    if history is not None:
                        history.observe_message(message)

                if pipeline is not None:
                    # Keeps the tally, the failures file and the bar text moving even
                    # through stretches of messages that carry no attachments.
                    pipeline.drain_results()
                if emote_pipeline is not None:
                    emote_pipeline.drain_results()
        except DiscordApiError as exc:
            logger.error(f"Channel {channel_id} truncated after {total_processed} messages: {exc}")
            return False

    return True


def build_pools(args):
    """(attachment pool, emote pool) for a walk, each None when not wanted.

    Attachment downloads run in the background while messages are fetched: the signed CDN
    URLs in each page expire within about a day, so they are spent as they arrive, and the
    CPU-heavy AVIF encoding is a separate, local-only phase after the walk.

    Emotes and stickers ride along for tidiness rather than urgency: their CDN links carry
    no signature and never expire, so an interrupt loses nothing and `discord-emote-download`
    can redo the work from the log. That pool is on by default because it costs nothing
    until it is handed an emote it does not already have.
    """
    pipeline = None
    if args.download_attachments:
        pipeline = attachments_module.DownloadPool(args.attachment_dir, attachments_module.settings_from_args(args))
    emote_pipeline = None
    if args.download_emotes:
        emote_pipeline = emotes_module.EmotePool(
            args.emote_dir,
            args.sticker_dir,
            emotes_module.settings_from_args(args),
            workers=args.emote_workers,
        )
    return pipeline, emote_pipeline


def stop_walk(writer_thread, pipeline, completed):
    """What has to happen however the walk ended - belongs in the caller's `finally`.

    A walk that did not complete (Ctrl-C, SIGTERM, a rejected token, a bug) abandons the
    attachment pool first: that writes the rescue file, and those URLs are live now and
    dead within a day, so they are saved before anything that can block or be interrupted
    again. Then the writer is flushed.
    """
    try:
        if not completed and pipeline is not None:
            pipeline.abandon()
    finally:
        stop_writer(writer_thread)


def wind_down_pools(args, pipeline, emote_pipeline, interrupted, source, before_compress=None):
    """Settle both pools after the walk and run the compress phase.

    Returns (interrupted, download_counts, compress_counts, emote_counts). `interrupted`
    says the walk was cut short, in which case stop_walk has already abandoned the
    attachment pool; it comes back True if this was interrupted instead. `source` words
    the nothing-found lines ("retrieved" or "new"). `before_compress(settings)` runs just
    ahead of the local sweep, which is where the top-up hangs its spot phase.
    """
    download_counts = Counter()
    compress_counts = Counter()
    if pipeline is not None:
        try:
            if not interrupted:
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
            logger.info(f"No attachments found in the {source} messages")

        # Compression is local-only and deadline-free, so an interrupt there loses nothing.
        if not interrupted and not args.defer_compression:
            settings = attachments_module.settings_from_args(args)
            try:
                if before_compress is not None:
                    before_compress(settings)
                compress_counts = attachments_module.run_compress_phase(args.attachment_dir, settings)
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
            logger.info(f"No emotes or stickers found in the {source} messages")

    return interrupted, download_counts, compress_counts, emote_counts


def exit_on_pool_failures(pipeline, download_counts, compress_counts, emote_counts):
    """Exit 1 if any download or encode failed, saying how to retry it."""
    failed = download_counts[attachments_module.STATUS_FAILED]
    if failed:
        # Not "re-run": a top-up's cursor has already moved past these messages, so a
        # re-run would never see their URLs again. The failures file is what retries them.
        logger.error(
            f"{failed} attachment download(s) failed. Retry them soon with "
            f"`discord-attachment-rescue {pipeline.failures_path()}` - CDN links expire "
            "about a day after they are issued."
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


@entry_point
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
    add_zstd_argument(parser)
    attachments_module.add_arguments(parser)
    emotes_module.add_arguments(parser)
    exclude_module.add_arguments(parser)
    history_module.add_arguments(parser)

    args = parser.parse_args()
    attachments_module.validate_arguments(args)
    emotes_module.validate_arguments(args)

    # Every Discord id is a snowflake - all digits. Catching a typo here turns an ugly
    # int() traceback deep in the message walk into one clear line before any request.
    channel_or_guild_id = args.id.strip()
    if not channel_or_guild_id.isdigit():
        logger.error(f"{args.id!r} is not a valid Discord id; ids are all digits, e.g. 600000000000000010")
        sys.exit(1)

    channel_filter = exclude_module.from_args(args)

    HTTPX_CLIENT = build_client(get_auth_token())

    is_json_format = args.format == "json"

    after_id = None
    if args.after:
        try:
            after_id = parse_after(args.after)
        except ValueError as exc:
            logger.error(exc)
            sys.exit(1)
        logger.info(f"Fetching only messages posted after {timestamp_from_snowflake(after_id):%Y-%m-%d %H:%M:%S} UTC")

    file_extension = jsonl_extension(args.no_zstd) if is_json_format else "txt"

    # Listings that could not be completed; reported at the end so the run cannot claim
    # to be a full archive when threads may be missing from it.
    thread_failures = []

    history = history_module.History(channel_or_guild_id, args.history_dir)
    if args.id_type == "guild":
        guild = get_guild(channel_or_guild_id)
        guild_name = (guild or {}).get("name") or "Unknown Guild"
        history.observe_guild(guild)
        try:
            guild_channels = get_guild_channels(channel_or_guild_id)
        except DiscordApiError as exc:
            logger.error(
                f"Could not list channels for guild {channel_or_guild_id}: {exc}. "
                "A failed listing is not an empty guild, so this run stops rather than "
                "writing nothing and claiming success."
            )
            sys.exit(1)
        # Drop excluded channels before anything is fetched: their threads are never
        # listed (one request each saved) and their messages never walked. Name patterns
        # are resolved to ids here, against the listing, so the thread filter below is a
        # pure id check.
        # The whole listing, exclusions included: what the guild has is history whether or
        # not this run reads it.
        history.observe_channels(guild_channels)
        excluded_ids, matched = channel_filter.resolve(guild_channels)
        exclude_module.report(matched, excluded_ids)
        guild_channels = [c for c in guild_channels if str(c.get("id")) not in excluded_ids]
        channel_ids = message_channel_ids(guild_channels)
        logger.info("Listing threads (active plus archived, one request per channel)...")
        threads, thread_failures = collect_threads(channel_or_guild_id, guild_channels)
        # A thread under an excluded parent is dropped too - a skipped forum channel takes
        # its posts with it - and the guild-wide active listing can surface such a thread
        # even though its parent was never passed to collect_threads.
        history.observe_threads([t.raw for t in threads])
        threads, _ = exclude_module.filter_threads(threads, excluded_ids)
        if threads:
            logger.info(f"Found {len(threads)} thread(s) to archive")
        channel_ids += [t.id for t in threads]
        descriptions = describe_listed(channel_or_guild_id, guild_channels, threads)
    else:  # "channel" and "dm" are the same request; the channel object says which it is
        channel = get_channel(channel_or_guild_id)
        guild_name, is_dm, channel_guild_id, _ = describe_channel_object(channel)
        channel_type = (channel or {}).get("type")
        if is_dm:
            guild_name += "DM"
            history.observe_dm(channel)
        elif channel:
            history.observe_channels([channel], complete=False)
        # Forum and media channels hold no messages themselves - only their threads do.
        if channel_type in THREAD_PARENT_TYPES and channel_type not in MESSAGE_CHANNEL_TYPES:
            channel_ids = []
        else:
            channel_ids = [channel_or_guild_id]
        threads = []
        if not is_dm and channel_type in THREAD_PARENT_TYPES:
            threads, thread_failures = collect_threads(channel_guild_id, [channel], parent_id=channel_or_guild_id)
            history.observe_threads([t.raw for t in threads])
            if threads:
                logger.info(f"Found {len(threads)} thread(s) to archive")
            channel_ids += [t.id for t in threads]
        descriptions = describe_listed(channel_guild_id, [channel] if channel else [], threads)

    filename = log_filename("discord_log", channel_or_guild_id, guild_name, file_extension, args.output_dir)
    # Every artefact the run produced, reported by absolute path at the end. A guild in
    # text format yields two: the per-channel file and the merged, sorted one.
    written_paths = []
    writer_thread = threading.Thread(target=write_worker, args=[filename], daemon=True)
    writer_thread.start()

    pipeline, emote_pipeline = build_pools(args)
    if emote_pipeline is not None:
        # The guild's whole emoji and sticker list, not only the ones its messages use.
        emote_pipeline.submit(history_module.guild_emote_jobs(history.guild))

    # Text lines from a multi-channel run are buffered in memory and merged into one
    # chronologically sorted file. JSON is not: a guild's worth of it will not fit in
    # memory, so it streams straight to the writer thread, grouped by channel and
    # chronological within each. Sort the jsonl afterwards if you need it interleaved.
    merge_to_single_file = len(channel_ids) > 1 and not is_json_format
    if len(channel_ids) > 1 and is_json_format:
        logger.info(f"Writing all channels to {filename} (per-channel order, not merged)")

    truncated_channels = []
    completed = False
    try:
        for channel_id in channel_ids:
            if writer_failed.is_set():
                break  # nothing fetched from here on could be kept
            if not fetch_messages(
                channel_id,
                is_json_format,
                merge_to_single_file,
                after_id,
                pipeline=pipeline,
                emote_pipeline=emote_pipeline,
                description=descriptions.get(str(channel_id)),
                history=history,
            ):
                truncated_channels.append(channel_id)
        completed = True
    except KeyboardInterrupt:
        logger.info("Interrupted - flushing buffered messages first")
    finally:
        stop_walk(writer_thread, pipeline, completed)
        history.close()
    interrupted = not completed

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
    # tail still in flight.
    interrupted, download_counts, compress_counts, emote_counts = wind_down_pools(
        args, pipeline, emote_pipeline, interrupted, source="retrieved"
    )
    if not interrupted:
        history_module.fetch_scope_assets(history, args)
    if history.path.exists():
        written_paths.append(str(history.path))
    if pipeline is not None and os.path.isdir(args.attachment_dir):
        written_paths.append(args.attachment_dir)
    if emote_pipeline is not None:
        written_paths += [d for d in (args.emote_dir, args.sticker_dir) if os.path.isdir(d)]

    if writer_failed.is_set():
        logger.error(f"Output was NOT written: the writer could not use {filename}")
        sys.exit(1)

    # Reported before the failure exits below: a truncated or interrupted run still
    # produced a file, and where it landed is exactly what you need to know then.
    report_outputs(written_paths)

    if interrupted:
        logger.warning("Interrupted - output is incomplete")
        sys.exit(130)

    exit_on_pool_failures(pipeline, download_counts, compress_counts, emote_counts)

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
