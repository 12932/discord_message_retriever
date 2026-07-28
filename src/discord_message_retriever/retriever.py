import argparse
import datetime
import json
import os
import queue
import sys
import threading
import time

import arrow
import emoji
import httpx
from alive_progress import alive_bar
from loguru import logger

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
RETRYABLE_STATUS = {429, 500, 502, 503, 504}
ACCESS_DENIED_STATUS = {401, 403, 404}
BACKOFF_BASE = 1.5
MAX_BACKOFF = 60.0

# Channel types that can actually hold messages, from Discord's channel type enum.
# Categories (4), directories (14), forums (15) and media (16) cannot: asking them for
# messages returns HTTP 400. Forums and media hold threads, but /guilds/{id}/channels
# does not return threads at all, so those are out of reach either way.
MESSAGE_CHANNEL_TYPES = {
    0,  # GUILD_TEXT
    2,  # GUILD_VOICE (voice channels carry a text chat)
    5,  # GUILD_ANNOUNCEMENT
    13,  # GUILD_STAGE_VOICE
}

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
        "accept-encoding": "gzip, deflate",
        "accept-language": "en-US",
        "authorization": token,
        "accept": "*/*",
        "authority": "discord.com",
        "user-agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
            "discord/1.0.9154 Chrome/124.0.6367.243 Electron/30.1.0 Safari/537.36"
        ),
    }
    return httpx.Client(headers=headers, timeout=DEFAULT_TIMEOUT)


def retry_delay(response, attempt):
    """Seconds to wait before retrying, preferring Discord's own advice."""
    for header in ("retry-after", "x-ratelimit-reset-after"):
        value = response.headers.get(header)
        if value:
            try:
                return min(float(value), MAX_BACKOFF)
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
    timestamp_human = (
        timestamp_from_snowflake(message_id).strftime("%Y-%m-%d %H:%M:%S")
        if message_id
        else "0000-00-00 00:00:00"
    )
    author = jsonmsg.get("author", {})
    author_name = author.get("username", "Unknown").replace(" ", "")
    discriminator = author.get("discriminator", "0000")
    author_id = author.get("id", "Unknown")
    content = jsonmsg.get("content", "")

    for attachment in jsonmsg.get("attachments", []):
        content += f" {attachment.get('url', '')}"

    return (
        f"[{timestamp_human} UTC] #{channel_name} "
        f"<{author_id}> {author_name}#{discriminator}: {content}"
    )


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
            if response.status_code not in RETRYABLE_STATUS:
                if response.is_error:
                    raise DiscordApiError(
                        f"HTTP {response.status_code} for {url}: {response.text[:200]}"
                    )
                try:
                    return response.json()
                except json.JSONDecodeError as exc:
                    raise DiscordApiError(f"malformed JSON from {url}") from exc
            last_error = f"HTTP {response.status_code}"
            delay = retry_delay(response, attempt)

        if attempt == MAX_ATTEMPTS:
            break
        logger.warning(
            f"{last_error} for {url} - retrying in {delay:.1f}s (attempt {attempt}/{MAX_ATTEMPTS})"
        )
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


def get_channels(guild_id):
    data = get_api_data(f"{DISCORD_API_ENDPOINT}/guilds/{guild_id}/channels")

    channel_ids = []
    skipped = 0
    for channel in data or []:
        if channel.get("type") in MESSAGE_CHANNEL_TYPES:
            channel_ids.append(channel.get("id"))
        else:
            skipped += 1

    if skipped:
        logger.info(f"Skipping {skipped} channel(s) that cannot hold messages")
    return channel_ids


def get_message_count(channel_id, channel_type, guild_id=None, after_time=None):
    if channel_type == "DM":
        # max_id is an upper snowflake bound on the search. This constant decodes to
        # 2030-02-09, i.e. "everything" - it is a far-future sentinel, not a real limit.
        # It excludes nothing today and only skews the progress bar if it ever expires.
        url = (
            f"{DISCORD_API_ENDPOINT}/channels/{channel_id}/messages/search"
            f"?max_id=1999999992378852352&include_nsfw=true"
        )
    else:
        url = (
            f"{DISCORD_API_ENDPOINT}/guilds/{guild_id}/messages/search"
            f"?channel_id={channel_id}&include_nsfw=true"
        )

    if after_time:
        url += f"&min_id={snowflake_from_time(after_time)}"

    data = get_api_data(url)
    return data.get("total_results", 0) if data else 0


def get_first_message_id(channel_id, after_time=None):
    """Cursor positioned just before the first message we want from this channel.

    With after_time this is the first message past that time; without it, the channel id
    minus one is a snowflake predating every message in the channel. Returns None only
    when the channel is inaccessible or genuinely empty.
    """
    url = f"{DISCORD_API_ENDPOINT}/channels/{channel_id}/messages?limit=100"
    if after_time:
        url += f"&after={snowflake_from_time(after_time)}"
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


def get_channel_name(channel_id):
    data = get_api_data(f"{DISCORD_API_ENDPOINT}/channels/{channel_id}")
    if not data:
        return ("Unknown Channel", 0)
    if "name" not in data:
        recipients = data.get("recipients", [{}])
        return (recipients[0].get("username", "Unknown User"), 1)
    return (data.get("name", "Unknown Channel"), 0)


def truncate_to_bytes(text, limit):
    """Trim `text` to at most `limit` UTF-8 bytes without splitting a character."""
    encoded = text.encode("utf-8")
    if len(encoded) <= limit:
        return text
    return encoded[: max(limit, 0)].decode("utf-8", errors="ignore")


def log_filename(prefix, channel_or_guild_id, logname, extension):
    """Build an output filename that is guaranteed to fit the filesystem's name limit.

    Guild names are user-controlled and can be long enough to blow past 255 bytes, which
    makes open() fail and throws away the entire run. The name is the only part that can
    safely be shortened, so it absorbs the truncation.
    """
    utcnow_timestamp = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%d_%H_%M_%S")
    head = f"{prefix}_{channel_or_guild_id}_"
    tail = f"_{utcnow_timestamp}.{extension}"
    budget = MAX_FILENAME_BYTES - len(head.encode("utf-8")) - len(tail.encode("utf-8"))
    return f"{head}{truncate_to_bytes(sanitise_string(logname), budget)}{tail}"


def worker_filename(channel_or_guild_id, logname, extension):
    return log_filename("discord_log", channel_or_guild_id, logname, extension)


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


def snowflake_from_time(when):
    """Convert a datetime to a Discord snowflake ID.

    Clamped at zero: a date before the Discord epoch (2015-01-01) would otherwise
    produce a negative snowflake, which the API rejects with a 400. Zero means "older
    than any message", which is what asking for pre-2015 messages actually means.
    """
    milliseconds = int(when.timestamp() * 1000) - DISCORD_EPOCH
    return str(max(milliseconds, 0) << 22)


def iter_message_pages(channel_id, after_id, until_id=None):
    """Walk a channel forwards from `after_id`, yielding pages oldest-first.

    Stops when the channel runs out, or once `until_id` is passed if one is given.
    Errors propagate as DiscordApiError / DiscordAccessError: what a failure means
    depends on the caller, so this deliberately does not decide.
    """
    cursor = int(after_id)

    while True:
        url = (
            f"{DISCORD_API_ENDPOINT}/channels/{channel_id}/messages"
            f"?after={cursor}&limit={MSG_LIMIT}"
        )
        page = request_api_data(url)
        if not page:
            return

        page.reverse()  # Discord returns newest-first; callers want chronological

        reached_bound = False
        if until_id is not None:
            wanted = [m for m in page if int(m["id"]) <= until_id]
            reached_bound = len(wanted) < len(page)
            page = wanted

        if page:
            advanced = int(page[-1]["id"])
            if advanced <= cursor:
                # Cannot happen against a healthy API, but a stuck cursor would spin
                # this loop against Discord forever, so refuse to continue.
                logger.error(f"Cursor stuck at {cursor} in channel {channel_id}; stopping")
                return
            cursor = advanced
            yield page

        if reached_bound:
            return


def fetch_messages(channel_id, json_format, global_append=False, after_time=None):
    """Retrieve one channel. Returns True if the channel was read to the end.

    A False return means the output for this channel is truncated - the caller is
    expected to surface that rather than treat the run as successful.
    """
    try:
        first_message_id = get_first_message_id(channel_id, after_time)
    except DiscordApiError as exc:
        logger.error(f"Could not start channel {channel_id}: {exc}")
        return False

    if not first_message_id:
        logger.warning(
            f"Couldn't get first message of channel {channel_id}. "
            "(Our current roles likely don't allow access to it)"
        )
        return True

    channel_name, is_dm = get_channel_name(channel_id)
    total_message_count = get_message_count(
        channel_id,
        "DM" if is_dm else "channel",
        None if is_dm else get_guild_id_from_channel_id(channel_id),
        after_time,
    )

    # The search endpoint needs permissions that plain message listing does not, so an
    # unavailable count is normal. It drives the progress bar and nothing else - it must
    # never decide whether a channel gets read.
    if not total_message_count:
        logger.info(
            f"Message count unavailable for #{channel_name} (search may be restricted); "
            "progress will be unbounded"
        )

    total_processed = 0

    # after_time already seeded first_message_id; from here we only follow the cursor.
    with alive_bar(total=total_message_count or None) as bar:
        try:
            for page in iter_message_pages(channel_id, first_message_id):
                total_processed += len(page)
                bar(len(page))

                for message in page:
                    if json_format:
                        write_queue.put(json.dumps(message))
                    else:
                        formatted = parse_jsonmsg_to_text(message, channel_name)
                        if global_append:
                            all_lines.append(formatted.replace("\n", " ").strip())
                        else:
                            write_queue.put(formatted.replace("\n", " ").strip())
        except DiscordApiError as exc:
            logger.error(f"Channel {channel_id} truncated after {total_processed} messages: {exc}")
            return False

    if not total_processed:
        logger.info(f"No messages found in #{channel_name} for the requested range.")

    return True


def main():
    global HTTPX_CLIENT

    parser = argparse.ArgumentParser(
        description="Retrieve Discord messages with optional time filter."
    )
    parser.add_argument("id", help="Channel or guild ID")
    parser.add_argument("format", choices=["json", "txt"], help="Output format")
    parser.add_argument("id_type", choices=["guild", "channel", "dm"], help="ID type")
    parser.add_argument(
        "--after",
        help="Retrieve messages after this time (e.g., '2 months ago', '2023-01-01')",
    )

    args = parser.parse_args()

    HTTPX_CLIENT = build_client(get_auth_token())

    channel_or_guild_id = args.id
    is_json_format = args.format == "json"
    id_type = args.id_type

    after_time = None
    if args.after:
        try:
            after_time = arrow.get(args.after)
        except arrow.parser.ParserError:
            # try to parse as a relative human time
            try:
                after_time = arrow.utcnow().dehumanize(args.after).floor("day")
            except ValueError:
                logger.error(f"Invalid time format: {args.after}")
                sys.exit(1)

    file_extension = "jsonl" if is_json_format else "txt"

    if id_type == "guild":
        guild_name = get_guild_name(channel_or_guild_id)
        channel_ids = get_channels(channel_or_guild_id)
    elif id_type in ["channel", "dm"]:
        channel_ids = [channel_or_guild_id]
        guild_name, is_dm = get_channel_name(channel_or_guild_id)
        if is_dm:
            guild_name += "DM"
    else:
        logger.error("Invalid channel type (must be guild, channel, or dm)")
        sys.exit(1)

    filename = worker_filename(channel_or_guild_id, guild_name, file_extension)
    writer_thread = threading.Thread(target=write_worker, args=[filename], daemon=True)
    writer_thread.start()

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
            if not fetch_messages(channel_id, is_json_format, merge_to_single_file, after_time):
                truncated_channels.append(channel_id)
    except KeyboardInterrupt:
        interrupted = True
        logger.info("Exiting because of CTRL-C - flushing buffered messages first")
    finally:
        stop_writer(writer_thread)

    if merge_to_single_file and not interrupted:
        logger.info("Sorting messages...")
        all_lines.sort(
            key=lambda x: datetime.datetime.strptime(x.split("]")[0], "[%Y-%m-%d %H:%M:%S UTC")
        )
        logger.info("Sorting complete")

        merged_filename = log_filename(
            "discordLog", channel_or_guild_id, guild_name.replace(" ", "_"), file_extension
        )

        try:
            with open(merged_filename, "a+", encoding="utf-8") as outfile:
                for line in all_lines:
                    outfile.write(f"{line}\n")
        except Exception as e:
            logger.error(f"Error writing to file: {e}")
            logger.info("Dumping to alternative file")
            with open(
                f"discordLog_{channel_or_guild_id}.{file_extension}",
                "a+",
                encoding="utf-8",
            ) as outfile:
                for line in all_lines:
                    outfile.write(f"{line}\n")

    if writer_failed.is_set():
        logger.error(f"Output was NOT written: the writer could not use {filename}")
        sys.exit(1)

    if interrupted:
        logger.warning("Interrupted - output is incomplete")
        sys.exit(130)

    if truncated_channels:
        logger.error(
            f"Output is INCOMPLETE: {len(truncated_channels)} of {len(channel_ids)} channel(s) "
            f"could not be read to the end: {', '.join(map(str, truncated_channels))}"
        )
        sys.exit(1)

    logger.info("Work complete!")


if __name__ == "__main__":
    main()
