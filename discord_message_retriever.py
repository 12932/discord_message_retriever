import httpx
import datetime
import sys
import re
import json
import queue
import signal
import threading
import argparse
import arrow
from alive_progress import alive_bar
from loguru import logger

# Constants
AUTH_TOKEN = "REDACTED"
DISCORD_API_ENDPOINT = "https://discord.com/api/v9/"
DISCORD_EPOCH = 1420070400000
MSG_LIMIT = 100
ILLEGAL_CHARS = ["<", ">", ":", '"', "/", "\\", "|", "?", "*", "〡", "·"]

# Headers
headers = {
    "accept-encoding": "gzip, deflate",
    "accept-language": "en-US",
    "authorization": AUTH_TOKEN,
    "accept": "*/*",
    "authority": "discord.com",
    "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) discord/1.0.9154 Chrome/124.0.6367.243 Electron/30.1.0 Safari/537.36",
}

DEFAULT_TIMEOUTS = (3.3, 9.3)
# Global httpx client
HTTPX_CLIENT = httpx.Client(headers=headers, timeout=DEFAULT_TIMEOUTS)


def signal_handler(_sig, _frame):
    logger.info("Exiting because of CTRL-C")
    sys.exit(0)


def sanitise_string(text):
    return strip_emoji_from_string(text).translate(
        {ord(c): None for c in ILLEGAL_CHARS}
    )


def strip_emoji_from_string(text):
    emoji_pattern = re.compile(
        "["
        "\U0001f600-\U0001f64f"  # emoticons
        "\U0001f300-\U0001f5ff"  # symbols & pictographs
        "\U0001f680-\U0001f6ff"  # transport & map symbols
        "\U0001f1e0-\U0001f1ff"  # flags (iOS)
        "\U00002702-\U000027b0"
        "\U000024c2-\U0001f251"
        "]+",
        flags=re.UNICODE,
    )
    return emoji_pattern.sub(r"", text)


def parse_jsonmsg_to_text(jsonmsg, channel_name):
    timestamp = ((int(jsonmsg["id"]) >> 22) + DISCORD_EPOCH) / 1000
    timestamp_human = datetime.datetime.fromtimestamp(
        timestamp, datetime.timezone.utc
    ).strftime("%Y-%m-%d %H:%M:%S")
    author = jsonmsg.get("author", {})
    author_name = author.get("username", "Unknown").replace(" ", "")
    discriminator = author.get("discriminator", "0000")
    author_id = author.get("id", "Unknown")
    content = jsonmsg.get("content", "")

    for attachment in jsonmsg.get("attachments", []):
        content += f" {attachment.get('url', '')}"

    return f"[{timestamp_human} UTC] #{channel_name} <{author_id}> {author_name}#{discriminator}: {content}"


def get_api_data(url):
    try:
        response = HTTPX_CLIENT.get(url)
        response.raise_for_status()
        return response.json()
    except httpx.HTTPStatusError as e:
        logger.error(f"HTTP error occurred: {e}")
        return None
    except json.JSONDecodeError:
        logger.error("Failed to decode JSON response")
        return None
    except Exception as e:
        logger.error(f"An unexpected error occurred: {e}")
        return None


def get_channels(guild_id):
    data = get_api_data(f"{DISCORD_API_ENDPOINT}/guilds/{guild_id}/channels")
    return [channel.get("id") for channel in data or []]


def get_message_count(channel_id, channel_type, guild_id=None, after_time=None):
    if channel_type == "DM":
        url = f"{DISCORD_API_ENDPOINT}/channels/{channel_id}/messages/search?max_id=1999999992378852352"
    else:
        url = f"{DISCORD_API_ENDPOINT}/guilds/{guild_id}/messages/search?channel_id={channel_id}&include_nsfw=true"

    if after_time:
        url += f"&min_id={snowflake_from_time(after_time)}"

    data = get_api_data(url)
    return data.get("total_results", 0) if data else 0


def get_first_message_id(channel_id, after_time=None):
    url = f"{DISCORD_API_ENDPOINT}/channels/{channel_id}/messages?limit=100"
    if after_time:
        url += f"&after={snowflake_from_time(after_time)}"
    else:
        url += f"&after={int(channel_id)-1}"

    messages = get_api_data(url)
    return (
        int(messages[-1].get("id", 0)) - 1 if messages and len(messages) > 2 else None
    )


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


def write_worker(channel_or_guild_id, logname, extension):
    clean_name = sanitise_string(logname)
    utcnow_timestamp = datetime.datetime.now(datetime.timezone.utc).strftime(
        "%Y-%m-%d_%H_%M_%S"
    )
    filename = (
        f"discord_log_{channel_or_guild_id}_{clean_name}_{utcnow_timestamp}.{extension}"
    )

    while True:
        try:
            msg_to_write = write_queue.get()
            with open(filename, "a+", encoding="utf-8") as outfile:
                outfile.write(f"{msg_to_write}\n")
        except Exception as e:
            logger.error(f"Error in write worker: {e}")
        finally:
            write_queue.task_done()


def snowflake_from_time(time):
    """Convert a datetime to a Discord snowflake ID."""
    return str((int(time.timestamp() * 1000) - DISCORD_EPOCH) << 22)


def fetch_messages(channel_id, json_format, global_append=False, after_time=None):
    first_message_id = get_first_message_id(channel_id, after_time)
    if not first_message_id:
        logger.warning(f"Couldn't get first message of channel {channel_id}")
        return

    channel_name, is_dm = get_channel_name(channel_id)
    total_message_count = get_message_count(
        channel_id,
        "DM" if is_dm else "channel",
        None if is_dm else get_guild_id_from_channel_id(channel_id),
        after_time,
    )

    if not total_message_count:
        logger.info("No messages found in the specified time range.")
        return

    final_msg_id = first_message_id
    total_processed = 0

    with alive_bar(total=total_message_count, manual=True) as bar:
        while True:
            url = f"{DISCORD_API_ENDPOINT}/channels/{channel_id}/messages?after={final_msg_id}&limit={MSG_LIMIT}"
            if after_time:
                url += f"&after={snowflake_from_time(after_time)}"

            messages = get_api_data(url)

            if not messages:
                break

            messages.reverse()
            total_processed += len(messages)
            bar(min(total_processed / total_message_count, 1))

            for message in messages:
                if json_format:
                    write_queue.put(json.dumps(message))
                else:
                    formatted = parse_jsonmsg_to_text(message, channel_name)
                    if global_append:
                        all_lines.append(formatted.replace("\n", " ").strip())
                    else:
                        write_queue.put(formatted.replace("\n", " ").strip())

                final_msg_id = message.get("id", final_msg_id)


def main():
    signal.signal(signal.SIGINT, signal_handler)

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

    global write_queue, all_lines
    write_queue = queue.Queue()
    all_lines = []

    t = threading.Thread(
        target=write_worker, args=[channel_or_guild_id, guild_name, file_extension]
    )
    t.daemon = True
    t.start()

    for channel_id in channel_ids:
        fetch_messages(channel_id, is_json_format, len(channel_ids) > 1, after_time)

    if len(channel_ids) > 1:
        logger.info("Sorting messages...")
        all_lines.sort(
            key=lambda x: datetime.datetime.strptime(
                x.split("]")[0], "[%Y-%m-%d %H:%M:%S UTC"
            )
            if not is_json_format
            else json.loads(x).get("id", 0)
        )
        logger.info("Sorting complete")

        guild_name = sanitise_string(guild_name.replace(" ", "_"))
        utcnow_timestamp = datetime.datetime.now(datetime.timezone.utc).strftime(
            "%Y-%m-%d_%H_%M_%S"
        )
        filename = f"discordLog_{channel_or_guild_id}_{guild_name}_{utcnow_timestamp}.{file_extension}"

        try:
            with open(filename, "a+", encoding="utf-8") as outfile:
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

    write_queue.join()
    logger.info("Work complete!")


if __name__ == "__main__":
    main()
