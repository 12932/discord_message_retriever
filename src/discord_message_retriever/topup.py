"""Fetch everything posted since an existing log was taken.

Points at a JSONL log, works out the newest message already recorded for each channel,
and retrieves only what has appeared since. The log is its own state file: there is no
sidecar cursor to drift out of sync with what is actually on disk.

Writes a new dated file by default rather than mutating the log you pointed at.
"""

import argparse
import json
import sys
import threading

from alive_progress import alive_bar
from loguru import logger

from discord_message_retriever import retriever
from discord_message_retriever.logfile import latest_by_channel, load_log
from discord_message_retriever.retriever import (
    DiscordAccessError,
    DiscordApiError,
    build_client,
    get_auth_token,
    get_channel_name,
    get_channels,
    get_guild_id_from_channel_id,
    get_guild_name,
    iter_message_pages,
    log_filename,
    stop_writer,
    write_worker,
)


def topup_channel(channel_id, after_id, bar=None):
    """Queue every message in `channel_id` newer than `after_id`.

    Returns (count, status) where status is "ok", "no-access" or "truncated". A truncated
    channel has NOT been brought up to date, and the caller must say so.
    """
    count = 0
    try:
        for page in iter_message_pages(channel_id, after_id):
            for message in page:
                retriever.write_queue.put(json.dumps(message))
            count += len(page)
            if bar:
                bar(len(page))
    except DiscordAccessError as exc:
        logger.warning(f"Skipping channel {channel_id}: {exc}")
        return count, "no-access"
    except DiscordApiError as exc:
        logger.error(f"Channel {channel_id} stopped early after {count} new message(s): {exc}")
        return count, "truncated"

    return count, "ok"


def discover_new_channels(known_channel_ids):
    """Channel ids in the guild that the log does not cover yet.

    The guild is inferred from a channel already in the log, so no extra argument is
    needed. Returns an empty list if the guild cannot be determined.
    """
    for channel_id in known_channel_ids:
        guild_id = get_guild_id_from_channel_id(channel_id)
        if guild_id:
            new = [cid for cid in get_channels(guild_id) if cid not in known_channel_ids]
            return guild_id, new
    logger.warning("Could not determine the guild from the log; skipping channel discovery")
    return None, []


def build_summary(results, total_new, output_path):
    """Human-readable wrap-up, ordered by how much each channel gained."""
    out = ["", "=" * 78, "TOP-UP SUMMARY", "=" * 78]

    for name, channel_id, count, status, is_new in sorted(results, key=lambda r: (-r[2], r[0])):
        flags = []
        if is_new:
            flags.append("NEW CHANNEL")
        if status == "truncated":
            flags.append("INCOMPLETE - run again")
        if status == "no-access":
            flags.append("no access")
        suffix = f"   [{', '.join(flags)}]" if flags else ""
        out.append(f"  #{name} ({channel_id}): {count:,} new{suffix}")

    incomplete = [r for r in results if r[3] == "truncated"]
    skipped = [r for r in results if r[3] == "no-access"]

    out.append("-" * 78)
    out.append(f"  {total_new:,} new message(s) across {len(results)} channel(s)")
    if skipped:
        out.append(f"  {len(skipped)} channel(s) skipped for lack of access")
    if incomplete:
        out.append(f"  {len(incomplete)} channel(s) INCOMPLETE - re-run to finish them")
    out.append(f"  Written to: {output_path}" if total_new else "  Nothing new; no file written")
    out.append("=" * 78)
    return out


def main():
    parser = argparse.ArgumentParser(
        description="Fetch Discord messages posted since an existing JSONL log was taken."
    )
    parser.add_argument("logfile", help="Existing .jsonl log to top up from (uncompressed)")
    parser.add_argument(
        "--discover-new-channels",
        action="store_true",
        help="Also grab channels added to the guild since the log was taken",
    )
    parser.add_argument(
        "--append",
        action="store_true",
        help="Append into the log instead of writing a new dated file",
    )
    args = parser.parse_args()

    retriever.HTTPX_CLIENT = build_client(get_auth_token())

    messages = load_log(args.logfile)
    latest = latest_by_channel(messages)
    logger.info(f"Log holds {len(messages):,} messages across {len(latest)} channel(s)")

    # channel id -> (cursor to resume from, is this channel new to the log)
    targets = {cid: (after_id, False) for cid, after_id in latest.items()}
    guild_id = None

    if args.discover_new_channels:
        guild_id, new_channels = discover_new_channels(list(latest))
        for channel_id in new_channels:
            # A channel the log never saw is read from its own creation, which the
            # channel id itself encodes.
            targets[channel_id] = (int(channel_id) - 1, True)
        if new_channels:
            logger.info(f"Found {len(new_channels)} channel(s) not present in the log")

    guild_name = get_guild_name(guild_id) if guild_id else "topup"
    if args.append:
        output_path = args.logfile
    else:
        output_path = log_filename("discord_topup", guild_id or "log", guild_name, "jsonl")

    writer_thread = threading.Thread(target=write_worker, args=[str(output_path)], daemon=True)
    writer_thread.start()

    results = []
    total_new = 0
    interrupted = False
    try:
        with alive_bar(total=None) as bar:
            for channel_id, (after_id, is_new) in targets.items():
                name, _ = get_channel_name(channel_id)
                count, status = topup_channel(channel_id, after_id, bar)
                results.append((name, channel_id, count, status, is_new))
                total_new += count
    except KeyboardInterrupt:
        interrupted = True
        logger.info("Exiting because of CTRL-C - flushing what was already fetched")
    finally:
        stop_writer(writer_thread)

    print("\n".join(build_summary(results, total_new, output_path)))

    if retriever.writer_failed.is_set():
        logger.error(f"Output was NOT written: the writer could not use {output_path}")
        sys.exit(1)
    if interrupted:
        sys.exit(130)
    if any(status == "truncated" for _, _, _, status, _ in results):
        logger.error("Some channels are incomplete; re-run to finish them")
        sys.exit(1)


if __name__ == "__main__":
    main()
