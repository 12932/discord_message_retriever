"""Back up every DM and group DM the account has open, each into its own log, and keep them current.

Discord lists an account's open private channels at /users/@me/channels. That is the
DM list in the client's sidebar, so a DM closed there is missing from it too; reopening
it from the person's profile brings it back, history intact.

Each conversation gets the same log a single `discord-message-retriever <id> json dm`
run would write, named discord_log_<channel id>_<name>DM_<date>, so the top-up, merge,
diff and attachment tools all work on it unchanged.

A DM that already has a log is topped up in place rather than fetched again. The one
listing request carries every DM's last_message_id, so most of them cost nothing at all:

- the listing's last message is newer than the log's newest: fetch from the log's cursor;
- otherwise, if the log holds messages from inside the recheck window: re-read only that
  window, for edits and deletions, exactly as discord-log-topup does;
- otherwise the DM is up to date and is not asked about. An edit or a deletion leaves
  last_message_id alone, which is why the window is checked separately - but the window
  only ever covers the last few days, so a DM quiet for longer has nothing in it to check.

The listing also carries each recipient's profile and a group's name and icon, so the
history file is kept current for every DM, the skipped ones included, for free.

Attachments and emotes go through one pool for the whole run, exactly as a guild run's
channels do, so signed URLs are spent as they arrive and the AVIF encoding runs once at
the end.
"""

import argparse
import re
import sys
import threading
from collections import Counter
from pathlib import Path
from typing import NamedTuple

from alive_progress import alive_bar
from loguru import logger

from discord_message_retriever import attachments as attachments_module
from discord_message_retriever import emotes as emotes_module
from discord_message_retriever import history as history_module
from discord_message_retriever import retriever
from discord_message_retriever import topup as topup_module
from discord_message_retriever.cli import entry_point
from discord_message_retriever.logfile import ensure_trailing_newline, iter_log
from discord_message_retriever.versions import signature

# A log this command (or a single-DM retriever run) wrote: the label always ends in "DM".
_DM_LOG = re.compile(r"discord_log_(\d+)_.*DM_\d{4}-\d{2}-\d{2}_\d{2}_\d{2}_\d{2}\.jsonl(?:\.zst)?$")


class LogState(NamedTuple):
    """What a DM's newest log already holds."""

    path: Path
    # Newest message id logged for the DM.
    latest: int
    # {message id: signature} for every logged message inside the recheck window.
    recent: dict


def list_dm_channels():
    """Every open DM and group DM, most recently active first.

    Raises like request_api_data: a failed listing must not read as "no DMs".
    """
    listing = retriever.request_api_data(f"{retriever.DISCORD_API_ENDPOINT}/users/@me/channels")
    if not isinstance(listing, list):
        raise retriever.DiscordApiError(f"unexpected DM listing: {str(listing)[:200]}")
    channels = [c for c in listing if isinstance(c, dict) and c.get("type") in retriever.DM_CHANNEL_TYPES and c.get("id")]
    channels.sort(key=lambda c: retriever._parse_snowflake(c.get("last_message_id")) or 0, reverse=True)
    return channels


def dm_label(channel):
    """The name a log is filed under: the same one a single-DM retriever run uses."""
    return retriever.describe_channel_object(channel).name + "DM"


def recipient_ids(channel):
    return {str(r.get("id")) for r in channel.get("recipients") or [] if r.get("id")}


def existing_logs(channel_id, directory):
    """Logs already written for this DM in `directory`, ignoring unfinished merges."""
    folder = Path(directory or ".")
    if not folder.is_dir():
        return []
    return sorted(p for p in folder.glob(f"discord_log_{channel_id}_*") if p.is_file() and ".partial" not in p.name)


def logged_dm_ids(directory):
    """{channel id: newest log} for every DM log in `directory`, open or not."""
    folder = Path(directory or ".")
    if not folder.is_dir():
        return {}
    found = {}
    for path in sorted(folder.iterdir()):
        match = _DM_LOG.match(path.name)
        if match and path.is_file() and ".partial" not in path.name:
            found[match.group(1)] = path
    return found


def read_log_state(path, channel_id, window_id=None):
    """The log's newest message for this DM and its messages inside the window. None if unreadable."""
    latest = None
    recent = {}
    try:
        for message in iter_log(path):
            if str(message["channel_id"]) != channel_id:
                continue
            message_id = int(message["id"])
            if latest is None or message_id > latest:
                latest = message_id
            if window_id is not None and message_id > window_id:
                # The last line of a message wins, as in the top-up: it is the current version.
                recent[message_id] = signature(message)
    except Exception as exc:  # one damaged log must cost that DM, not the run
        logger.warning(f"Could not read {path}: {exc}; that DM is left alone this run")
        return None
    if latest is None:
        # Not a log of this DM in any usable sense - renamed, damaged, or not a log at all.
        # Filling it from the DM's creation would bury whatever it does hold.
        logger.warning(f"{path} holds no messages for DM {channel_id}; it is left alone (--include-existing makes a fresh log)")
        return None
    return LogState(Path(path), latest, recent)


def needs(channel, state, window_id):
    """(fetch new messages?, recheck the window?) for one logged DM."""
    last = retriever._parse_snowflake(channel.get("last_message_id"))
    fetch = last is not None and last > state.latest
    recheck = window_id is not None and bool(state.recent)
    return fetch, recheck


def plan(channels, args):
    """Split the listing into (to_fetch, already_logged, excluded, empty)."""
    excluded_ids = {str(i) for i in args.exclude or []}
    to_fetch, already_logged, excluded, empty = [], [], [], []
    for channel in channels:
        channel_id = str(channel["id"])
        if channel_id in excluded_ids or recipient_ids(channel) & excluded_ids:
            excluded.append(channel)
        elif channel.get("last_message_id") is None:
            # Discord leaves it null on a conversation that never held a message: there is
            # nothing to fetch, and asking would cost a request per empty DM.
            empty.append(channel)
        elif not args.include_existing and existing_logs(channel_id, args.output_dir):
            already_logged.append(channel)
        else:
            to_fetch.append(channel)
    return to_fetch, already_logged, excluded, empty


def print_listing(channels, args):
    for channel in channels:
        channel_id = str(channel["id"])
        kind = "group" if channel.get("type") == 3 else "DM"
        logs = existing_logs(channel_id, args.output_dir)
        last = retriever._parse_snowflake(channel.get("last_message_id"))
        when = f"{retriever.timestamp_from_snowflake(last):%Y-%m-%d}" if last else "never"
        note = ""
        if logs:
            state = read_log_state(logs[-1], channel_id)
            status = "unreadable" if state is None else "new messages" if needs(channel, state, None)[0] else "up to date"
            note = f"  ({status}: {logs[-1].name})"
        print(f"{channel_id:>20}  {kind:<5}  last active {when}  {dm_label(channel)}{note}")
    print(f"\n{len(channels)} open DM(s) and group DM(s)")


def fetch_one(channel, args, after_id, pipeline, emote_pipeline, asset_scopes):
    """Write one DM's log and its history. Returns (path or None, read to the end?).

    The history file is added to `asset_scopes`; its avatars are fetched with every other
    DM's at the end of the run.
    """
    channel_id = str(channel["id"])
    history = history_module.History(channel_id, args.history_dir)
    history.observe_dm(channel)
    filename = retriever.log_filename(
        "discord_log", channel_id, dm_label(channel), retriever.jsonl_extension(args.no_zstd), args.output_dir
    )
    writer_thread = threading.Thread(target=retriever.write_worker, args=[filename], daemon=True)
    writer_thread.start()
    completed = False
    try:
        complete = retriever.fetch_messages(
            channel_id,
            True,
            after_id=after_id,
            pipeline=pipeline,
            emote_pipeline=emote_pipeline,
            description=retriever.describe_channel_object(channel),
            history=history,
        )
        completed = True
    finally:
        # Abandons the attachment pool only if this DM's walk was cut short, then flushes.
        retriever.stop_walk(writer_thread, pipeline, completed)
        history.close()
    if completed:
        asset_scopes.append(history.path)
    return (filename if Path(filename).exists() else None), complete


def topup_one(channel, state, fetch, recheck, window_id, args, pipeline, emote_pipeline, asset_scopes):
    """Grow one DM's log in place. Returns (new count, Counter of recheck findings, status)."""
    channel_id = str(channel["id"])
    history = history_module.History(channel_id, args.history_dir)
    history.observe_dm(channel)
    # The same order as discord-log-topup: hold the log, repair a torn tail, hold it again.
    log_lock = topup_module.lock_log(state.path)
    ensure_trailing_newline(state.path)
    log_lock = topup_module.lock_log(state.path, held=log_lock)
    writer_thread = threading.Thread(target=retriever.write_worker, args=[str(state.path)], daemon=True)
    writer_thread.start()
    new, found, status = 0, Counter(), "ok"
    completed = False
    try:
        if fetch:
            new, status = topup_module.topup_channel(
                channel_id, state.latest, pipeline=pipeline, emote_pipeline=emote_pipeline, history=history
            )
        if recheck and status == "ok" and not retriever.writer_failed.is_set():
            # Ends at the cursor this run started from: anything newer was just fetched fresh.
            found, _ = topup_module.recheck_channel(channel_id, window_id, state.latest, state.recent, history, pipeline, emote_pipeline)
        completed = True
    finally:
        retriever.stop_walk(writer_thread, pipeline, completed)
        history.close()
        if log_lock is not None:
            log_lock.close()
    if completed:
        asset_scopes.append(history.path)
    return new, found, status


def note_profiles(channel, args, asset_scopes):
    """Record a quiet DM's recipients and group details from the listing alone: no requests."""
    history = history_module.History(str(channel["id"]), args.history_dir)
    history.observe_dm(channel)
    history.close()
    if history.written:
        asset_scopes.append(history.path)


def closed_channels(logged, open_ids, excluded_ids, fetch):
    """DMs with a log that the listing no longer shows. With `fetch`, their channel objects.

    Returns (closed channel ids, channel objects fetched). A closed DM is still readable by
    id; only the sidebar listing forgets it, so asking costs one request each.
    """
    closed = [cid for cid in logged if cid not in open_ids and cid not in excluded_ids]
    fetched = []
    if fetch:
        for channel_id in closed:
            try:
                channel = retriever.request_api_data(f"{retriever.DISCORD_API_ENDPOINT}/channels/{channel_id}")
            except retriever.DiscordApiError as exc:
                logger.warning(f"Could not read closed DM {channel_id}: {exc}")
                continue
            is_dm = isinstance(channel, dict) and channel.get("type") in retriever.DM_CHANNEL_TYPES and channel.get("id")
            if is_dm and not recipient_ids(channel) & excluded_ids:
                fetched.append(channel)
    return closed, fetched


@entry_point
def main():
    parser = argparse.ArgumentParser(
        description="Back up every open DM and group DM into its own log, and top up the ones that already have one."
    )
    parser.add_argument("--list", action="store_true", help="Only list the open DMs and whether each log is up to date; fetch nothing")
    parser.add_argument(
        "--include-existing",
        action="store_true",
        help="Make a fresh full log even for DMs that already have one (default: top those up in place)",
    )
    parser.add_argument(
        "--include-closed",
        action="store_true",
        help="Also top up logged DMs that are closed in the client and so missing from the listing (one request each)",
    )
    parser.add_argument(
        "--exclude",
        action="append",
        default=None,
        metavar="ID",
        help="DM channel id, or a recipient's user id, to skip; repeat for several",
    )
    parser.add_argument(
        "--after",
        help=(
            "For DMs without a log yet, only messages newer than this: a message id, a date (2023-01-01) "
            "or a relative time ('2 months ago'). Top-ups always continue from the log."
        ),
    )
    parser.add_argument(
        "--recheck-days",
        type=float,
        default=topup_module.DEFAULT_RECHECK_DAYS,
        help=(
            f"When topping up, re-read this many days of already-logged messages for edits and deletions "
            f"(default: {topup_module.DEFAULT_RECHECK_DAYS}; 0 turns it off)"
        ),
    )
    parser.add_argument(
        "--output-dir",
        default=retriever.DEFAULT_LOG_DIR,
        help=f"Directory for the logs, created if needed (default: {retriever.DEFAULT_LOG_DIR})",
    )
    retriever.add_zstd_argument(parser)
    attachments_module.add_arguments(parser)
    emotes_module.add_arguments(parser)
    history_module.add_arguments(parser)
    args = parser.parse_args()
    attachments_module.validate_arguments(args)
    emotes_module.validate_arguments(args)

    for value in args.exclude or []:
        if not str(value).isdigit():
            sys.exit(f"--exclude {value!r} is not a Discord id; ids are all digits")

    after_id = None
    if args.after:
        try:
            after_id = retriever.parse_after(args.after)
        except ValueError as exc:
            sys.exit(str(exc))

    retriever.HTTPX_CLIENT = retriever.build_client(retriever.get_auth_token())

    try:
        channels = list_dm_channels()
    except retriever.DiscordApiError as exc:
        logger.error(f"Could not list your DMs: {exc}. A failed listing is not an empty one, so nothing was fetched.")
        sys.exit(1)

    if args.list:
        print_listing(channels, args)
        return

    to_fetch, already_logged, excluded, empty = plan(channels, args)
    excluded_ids = {str(i) for i in args.exclude or []}
    closed, reopened = closed_channels(
        logged_dm_ids(args.output_dir), {str(c["id"]) for c in channels}, excluded_ids, args.include_closed and not args.include_existing
    )
    already_logged.extend(reopened)

    # Local work only, but a few hundred zstd logs is a visible pause, so show it moving.
    window_id = topup_module.recheck_window_id(args.recheck_days) if args.recheck_days > 0 else None
    to_topup, up_to_date, unreadable = [], [], []
    if already_logged:
        with alive_bar(total=len(already_logged), title="Reading logs") as bar:
            for channel in already_logged:
                channel_id = str(channel["id"])
                logs = existing_logs(channel_id, args.output_dir)
                state = read_log_state(logs[-1], channel_id, window_id) if logs else None
                if state is None:
                    unreadable.append(channel)
                else:
                    fetch, recheck = needs(channel, state, window_id)
                    (to_topup if fetch or recheck else up_to_date).append((channel, state, fetch, recheck))
                bar()

    logger.info(
        f"{len(channels)} open DM(s): {len(to_fetch)} new to back up, {len(to_topup)} to top up, "
        f"{len(up_to_date)} up to date, {len(excluded)} excluded, {len(empty)} never used"
        + (f"; {len(reopened)} closed DM(s) included" if reopened else "")
    )

    pipeline, emote_pipeline = retriever.build_pools(args)
    written, truncated = [], []
    topped = []  # (channel, new count, recheck Counter)
    asset_scopes = []  # history files whose avatars and icons are fetched once, at the end
    interrupted = False
    try:
        for channel, *_ in up_to_date:
            note_profiles(channel, args, asset_scopes)
        for number, channel in enumerate(to_fetch, 1):
            if retriever.writer_failed.is_set():
                break
            logger.info(f"[{number}/{len(to_fetch)}] {dm_label(channel)} ({channel['id']})")
            path, complete = fetch_one(channel, args, after_id, pipeline, emote_pipeline, asset_scopes)
            if path:
                written.append(path)
            if not complete:
                truncated.append(channel)
        for number, (channel, state, fetch, recheck) in enumerate(to_topup, 1):
            if retriever.writer_failed.is_set():
                break
            new, found, status = topup_one(channel, state, fetch, recheck, window_id, args, pipeline, emote_pipeline, asset_scopes)
            changes = ", ".join(f"{found[k]} {k}" for k in ("edited", "deleted", "missed") if found[k])
            logger.info(
                f"[{number}/{len(to_topup)}] {dm_label(channel)} ({channel['id']}): {new:,} new"
                + (f", {changes}" if changes else "")
                + ("" if status == "ok" else f" [{status}]")
            )
            topped.append((channel, new, found))
            if status == "truncated":
                truncated.append(channel)
    except KeyboardInterrupt:
        interrupted = True
        logger.info("Interrupted - the DMs finished so far are complete; re-run to do the rest")

    interrupted, download_counts, compress_counts, emote_counts = retriever.wind_down_pools(
        args, pipeline, emote_pipeline, interrupted, source="retrieved"
    )

    if not interrupted and asset_scopes:
        history_module.fetch_history_assets(asset_scopes, args)

    if retriever.writer_failed.is_set():
        logger.error("A log could not be written; the run stopped there")
        sys.exit(1)

    if written:
        retriever.report_outputs(written)
    totals = Counter()
    for _, _, found in topped:
        totals.update(found)
    logger.info(
        f"Topped up {len(topped)} DM(s): {sum(new for _, new, _ in topped):,} new message(s), "
        f"{totals['edited']:,} edited, {totals['deleted']:,} deleted, {totals['missed']:,} missed before; "
        f"{len(up_to_date)} already up to date"
    )
    for channel in unreadable:
        logger.warning(f"Skipped {dm_label(channel)} ({channel['id']}): its log could not be read")
    still_closed = [cid for cid in closed if cid not in {str(c["id"]) for c in reopened}]
    if still_closed:
        hint = "" if args.include_closed else "; --include-closed tops them up too"
        logger.info(f"{len(still_closed)} logged DM(s) are closed in the client and were not checked{hint}")

    if interrupted:
        sys.exit(130)
    retriever.exit_on_pool_failures(pipeline, download_counts, compress_counts, emote_counts)
    if truncated:
        logger.error(
            f"INCOMPLETE: {len(truncated)} DM(s) could not be read to the end: "
            + ", ".join(f"{dm_label(c)} ({c['id']})" for c in truncated)
        )
        sys.exit(1)
    if unreadable:
        sys.exit(1)


if __name__ == "__main__":
    main()
