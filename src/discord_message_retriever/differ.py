"""Compare a JSONL log against Discord as it is now, and report what has disappeared.

Reads a log produced by discord-message-retriever in json mode, re-reads the same id
range from Discord, and lists every logged message that is no longer there.

The hard part is not finding missing messages, it is not inventing them. A channel that
now returns 403 has not lost every message, and a run that dies halfway has not proven
anything about the half it never read. Both cases are reported as unverified rather than
folded into the missing count.
"""

import argparse
import datetime
import functools
import sys
from dataclasses import dataclass, field
from pathlib import Path

from alive_progress import alive_bar
from loguru import logger

from discord_message_retriever import retriever
from discord_message_retriever.cli import entry_point
from discord_message_retriever.logfile import iter_log
from discord_message_retriever.retriever import (
    DiscordAccessError,
    DiscordApiError,
    build_client,
    describe_channel,
    get_auth_token,
    iter_message_pages,
    timestamp_from_snowflake,
)


@dataclass
class ChannelReport:
    """What happened to one channel's logged messages."""

    channel_id: str
    name: str
    logged_count: int = 0
    present_count: int = 0
    missing: list = field(default_factory=list)
    edited: list = field(default_factory=list)
    verified: bool = True
    note: str = ""

    @property
    def missing_count(self):
        return len(self.missing)


@functools.cache
def _author(username, author_id):
    """One shared dict per author: a log has few of them, each on thousands of messages."""
    return {"username": username, "id": author_id}


def slim(message):
    """Just the fields of `message` that the diff and its report read, in the same shape.

    The log is held in this form, not as parsed JSON: a whole message costs about four
    times its size on disk once it is a dict, and almost none of it is ever looked at.
    """
    author = message.get("author") or {}
    return {
        "id": message["id"],
        "content": message.get("content", ""),
        "author": _author(author.get("username", "Unknown"), author.get("id", "Unknown")),
        # A tuple, so that the usual case of no attachments costs nothing per message.
        "attachments": tuple({"url": attachment.get("url", "")} for attachment in message.get("attachments", [])),
    }


def load_logged(path):
    """(messages read, channel id -> {message id (int) -> slim message}), newest-wins on duplicates."""
    count = 0
    channels = {}
    for message in iter_log(path):
        count += 1
        channels.setdefault(message["channel_id"], {})[int(message["id"])] = slim(message)
    if not count:
        logger.error(f"No usable messages found in {path}")
        sys.exit(1)
    return count, channels


def diff_channel(channel_id, logged, bar=None):
    """Compare one channel's logged messages against Discord as it is now.

    Each live page is compared as it arrives and then dropped: all that is kept of the
    live range is which logged ids it still holds, and the messages whose content changed.
    """
    name = describe_channel(channel_id).name
    report = ChannelReport(channel_id=channel_id, name=name, logged_count=len(logged))

    first_id, last_id = min(logged), max(logged)
    live = {}  # logged id still on Discord -> its slim message if the content changed, else None
    # The highest id this walk can actually vouch for - anything above it was never read
    # and must not be called missing.
    covered_to = first_id - 1
    try:
        for page in iter_message_pages(channel_id, first_id - 1, until_id=last_id):
            for message in page:
                message_id = int(message["id"])
                if message_id in logged:
                    changed = logged[message_id]["content"] != message.get("content", "")
                    live[message_id] = slim(message) if changed else None
            covered_to = int(page[-1]["id"])
            if bar:
                bar(len(page))
        # The walk finished cleanly, so the whole requested window is accounted for - even
        # if the channel ran out of messages before reaching last_id.
        covered_to = last_id
    except DiscordAccessError as exc:
        report.note = f"no access ({exc}) - deleted channel or changed permissions"
    except DiscordApiError as exc:
        report.note = f"stopped early ({exc})"
    report.verified = not report.note

    unchecked = 0
    for message_id in sorted(logged):
        if message_id > covered_to:
            unchecked += 1  # never checked, so nothing can be concluded about it
        elif message_id not in live:
            report.missing.append(logged[message_id])
        else:
            report.present_count += 1
            if live[message_id]:
                report.edited.append((logged[message_id], live[message_id]))

    if unchecked:
        report.note = f"{report.note} - {unchecked} message(s) never checked".lstrip(" -")

    return report


def format_message(message, indent="    "):
    """One logged message, rendered for a human, timestamps in UTC."""
    stamp = timestamp_from_snowflake(message["id"]).strftime("%Y-%m-%d %H:%M:%S")
    author = message.get("author", {})
    username = author.get("username", "Unknown")
    author_id = author.get("id", "Unknown")

    lines = [f"{indent}[{stamp} UTC] {username} <{author_id}>"]
    content = message.get("content", "")
    for line in content.splitlines() or [""]:
        lines.append(f"{indent}  {line}")
    for attachment in message.get("attachments", []):
        lines.append(f"{indent}  [attachment] {attachment.get('url', '')}")
    return "\n".join(lines)


def build_report(reports, log_path, logged_total):
    """Assemble the whole human-readable report as a list of lines."""
    checked_at = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%d %H:%M:%S")
    all_ids = [int(m["id"]) for r in reports for m in r.missing] or None

    out = []
    out.append("=" * 78)
    out.append("Discord log diff")
    out.append(f"  Log file:   {log_path}")
    out.append(f"  Logged:     {logged_total:,} messages across {len(reports)} channel(s)")
    out.append(f"  Checked at: {checked_at} UTC")
    out.append("=" * 78)
    out.append("")

    for report in sorted(reports, key=lambda r: (-r.missing_count, r.name)):
        header = (
            f"#{report.name}  ({report.channel_id})\n"
            f"  logged {report.logged_count:,}"
            f"  ·  present {report.present_count:,}"
            f"  ·  missing {report.missing_count:,}"
        )
        if report.edited:
            header += f"  ·  edited {len(report.edited):,}"
        out.append(header)

        if not report.verified or report.note:
            out.append(f"  !! UNVERIFIED: {report.note}")

        if report.missing:
            out.append("")
            out.append("  MISSING:")
            for message in report.missing:
                out.append(format_message(message))
                out.append("")
        if report.edited:
            out.append("  EDITED:")
            for old, new in report.edited:
                stamp = timestamp_from_snowflake(old["id"]).strftime("%Y-%m-%d %H:%M:%S")
                author = old.get("author", {}).get("username", "Unknown")
                out.append(f"    [{stamp} UTC] {author}")
                out.append(f"      was: {old.get('content', '')}")
                out.append(f"      now: {new.get('content', '')}")
                out.append("")
        if not report.missing and not report.edited:
            out.append("  no changes")
        out.append("")

    total_missing = sum(r.missing_count for r in reports)
    total_present = sum(r.present_count for r in reports)
    total_edited = sum(len(r.edited) for r in reports)
    unverified = [r for r in reports if not r.verified]

    out.append("=" * 78)
    out.append("SUMMARY")
    out.append(f"  {logged_total:,} logged  ·  {total_present:,} still present")
    out.append(f"  {total_missing:,} MISSING  ·  {total_edited:,} edited")
    if unverified:
        out.append(f"  {len(unverified)} channel(s) could not be fully verified:")
        for report in unverified:
            out.append(f"    #{report.name} ({report.channel_id}): {report.note}")
        out.append("  Messages in unverified ranges are NOT counted as missing.")
    if all_ids:
        span_start = timestamp_from_snowflake(min(all_ids)).strftime("%Y-%m-%d %H:%M:%S")
        span_end = timestamp_from_snowflake(max(all_ids)).strftime("%Y-%m-%d %H:%M:%S")
        out.append(f"  Missing messages span {span_start} UTC -> {span_end} UTC")
    out.append("=" * 78)
    return out


@entry_point
def main():
    parser = argparse.ArgumentParser(
        description="Diff a JSONL Discord log against the guild as it is now, listing messages that have since disappeared."
    )
    parser.add_argument("logfile", type=Path, help="Path to a log: plain .jsonl or zstd .jsonl.zst")
    parser.add_argument("--output", type=Path, help="Also write the report to this file")
    args = parser.parse_args()

    if not args.logfile.is_file():
        logger.error(f"No such file: {args.logfile}")
        sys.exit(1)

    retriever.HTTPX_CLIENT = build_client(get_auth_token())

    logged_total, channels = load_logged(args.logfile)
    logger.info(f"Loaded {logged_total:,} messages across {len(channels)} channel(s)")

    reports = []
    with alive_bar(total=logged_total) as bar:
        for channel_id, logged in channels.items():
            reports.append(diff_channel(channel_id, logged, bar))

    lines = build_report(reports, args.logfile, logged_total)
    print("\n".join(lines))

    if args.output:
        args.output.write_text("\n".join(lines) + "\n", encoding="utf-8")
        logger.info(f"Report written to {args.output}")

    # Non-zero only when something is genuinely gone, so this is usable from a cron job.
    sys.exit(1 if any(r.missing for r in reports) else 0)


if __name__ == "__main__":
    main()
