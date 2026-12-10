"""Merge several logs of the same guild into one, keeping every message exactly once.

A guild scraped several times over the years leaves several logs, and they are not
copies of each other: channels get deleted, history gets purged, access gets lost. Each
old log can hold messages that no later one does, so the only complete record is all of
them together.

Messages are matched by id. When more than one log holds the same message, the copy from
the most recent scrape wins, because that is the one carrying later edits, reactions and
author fields. "Most recent" is judged by each log's newest message id, not by the order
the files are named in, so the result does not depend on how they were listed.

The one exception is an author who was suspended, or deleted their account, in between.
Discord then serves their old messages under a "Deleted User" placeholder, so the newer
copy has lost who wrote it. A copy that still names the real author always beats a
placeholder copy, however new the placeholder is.

Edits are not lost to "the newest copy wins". When copies of one message differ in what
an edit can change (text, embeds, attachments, poll - see versions.py), every earlier
distinct version goes to a companion file beside the output, `X.versions.jsonl.zst`,
oldest first. A re-fetch that only re-signed URLs or moved reaction counts is not a
version, so a re-scrape of a busy server does not fill it.

Lines are copied byte for byte, never re-serialised: logs written against different API
versions differ only in which optional fields are present, and the merged log keeps all
of them exactly as Discord sent them.

A guild's worth of history does not fit in memory, so this is an external sort: inputs
are cut into sorted runs on disk, then merged. Output is grouped by channel and ordered
by message id within each, and it is written to a temporary name and only moved into
place once complete, so an interrupted merge never leaves a half-log behind.
"""

import argparse
import contextlib
import heapq
import json
import os
import sys
import tempfile
from compression import zstd
from dataclasses import dataclass
from pathlib import Path

from alive_progress import alive_bar
from loguru import logger

from discord_message_retriever.cli import entry_point
from discord_message_retriever.logfile import ZSTD_SUFFIXES, LogWriter, detect_compression, iter_log_with_lines
from discord_message_retriever.topup import log_scope_id
from discord_message_retriever.versions import signature, versions_path

# Each spooled line is prefixed with a fixed-width key, so plain byte order is the order
# wanted: channel, then message, then which input and which line of it the copy came from.
# Snowflakes are below 2**64, which is 20 decimal digits.
ID_WIDTH = 20
INPUT_WIDTH = 3
LINE_WIDTH = 12
MESSAGE_KEY = 2 * ID_WIDTH
KEY_WIDTH = MESSAGE_KEY + INPUT_WIDTH + LINE_WIDTH
MAX_INPUTS = 10**INPUT_WIDTH

# How much raw text is sorted in memory before it is written out as one run.
DEFAULT_RUN_BYTES = 512 * 1024 * 1024

# Runs are scratch space: written once, read once. Speed matters more than ratio.
RUN_ZSTD_LEVEL = 1


@dataclass
class InputStats:
    """What one input log held, and how much of it made it into the merge."""

    path: Path
    read: int = 0
    kept: int = 0
    newest_id: int = 0
    rank: int = 0

    @property
    def superseded(self):
        return self.read - self.kept


@dataclass
class MergeResult:
    inputs: list
    written: int
    channels: int
    skipped: int
    protected: int = 0
    versions: int = 0
    versions_path: Path | None = None


def spool_key(channel_id, message_id, input_index, line_number):
    return f"{channel_id:0{ID_WIDTH}d}{message_id:0{ID_WIDTH}d}{input_index:0{INPUT_WIDTH}d}{line_number:0{LINE_WIDTH}d}".encode()


def write_run(lines, directory, number):
    """Sort `lines` and write them as one run file; returns its path."""
    lines.sort()
    path = os.path.join(directory, f"run{number:05d}.zst")
    with zstd.open(path, "wb", level=RUN_ZSTD_LEVEL) as fh:
        fh.writelines(lines)
    return path


def spool_inputs(inputs, directory, run_bytes):
    """Read every input once, cutting it into sorted runs. Returns (runs, stats, skipped)."""
    runs = []
    stats = []
    skipped = 0
    pending = []
    pending_bytes = 0
    for index, path in enumerate(inputs):
        stat = InputStats(path)
        stats.append(stat)
        logger.info(f"Reading {path.name}")
        for line_number, (message, raw) in enumerate(iter_log_with_lines(path)):
            try:
                channel_id = int(message["channel_id"])
            except TypeError, ValueError:
                skipped += 1
                continue
            message_id = int(message["id"])
            stat.read += 1
            stat.newest_id = max(stat.newest_id, message_id)
            line = spool_key(channel_id, message_id, index, line_number) + raw + b"\n"
            pending.append(line)
            pending_bytes += len(line)
            if pending_bytes >= run_bytes:
                runs.append(write_run(pending, directory, len(runs)))
                pending = []
                pending_bytes = 0
        logger.info(f"  {stat.read:,} message(s)")
    if pending:
        runs.append(write_run(pending, directory, len(runs)))
    return runs, stats, skipped


def rank_inputs(stats):
    """Rank inputs oldest scrape first, by the newest message each one holds.

    A later scrape always reaches further, so its newest id is higher. Ties keep the order
    the inputs were given in.
    """
    for rank, stat in enumerate(sorted(stats, key=lambda s: s.newest_id)):
        stat.rank = rank


def is_placeholder_author(author):
    """True if `author` is the stand-in Discord shows for a suspended or deleted account.

    Current accounts become username "deleted_user_<hex>"; accounts from before the 2023
    username change became "Deleted User" with discriminator 0000. Discriminator 0000 alone
    is not enough: webhook authors carry it too.
    """
    if not isinstance(author, dict):
        return False
    username = author.get("username") or ""
    return username.startswith("deleted_user_") or username == "Deleted User"


def has_placeholder_author(spooled):
    try:
        message = json.loads(spooled[KEY_WIDTH:])
    except ValueError:
        return False
    return is_placeholder_author(message.get("author"))


def choose_copy(copies, order_of):
    """Pick the one copy of a message to keep. Returns (line, protected).

    The newest copy wins unless its author has become a placeholder while an older copy
    still names the real one; then the newest such older copy wins instead. Only messages
    held more than once are ever parsed, so this costs nothing for the rest.
    """
    newest = max(copies, key=order_of)
    if len(copies) == 1 or not has_placeholder_author(newest):
        return newest, False
    named = [line for line in copies if not has_placeholder_author(line)]
    if not named:
        return newest, False
    return max(named, key=order_of), True


class LazyWriter:
    """A LogWriter that only creates its file when the first line arrives."""

    def __init__(self, path):
        self.path, self._writer, self.lines = path, None, 0

    def write_line(self, line):
        if self._writer is None:
            self._writer = LogWriter(self.path)
        self._writer.write_line(line)
        self.lines += 1

    def close(self):
        if self._writer is not None:
            self._writer.close()


def write_versions(copies, kept, order_of, versions):
    """Write each copy of one message that is a different version from `kept`, oldest first."""

    def parse(line):
        return json.loads(line[KEY_WIDTH:])

    seen = {signature(parse(kept))}
    written = 0
    for line in sorted(copies, key=order_of):
        if line is kept:
            continue
        version = signature(parse(line))
        if version not in seen:
            seen.add(version)
            versions.write_line(line[KEY_WIDTH:].rstrip(b"\r\n").decode("utf-8"))
            written += 1
    return written


def merge_runs(runs, stats, writer, total, versions=None):
    """Merge the sorted runs into `writer`, one copy per message. Returns (written, channels, protected, versions)."""
    written = 0
    protected = 0
    version_count = 0
    channels = set()
    group = []

    def order_of(line):
        index = int(line[MESSAGE_KEY : MESSAGE_KEY + INPUT_WIDTH])
        return stats[index].rank, int(line[MESSAGE_KEY + INPUT_WIDTH : KEY_WIDTH])

    def emit():
        nonlocal written, protected, version_count
        line, kept_older = choose_copy(group, order_of)
        protected += kept_older
        stats[int(line[MESSAGE_KEY : MESSAGE_KEY + INPUT_WIDTH])].kept += 1
        channels.add(line[:ID_WIDTH])
        writer.write_line(line[KEY_WIDTH:].rstrip(b"\r\n").decode("utf-8"))
        written += 1
        if versions is not None and len(group) > 1:
            version_count += write_versions(group, line, order_of, versions)

    with contextlib.ExitStack() as stack:
        readers = [stack.enter_context(zstd.open(run, "rb")) for run in runs]
        with alive_bar(total=total, title="Merging") as bar:
            for line in heapq.merge(*readers):
                bar()
                if group and line[:MESSAGE_KEY] != group[0][:MESSAGE_KEY]:
                    emit()
                    group = []
                group.append(line)
            if group:
                emit()
    return written, len(channels), protected, version_count


def partial_path(output):
    """Where the merge is written until it is complete. Keeps the output's compression."""
    suffix = ".partial.zst" if output.name.lower().endswith(ZSTD_SUFFIXES) else ".partial"
    return output.with_name(output.name + suffix)


def merge_logs(inputs, output, tmp_dir=None, run_bytes=DEFAULT_RUN_BYTES):
    """Merge `inputs` into a new log at `output`. The inputs are never modified."""
    partial = partial_path(output)
    versions_final = versions_path(output)
    versions = LazyWriter(partial_path(versions_final))
    with tempfile.TemporaryDirectory(prefix="discord-log-merge-", dir=tmp_dir) as directory:
        runs, stats, skipped = spool_inputs(inputs, directory, run_bytes)
        total = sum(stat.read for stat in stats)
        if not total:
            logger.error("None of the inputs held a usable message")
            sys.exit(1)
        rank_inputs(stats)
        logger.info(f"Merging {total:,} message(s) from {len(runs)} sorted run(s)")
        try:
            try:
                with LogWriter(partial) as writer:
                    written, channels, protected, version_count = merge_runs(runs, stats, writer, total, versions)
            finally:
                versions.close()
        except BaseException:
            for leftover in (partial, versions.path):
                with contextlib.suppress(FileNotFoundError):
                    os.remove(leftover)
            raise
    os.replace(partial, output)
    if version_count:
        os.replace(versions.path, versions_final)
    return MergeResult(stats, written, channels, skipped, protected, version_count, versions_final if version_count else None)


def check_arguments(inputs, output):
    """Refuse anything that could lose data or mix guilds, before any work is done."""
    for path in inputs:
        if not path.is_file():
            sys.exit(f"No such file: {path}")
        compression = detect_compression(path)
        if compression not in (None, "zstd"):
            sys.exit(
                f"{path} is a {compression} archive, not a log. Extract the .jsonl inside it first "
                "(a 7-Zip archive made with zstd needs 7-Zip-zstd or py7zr; stock 7-Zip cannot read it)."
            )
    if len(inputs) > MAX_INPUTS:
        sys.exit(f"At most {MAX_INPUTS - 1} inputs can be merged at once")
    if len({path.resolve() for path in inputs}) != len(inputs):
        sys.exit("The same log is listed more than once")
    if not output.parent.is_dir():
        sys.exit(f"No such folder for the output: {output.parent}")
    for taken in (output, partial_path(output), versions_path(output), partial_path(versions_path(output))):
        if taken.exists():
            sys.exit(f"{taken} already exists; the merge only ever writes new files")

    scopes = {log_scope_id(path) for path in inputs} - {None}
    if len(scopes) > 1:
        sys.exit(f"The inputs were taken from different guilds or channels: {', '.join(sorted(scopes))}")
    output_scope = log_scope_id(output)
    if scopes and output_scope is None:
        logger.warning(
            f"{output.name} is not named discord_log_<id>_...; a top-up reads the guild from that name, "
            f"so consider discord_log_{next(iter(scopes))}_<name>_<date>.jsonl.zst"
        )
    elif scopes and output_scope not in scopes:
        sys.exit(f"{output.name} names {output_scope}, but the inputs are from {next(iter(scopes))}")


def report(result, output):
    width = max(len(stat.path.name) for stat in result.inputs)
    lines = [f"Merged into {output}", ""]
    lines.append(f"{'input':<{width}}  {'read':>11}  {'kept':>11}  {'superseded':>11}")
    for stat in sorted(result.inputs, key=lambda s: s.rank):
        lines.append(f"{stat.path.name:<{width}}  {stat.read:>11,}  {stat.kept:>11,}  {stat.superseded:>11,}")
    lines.append("")
    lines.append(f"{result.written:,} unique message(s) across {result.channels} channel(s)")
    if result.skipped:
        lines.append(f"{result.skipped:,} line(s) skipped: their channel_id was not a number")
    if result.protected:
        lines.append(
            f"{result.protected:,} message(s) kept an older copy: the newer scrape showed a suspended or "
            "deleted account's placeholder instead of the real author"
        )
    if result.versions:
        lines.append(f"{result.versions:,} earlier version(s) of edited messages kept in {result.versions_path}")
    lines.append("'superseded' counts copies replaced by a newer scrape of the same message.")
    return lines


@entry_point
def main():
    parser = argparse.ArgumentParser(
        description="Merge several JSONL logs of one guild into a single new log, keeping each message once "
        "(the copy from the most recent scrape wins)."
    )
    parser.add_argument("output", type=Path, help="The merged log to create; .jsonl.zst for zstd, .jsonl for plain text")
    parser.add_argument("inputs", type=Path, nargs="+", help="Logs to merge: plain .jsonl or zstd .jsonl.zst, in any order")
    parser.add_argument(
        "--tmp-dir",
        type=Path,
        help="Where the sorted runs go while merging (default: the system temp folder). "
        "Needs roughly the inputs' uncompressed size divided by ten.",
    )
    parser.add_argument(
        "--run-mb",
        type=int,
        default=DEFAULT_RUN_BYTES // (1024 * 1024),
        help="Text sorted in memory per run, in MiB (default: %(default)s)",
    )
    args = parser.parse_args()

    check_arguments(args.inputs, args.output)
    result = merge_logs(args.inputs, args.output, tmp_dir=args.tmp_dir, run_bytes=args.run_mb * 1024 * 1024)
    print("\n".join(report(result, args.output)))


if __name__ == "__main__":
    main()
