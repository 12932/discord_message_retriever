"""Reading JSONL logs produced by discord-message-retriever.

Shared by the differ and the top-up tool: both need to know what a log already contains
before they can say anything useful about what Discord has now.
"""

import json
import os
import sys

from loguru import logger

# Magic bytes for the archive formats these logs tend to be kept in, so a compressed
# file gives a useful message instead of a wall of JSON decode errors.
COMPRESSED_MAGIC = {
    b"\x28\xb5\x2f\xfd": "zstd",
    b"\x37\x7a\xbc\xaf": "7-Zip",
    b"\x1f\x8b": "gzip",
    b"PK\x03\x04": "zip",
}


def detect_compression(path):
    """Name of the archive format `path` is in, or None if it looks like plain text."""
    with open(path, "rb") as fh:
        head = fh.read(4)
    for magic, name in COMPRESSED_MAGIC.items():
        if head.startswith(magic):
            return name
    return None


def ensure_trailing_newline(path):
    """Terminate `path`'s final line if an interrupted writer left it unfinished.

    Appending to a log whose last line was cut off mid-write would glue the first new
    message onto the fragment, corrupting both. One byte of lookback prevents it.
    """
    with open(path, "rb+") as fh:
        fh.seek(0, os.SEEK_END)
        if fh.tell() == 0:
            return
        fh.seek(-1, os.SEEK_END)
        if fh.read(1) != b"\n":
            fh.write(b"\n")


def iter_log(path):
    """Stream message dicts from a JSONL log, skipping unparseable lines.

    The streaming counterpart of load_log, for tools that do not need the whole log in
    memory at once - a 1 GB log otherwise becomes several GB of parsed dicts. Same
    tolerances: compressed files are rejected up front, and junk lines are skipped,
    because a log whose final line was cut off by an interrupted run is still perfectly
    usable, and dropping that one line is the right recovery.

    A yielded message is guaranteed to be a dict whose "id" parses as an int and which
    carries a "channel_id" - every consumer sorts or keys on those, and one malformed
    line must cost that line, not the run.
    """
    compression = detect_compression(path)
    if compression:
        logger.error(
            f"{path} looks like a {compression} archive, not plain JSONL. "
            "Decompress it first and point at the extracted .jsonl file."
        )
        sys.exit(1)

    skipped = 0
    with open(path, encoding="utf-8") as fh:
        for line_number, line in enumerate(fh, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                message = json.loads(line)
            except json.JSONDecodeError:
                skipped += 1
                if skipped <= 3:
                    logger.warning(f"Skipping unparseable line {line_number}")
                continue
            if not isinstance(message, dict) or "channel_id" not in message:
                skipped += 1
                continue
            try:
                int(message["id"])
            except (KeyError, TypeError, ValueError):
                skipped += 1
                continue
            yield message

    if skipped:
        logger.warning(f"Skipped {skipped} line(s) that were not usable Discord messages")


def load_log(path):
    """Parse a JSONL log into a list of message dicts, skipping unparseable lines.

    For tools that genuinely need every message in hand, like the differ. Anything that
    only needs a summary of the log should stream it instead - see scan_log.
    """
    messages = list(iter_log(path))
    if not messages:
        logger.error(f"No usable messages found in {path}")
        sys.exit(1)
    return messages


def scan_log(path):
    """(message_count, latest_by_channel) from one streaming pass over the log.

    All a top-up needs from its log is each channel's high-water mark; materialising a
    1 GB file to learn a handful of integers is what this replaces.
    """
    count = 0
    latest = {}
    for message in iter_log(path):
        count += 1
        channel_id = message["channel_id"]
        message_id = int(message["id"])
        if message_id > latest.get(channel_id, 0):
            latest[channel_id] = message_id

    if not count:
        logger.error(f"No usable messages found in {path}")
        sys.exit(1)
    return count, latest


def group_by_channel(messages):
    """Map channel id -> {message id (int) -> message}, newest-wins on duplicates."""
    channels = {}
    for message in messages:
        channels.setdefault(message["channel_id"], {})[int(message["id"])] = message
    return channels


def latest_by_channel(messages):
    """Map channel id -> highest message id already logged, as an int."""
    latest = {}
    for message in messages:
        channel_id = message["channel_id"]
        message_id = int(message["id"])
        if message_id > latest.get(channel_id, 0):
            latest[channel_id] = message_id
    return latest
