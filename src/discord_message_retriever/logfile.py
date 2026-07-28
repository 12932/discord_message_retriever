"""Reading JSONL logs produced by discord-message-retriever.

Shared by the differ and the top-up tool: both need to know what a log already contains
before they can say anything useful about what Discord has now.
"""

import json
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


def load_log(path):
    """Parse a JSONL log into a list of message dicts, skipping unparseable lines.

    Tolerating junk matters: a log whose final line was cut off by an interrupted run is
    still perfectly usable, and dropping that one line is the right recovery.
    """
    compression = detect_compression(path)
    if compression:
        logger.error(
            f"{path} looks like a {compression} archive, not plain JSONL. "
            "Decompress it first and point at the extracted .jsonl file."
        )
        sys.exit(1)

    messages = []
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
            if "id" in message and "channel_id" in message:
                messages.append(message)
            else:
                skipped += 1

    if skipped:
        logger.warning(f"Skipped {skipped} line(s) that were not usable Discord messages")
    if not messages:
        logger.error(f"No usable messages found in {path}")
        sys.exit(1)

    return messages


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
