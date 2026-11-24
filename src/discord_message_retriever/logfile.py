"""Reading and writing the JSONL logs produced by discord-message-retriever.

Shared by the differ and the top-up tool: both need to know what a log already contains
before they can say anything useful about what Discord has now.

A log is either plain JSONL or zstd-compressed JSONL (`.jsonl.zst`). Readers tell them
apart by magic bytes, never by name, so hand-made 7-Zip `.zst` archives and `.zstd`
names read just the same. A zstd log is a run of independent frames: the writer closes
one every FRAME_LINES lines or FRAME_BYTES bytes, so a killed run loses at most the frame
it was in, and appending to a log simply adds frames after the existing ones.
"""

import contextlib
import json
import mmap
import os
import sys
from compression import zstd

from loguru import logger

ZSTD_LEVEL = 3
ZSTD_SUFFIXES = (".zst", ".zstd")

# How much the writer puts in one zstd frame before closing it. Small enough that a hard
# kill costs little; large enough that the ratio is barely touched (frames compress
# independently, so each one starts without the previous one's history).
FRAME_LINES = 1000
FRAME_BYTES = 4 * 1024 * 1024

# How much is decoded (and read) at a time when streaming a zstd log.
DECODE_CHUNK = 1024 * 1024

# Magic bytes for the archive formats these logs tend to be kept in. zstd is read
# directly; the others give a useful message instead of a wall of JSON decode errors.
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


def is_zstd_name(path):
    """Whether `path`'s name says it should hold zstd-compressed JSONL."""
    return os.fspath(path).lower().endswith(ZSTD_SUFFIXES)


def open_log(path, binary=False):
    """Open a log for reading, decompressing on the fly if it is zstd.

    Decided by the file's magic bytes, not its name. Other archive formats cannot be
    streamed here, so they stop the run with a message saying what to do instead.
    """
    compression = detect_compression(path)
    if compression == "zstd":
        return zstd.open(path, "rb") if binary else zstd.open(path, "rt", encoding="utf-8")
    if compression:
        logger.error(f"{path} looks like a {compression} archive, not JSONL. Decompress it first and point at the extracted .jsonl file.")
        sys.exit(1)
    return open(path, "rb") if binary else open(path, encoding="utf-8")  # noqa: SIM115 - the caller closes it


def holds_zstd(path):
    """Whether writes to `path` should be zstd. An existing log keeps its own format."""
    try:
        if os.path.getsize(path) > 0:
            return detect_compression(path) == "zstd"
    except FileNotFoundError:
        pass
    return is_zstd_name(path)


class LogWriter:
    """Appends lines to a log, as plain text or as zstd frames.

    For zstd, a frame is closed every `frame_lines` lines or `frame_bytes` bytes, so an
    interrupted run leaves every earlier frame intact and readable. A frame's lines reach
    the disk when it is closed, which bounds what a hard kill can cost.
    """

    def __init__(self, path, frame_lines=FRAME_LINES, frame_bytes=FRAME_BYTES):
        self.path = path
        self.compressed = holds_zstd(path)
        self._frame_lines = frame_lines
        self._frame_bytes = frame_bytes
        self._lines = 0
        self._bytes = 0
        if self.compressed:
            self._handle = zstd.ZstdFile(path, "a", level=ZSTD_LEVEL)
        else:
            self._handle = open(path, "a", encoding="utf-8")  # noqa: SIM115 - closed in close()

    def write_line(self, line):
        if not self.compressed:
            self._handle.write(f"{line}\n")
            return
        data = f"{line}\n".encode()
        self._handle.write(data)
        self._lines += 1
        self._bytes += len(data)
        if self._lines >= self._frame_lines or self._bytes >= self._frame_bytes:
            self._handle.flush(zstd.ZstdFile.FLUSH_FRAME)
            self._lines = self._bytes = 0

    def close(self):
        self._handle.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        self.close()


def open_log_writer(path, **kwargs):
    """A LogWriter for `path`: zstd if the file already is, or if it is new and named so."""
    return LogWriter(path, **kwargs)


def ensure_trailing_newline(path):
    """Terminate `path`'s final line if an interrupted writer left it unfinished.

    Appending to a log whose last line was cut off mid-write would glue the first new
    message onto the fragment, corrupting both. One byte of lookback prevents it; a zstd
    log has no readable last byte, so it goes through repair_zstd_tail instead.
    """
    if detect_compression(path) == "zstd":
        repair_zstd_tail(path)
        return
    with open(path, "rb+") as fh:
        fh.seek(0, os.SEEK_END)
        if fh.tell() == 0:
            return
        fh.seek(-1, os.SEEK_END)
        if fh.read(1) != b"\n":
            fh.write(b"\n")


def frame_spans(buffer):
    """(start, end) of each complete zstd frame from the start of `buffer`, up to the first that is not."""
    spans = []
    offset = 0
    while offset < len(buffer):
        try:
            size = zstd.get_frame_size(buffer[offset:])
        except zstd.ZstdError:
            break
        spans.append((offset, offset + size))
        offset += size
    return spans


class TornFrameError(Exception):
    """A zstd stream stopped part way through a frame - the signature of an interrupted run."""


def decode_frames(read, chunk=DECODE_CHUNK):
    """Yield what a run of zstd frames decodes to, pulling input through `read(n)`.

    Streams, so memory stays flat however large a frame is. At a tear - input ending
    inside a frame, or bytes that are not a frame at all - everything decodable before
    it has already been yielded, and TornFrameError is raised. The reader and the repair
    both decode through here, so a top-up's view of a torn log (its high-water marks) is
    exactly what the repair keeps.
    """
    decompressor = None
    while True:
        if decompressor is None or decompressor.eof:
            data = decompressor.unused_data if decompressor is not None else b""
            decompressor = zstd.ZstdDecompressor()
            if not data:
                data = read(chunk)
                if not data:
                    return
        elif decompressor.needs_input:
            data = read(chunk)
            if not data:
                raise TornFrameError("the final zstd frame is incomplete")
        else:
            data = b""
        try:
            out = decompressor.decompress(data, max_length=chunk)
        except zstd.ZstdError as exc:
            raise TornFrameError(str(exc)) from exc
        if out:
            yield out


def view_reader(view):
    """A read(n) over a memoryview, for decode_frames, without copying the view."""
    position = 0

    def read(n):
        nonlocal position
        data = view[position : position + n]
        position += len(data)
        return data

    return read


def last_decoded_byte(frame):
    """The final byte a complete `frame` decompresses to, or None if it holds nothing."""
    last = None
    for out in decode_frames(view_reader(frame)):
        last = out[-1:]
    return last


def salvage_torn_frame(torn, out):
    """Re-compress what an incomplete frame still decodes to as one complete frame on `out`.

    A torn frame is not worthless: the decoder yields everything up to the tear, and a
    7-Zip-made archive is often one frame holding the whole log, so discarding it could
    mean discarding every message. The salvaged text is ended with a newline, so a line
    cut off by the tear becomes one skipped junk line. Returns the bytes salvaged.
    """
    compressor = zstd.ZstdCompressor(level=ZSTD_LEVEL)
    salvaged = 0
    last = None
    with contextlib.suppress(TornFrameError):
        for decoded in decode_frames(view_reader(torn)):
            out.write(compressor.compress(decoded))
            salvaged += len(decoded)
            last = decoded[-1:]
    if salvaged:
        out.write(compressor.compress(b"" if last == b"\n" else b"\n", mode=zstd.ZstdCompressor.FLUSH_FRAME))
    return salvaged


def repair_zstd_tail(path):
    """Make a zstd log safe to append to. Idempotent: a clean log is left byte-identical.

    Two things can be wrong after an interrupted run. A torn final frame has to go,
    because a decoder cannot resynchronise past it: anything appended after it would be
    unreadable. What it still decodes to is kept, re-compressed as a complete frame, and
    the repaired file replaces the original atomically, so no readable message is lost.
    And if the last complete frame ends mid-line, a one-byte frame holding just a newline
    goes after it, so the fragment becomes one skipped junk line rather than being glued
    to the first new message - exactly the plain-text recovery.
    """
    size = os.path.getsize(path)
    if size == 0:
        return
    repaired = f"{path}.repair"
    salvaged = None
    last = None
    with open(path, "rb") as fh, mmap.mmap(fh.fileno(), 0, access=mmap.ACCESS_READ) as mapped:
        view = memoryview(mapped)
        try:
            spans = frame_spans(view)
            complete = spans[-1][1] if spans else 0
            if complete < size:
                with open(repaired, "wb") as out:
                    out.write(view[:complete])
                    salvaged = salvage_torn_frame(view[complete:], out)
            if not salvaged:
                for start, end in reversed(spans):
                    last = last_decoded_byte(view[start:end])
                    if last is not None:
                        break
        finally:
            view.release()

    # After the with: Windows will not replace a file that is still mapped.
    if salvaged is not None:
        os.replace(repaired, path)
        logger.warning(
            f"{path} ended in an incomplete zstd frame (interrupted run?); replaced its last {size - complete} byte(s) "
            f"with a complete frame holding the {salvaged} byte(s) of text they still decoded to"
        )
    if last is not None and last != b"\n":
        with open(path, "ab") as fh:
            fh.write(zstd.compress(b"\n", level=ZSTD_LEVEL))


def iter_lines(path):
    """Stream a log's lines as bytes, plain or zstd, each with its newline if it had one.

    A torn final zstd frame ends the stream with a warning, after every line decodable
    before the tear - including the cut-off line, which is left for the caller to skip.
    """
    compression = detect_compression(path)
    if compression != "zstd":
        with open_log(path, binary=True) as fh:
            yield from fh
        return

    with open(path, "rb") as fh:
        rest = b""
        try:
            for decoded in decode_frames(fh.read):
                lines = (rest + decoded).split(b"\n")
                rest = lines.pop()
                for line in lines:
                    yield line + b"\n"
        except TornFrameError as exc:
            logger.warning(f"{path} ends in an incomplete zstd frame (interrupted run?); read everything before it: {exc}")
        if rest:
            yield rest


def iter_log(path):
    """Stream message dicts from a JSONL log, plain or zstd, skipping unparseable lines.

    The streaming counterpart of load_log, for tools that do not need the whole log in
    memory at once - a 1 GB log otherwise becomes several GB of parsed dicts. Same
    tolerances: zstd is decompressed on the fly (other archives are rejected up front),
    junk lines are skipped, and a torn final zstd frame ends the read early, because a
    log cut off by an interrupted run is still perfectly usable, and dropping the line
    the tear went through is the right recovery.

    A yielded message is guaranteed to be a dict whose "id" parses as an int and which
    carries a "channel_id" - every consumer sorts or keys on those, and one malformed
    line must cost that line, not the run.
    """
    skipped = 0
    for line_number, line in enumerate(iter_lines(path), start=1):
        line = line.strip()
        if not line:
            continue
        try:
            message = json.loads(line)
        except ValueError:  # JSONDecodeError, or bytes that are not UTF-8
            skipped += 1
            if skipped <= 3:
                logger.warning(f"Skipping unparseable line {line_number}")
            continue
        if not isinstance(message, dict) or "channel_id" not in message:
            skipped += 1
            continue
        try:
            int(message["id"])
        except KeyError, TypeError, ValueError:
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
