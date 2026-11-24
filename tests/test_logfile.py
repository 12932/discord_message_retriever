"""Reading and writing logs as plain JSONL or zstd frames, and repairing a torn zstd tail."""

import json
from compression import zstd

import pytest

from discord_message_retriever import logfile

from .conftest import message, read_log_text


def lines_for(ids):
    return [json.dumps(message(i)) for i in ids]


def write_zstd(path, lines, frame_lines=10):
    with logfile.open_log_writer(path, frame_lines=frame_lines) as writer:
        for line in lines:
            writer.write_line(line)
    return path


def ids_in(path):
    return [int(m["id"]) for m in logfile.iter_log(path)]


def frame_count(path):
    data = path.read_bytes()
    return len(logfile.frame_spans(memoryview(data)))


# --- reading --------------------------------------------------------------------------


def test_plain_jsonl_reads_exactly_as_before(tmp_path):
    path = tmp_path / "log.jsonl"
    path.write_text("\n".join(lines_for(range(5))) + "\n")
    assert ids_in(path) == list(range(5))


def test_zstd_log_of_many_frames_reads_back_in_full(tmp_path):
    path = write_zstd(tmp_path / "log.jsonl.zst", lines_for(range(95)))
    assert frame_count(path) == 10, "95 lines at 10 per frame is ten frames"
    assert ids_in(path) == list(range(95))


@pytest.mark.parametrize("name", ["log.jsonl.zstd", "log.jsonl", "log.jsonl.zst"])
def test_zstd_is_recognised_by_its_bytes_not_its_name(tmp_path, name):
    """7-Zip-made `.zst` archives, `.zstd` names, even a misnamed `.jsonl`, all read."""
    path = tmp_path / name
    path.write_bytes(zstd.compress(("\n".join(lines_for(range(3))) + "\n").encode()))
    assert ids_in(path) == [0, 1, 2]


def tear(path, nbytes=5):
    with path.open("rb+") as fh:
        fh.truncate(path.stat().st_size - nbytes)
    return path


def test_a_torn_final_frame_keeps_every_message_before_it(tmp_path, captured_logs):
    path = tear(write_zstd(tmp_path / "log.jsonl.zst", lines_for(range(30))))

    ids = ids_in(path)
    assert ids == list(range(len(ids))), "what is kept is an unbroken prefix"
    assert len(ids) >= 20, "the first two frames are intact"
    assert any("incomplete zstd frame" in line for line in captured_logs)


def test_a_torn_single_frame_archive_keeps_what_it_still_decodes(tmp_path):
    """7-Zip writes a whole log as one frame: a tear must not cost the whole log."""
    path = tear(write_zstd(tmp_path / "log.jsonl.zst", lines_for(range(5000)), frame_lines=10_000))
    assert frame_count(path) == 0, "the only frame is incomplete"
    assert len(ids_in(path)) > 4000


def test_lines_read_through_a_torn_frame_too(tmp_path):
    path = tear(write_zstd(tmp_path / "log.jsonl.zst", lines_for(range(30))))
    assert len(list(logfile.iter_lines(path))) >= 20


@pytest.mark.parametrize("magic", [b"\x37\x7a\xbc\xaf\x27\x1c", b"\x1f\x8b\x08", b"PK\x03\x04"])
def test_archives_that_cannot_be_streamed_are_still_rejected(tmp_path, magic):
    path = tmp_path / "log.bin"
    path.write_bytes(magic + b"whatever")
    with pytest.raises(SystemExit):
        list(logfile.iter_log(path))


# --- writing --------------------------------------------------------------------------


def test_plain_name_writes_plain_text(tmp_path):
    path = tmp_path / "log.jsonl"
    with logfile.open_log_writer(path) as writer:
        writer.write_line("a")
        writer.write_line("b")
    assert path.read_text() == "a\nb\n"


def test_appending_to_a_zstd_log_adds_frames_after_the_existing_ones(tmp_path):
    path = write_zstd(tmp_path / "log.jsonl.zst", lines_for(range(10)))
    before = path.read_bytes()
    write_zstd(path, lines_for(range(10, 15)))

    assert path.read_bytes().startswith(before)
    assert ids_in(path) == list(range(15))


def test_an_existing_log_keeps_its_format_whatever_its_name(tmp_path):
    """A plain log named .zst stays plain; a zstd log named .jsonl stays zstd."""
    plain = tmp_path / "plain.jsonl.zst"
    plain.write_text("x\n")
    with logfile.open_log_writer(plain) as writer:
        writer.write_line("y")
    assert plain.read_text() == "x\ny\n"

    packed = tmp_path / "packed.jsonl"
    packed.write_bytes(zstd.compress(b"x\n"))
    with logfile.open_log_writer(packed) as writer:
        writer.write_line("y")
    assert read_log_text(packed) == "x\ny\n"


def test_frames_also_close_on_size(tmp_path):
    path = tmp_path / "log.jsonl.zst"
    with logfile.open_log_writer(path, frame_lines=10_000, frame_bytes=200) as writer:
        for line in lines_for(range(20)):
            writer.write_line(line)
    assert frame_count(path) > 1


# --- repairing before an append -------------------------------------------------------


def test_repair_leaves_a_clean_log_byte_identical(tmp_path):
    path = write_zstd(tmp_path / "log.jsonl.zst", lines_for(range(25)))
    before = path.read_bytes()
    logfile.ensure_trailing_newline(path)
    logfile.ensure_trailing_newline(path)
    assert path.read_bytes() == before


@pytest.mark.parametrize(("count", "frame_lines"), [(30, 10), (5000, 10_000)])
def test_repair_keeps_what_the_reader_kept_and_an_append_stays_readable(tmp_path, count, frame_lines):
    """The repair and the reader must agree on a torn log: a top-up takes its high-water
    marks from the reader, so anything the repair kept beyond them would be fetched twice,
    and anything it dropped below them would be lost."""
    path = tear(write_zstd(tmp_path / "log.jsonl.zst", lines_for(range(count)), frame_lines=frame_lines))
    read_before = ids_in(path)

    logfile.ensure_trailing_newline(path)
    assert sum(end - start for start, end in logfile.frame_spans(memoryview(path.read_bytes()))) == path.stat().st_size
    assert ids_in(path) == read_before, "the repair must keep exactly what the reader saw"

    write_zstd(path, lines_for(range(100_000, 100_003)))
    assert ids_in(path) == [*read_before, 100_000, 100_001, 100_002], "the new messages must be reachable"

    repaired = path.read_bytes()
    logfile.ensure_trailing_newline(path)
    assert path.read_bytes() == repaired, "a repaired log needs no second repair"


def test_repair_leaves_no_temporary_file_behind(tmp_path):
    path = tear(write_zstd(tmp_path / "log.jsonl.zst", lines_for(range(30))))
    logfile.ensure_trailing_newline(path)
    assert sorted(p.name for p in tmp_path.iterdir()) == ["log.jsonl.zst"]


def test_repair_ends_a_frame_that_stops_mid_line(tmp_path):
    """The zstd form of the plain-text one-byte repair: the fragment becomes one junk line."""
    path = tmp_path / "log.jsonl.zst"
    whole = "\n".join(lines_for(range(3))) + "\n"
    path.write_bytes(zstd.compress(whole.encode()) + zstd.compress(b'{"id": "4", "chan'))

    logfile.ensure_trailing_newline(path)
    after_first = path.read_bytes()
    logfile.ensure_trailing_newline(path)
    assert path.read_bytes() == after_first, "a second repair changes nothing"

    write_zstd(path, lines_for(range(10, 12)))
    assert ids_in(path) == [0, 1, 2, 10, 11]


def test_repair_of_a_lone_torn_frame_empties_the_file(tmp_path):
    path = tmp_path / "log.jsonl.zst"
    path.write_bytes(zstd.compress(("\n".join(lines_for(range(3))) + "\n").encode())[:-4])
    logfile.ensure_trailing_newline(path)
    assert path.read_bytes() == b""


def test_repair_skips_past_skippable_frames(tmp_path):
    """A skippable frame holds no text, so the newline check looks at the frame before it."""
    path = tmp_path / "log.jsonl.zst"
    skippable = (0x184D2A50).to_bytes(4, "little") + (3).to_bytes(4, "little") + b"abc"
    path.write_bytes(zstd.compress(b'{"id": "1", "channel_id": "100"}') + skippable)

    logfile.ensure_trailing_newline(path)
    assert read_log_text(path) == '{"id": "1", "channel_id": "100"}\n'


def test_plain_repair_is_unchanged(tmp_path):
    path = tmp_path / "log.jsonl"
    path.write_text("a\nb")
    logfile.ensure_trailing_newline(path)
    assert path.read_text() == "a\nb\n"
