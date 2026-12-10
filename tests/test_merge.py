"""Merging logs: every message once, the newest scrape's copy, nothing lost or invented."""

import json
import sys

import pytest

from discord_message_retriever import logfile, merge

from .conftest import message

GUILD = "600000000000000006"


def write_log(path, messages):
    """Write `messages` (dicts or raw strings) as a plain or zstd log, chosen by name."""
    with logfile.LogWriter(path, frame_lines=3) as writer:
        for item in messages:
            writer.write_line(item if isinstance(item, str) else json.dumps(item))
    return path


def log_path(tmp_path, label, suffix=".jsonl.zst"):
    return tmp_path / f"discord_log_{GUILD}_{label}_2026-01-01_00_00_00{suffix}"


def merged(tmp_path, *inputs, run_bytes=merge.DEFAULT_RUN_BYTES):
    output = log_path(tmp_path, "merged")
    result = merge.merge_logs(list(inputs), output, tmp_dir=tmp_path, run_bytes=run_bytes)
    return output, result, list(logfile.iter_log(output))


def test_every_message_is_kept_exactly_once(tmp_path):
    old = write_log(log_path(tmp_path, "old"), [message(i) for i in range(1, 6)])
    new = write_log(log_path(tmp_path, "new"), [message(i) for i in range(4, 10)])
    _, result, messages = merged(tmp_path, old, new)
    assert sorted(int(m["id"]) for m in messages) == list(range(1, 10))
    assert result.written == 9


@pytest.mark.parametrize("order", ["old-first", "new-first"])
def test_the_newest_scrape_wins_whatever_order_the_inputs_are_given_in(tmp_path, order):
    """Edits only ever happen after the first scrape, so the later copy is the truer one."""
    old = write_log(log_path(tmp_path, "old"), [message(5, content="original"), message(6)])
    new = write_log(log_path(tmp_path, "new"), [message(5, content="edited"), message(7)])
    inputs = (old, new) if order == "old-first" else (new, old)
    _, result, messages = merged(tmp_path, *inputs)
    assert {m["id"]: m["content"] for m in messages}["5"] == "edited"
    by_name = {s.path: s for s in result.inputs}
    assert (by_name[old].kept, by_name[old].superseded) == (1, 1)
    assert (by_name[new].kept, by_name[new].superseded) == (2, 0)


@pytest.mark.parametrize("placeholder", ["deleted_user_3f9a1c2b7e40", "Deleted User"])
@pytest.mark.parametrize("order", ["old-first", "new-first"])
def test_a_suspended_authors_placeholder_never_replaces_the_real_author(tmp_path, placeholder, order):
    """Once an account is suspended or deleted, Discord shows its messages as "Deleted User".
    The older scrape is then the only record of who wrote them."""
    real = message(5, content="before", username="xeo")
    old = write_log(log_path(tmp_path, "old"), [real, message(6)])
    new = write_log(log_path(tmp_path, "new"), [message(5, content="before", username=placeholder), message(7)])
    inputs = (old, new) if order == "old-first" else (new, old)
    _, result, messages = merged(tmp_path, *inputs)
    assert {m["id"]: m["author"]["username"] for m in messages} == {"5": "xeo", "6": "alice", "7": "alice"}
    assert result.protected == 1


def test_the_newest_named_copy_wins_when_only_the_latest_is_a_placeholder(tmp_path):
    first = write_log(log_path(tmp_path, "first"), [message(5, content="v1", username="xeo"), message(6)])
    second = write_log(log_path(tmp_path, "second"), [message(5, content="v2", username="xeo"), message(7)])
    third = write_log(log_path(tmp_path, "third"), [message(5, content="v2", username="deleted_user_ab12"), message(8)])
    _, _, messages = merged(tmp_path, third, first, second)
    assert {m["id"]: (m["content"], m["author"]["username"]) for m in messages}["5"] == ("v2", "xeo")


def test_a_message_only_ever_seen_as_a_placeholder_is_still_kept(tmp_path):
    old = write_log(log_path(tmp_path, "old"), [message(5, content="old", username="Deleted User"), message(6)])
    new = write_log(log_path(tmp_path, "new"), [message(5, content="new", username="deleted_user_ab12"), message(7)])
    _, result, messages = merged(tmp_path, old, new)
    assert {m["id"]: m["content"] for m in messages}["5"] == "new"
    assert result.protected == 0


def test_a_placeholder_only_in_a_mention_does_not_count(tmp_path):
    """Only the author decides; a deleted user mentioned in the message is just content."""
    edited = {**message(5, content="edited"), "mentions": [{"id": "1", "username": "deleted_user_ab12"}]}
    old = write_log(log_path(tmp_path, "old"), [message(5, content="original"), message(6)])
    new = write_log(log_path(tmp_path, "new"), [edited, message(7)])
    _, result, messages = merged(tmp_path, old, new)
    assert {m["id"]: m["content"] for m in messages}["5"] == "edited"
    assert result.protected == 0


def test_a_message_logged_twice_in_one_log_keeps_its_later_line(tmp_path):
    """A top-up that overlapped an earlier one appends a fresher copy after the stale one."""
    log = write_log(log_path(tmp_path, "one"), [message(1, content="stale"), message(2), message(1, content="fresh")])
    _, _, messages = merged(tmp_path, log)
    assert [(m["id"], m["content"]) for m in messages] == [("1", "fresh"), ("2", "hello")]


def test_output_is_grouped_by_channel_then_ordered_by_id(tmp_path):
    log = write_log(
        log_path(tmp_path, "one"),
        [message(9, channel_id="200"), message(3, channel_id="100"), message(7, channel_id="200"), message(1, channel_id="100")],
    )
    _, result, messages = merged(tmp_path, log)
    assert [(m["channel_id"], m["id"]) for m in messages] == [("100", "1"), ("100", "3"), ("200", "7"), ("200", "9")]
    assert result.channels == 2


def test_channel_ids_sort_numerically_not_as_text(tmp_path):
    log = write_log(log_path(tmp_path, "one"), [message(1, channel_id="1000"), message(2, channel_id="999")])
    _, _, messages = merged(tmp_path, log)
    assert [m["channel_id"] for m in messages] == ["999", "1000"]


def test_lines_are_copied_byte_for_byte_whatever_schema_wrote_them(tmp_path):
    """Old and new API versions differ in optional fields; none may be dropped or reordered."""
    old_line = '{"zeta": 1, "id": "1", "channel_id": "100", "content": "caf\\u00e9", "legacy_field": null}'
    new_line = '{"id": "2", "channel_id": "100", "content": "日本", "message_snapshots": [], "author": {"primary_guild": {}}}'
    old = write_log(log_path(tmp_path, "old", ".jsonl"), [old_line])
    new = write_log(log_path(tmp_path, "new"), [new_line])
    output, _, _ = merged(tmp_path, old, new)
    assert [line.strip().decode() for line in logfile.iter_lines(output)] == [old_line, new_line]


def test_plain_and_zstd_inputs_mix_and_the_output_takes_its_own_names_format(tmp_path):
    plain = write_log(log_path(tmp_path, "plain", ".jsonl"), [message(1)])
    packed = write_log(log_path(tmp_path, "packed"), [message(2)])
    output, _, messages = merged(tmp_path, plain, packed)
    assert logfile.detect_compression(output) == "zstd"
    assert len(messages) == 2


def test_many_small_runs_merge_to_the_same_result_as_one(tmp_path):
    """The external sort must be invisible: a tiny run size forces dozens of runs."""
    old = write_log(log_path(tmp_path, "old"), [message(i, channel_id=str(100 + i % 3)) for i in range(0, 60)])
    new = write_log(log_path(tmp_path, "new"), [message(i, channel_id=str(100 + i % 3), content="new") for i in range(30, 90)])
    _, _, one_run = merged(tmp_path, old, new)
    output = log_path(tmp_path, "merged-small")
    merge.merge_logs([old, new], output, tmp_dir=tmp_path, run_bytes=200)
    many_runs = list(logfile.iter_log(output))
    assert many_runs == one_run
    assert len(one_run) == 90
    assert all(m["content"] == "new" for m in one_run if int(m["id"]) >= 30)


def test_inputs_are_never_modified(tmp_path):
    old = write_log(log_path(tmp_path, "old"), [message(1), message(2)])
    new = write_log(log_path(tmp_path, "new"), [message(2)])
    before = (old.read_bytes(), new.read_bytes())
    merged(tmp_path, old, new)
    assert (old.read_bytes(), new.read_bytes()) == before


def test_a_failed_merge_leaves_no_output_and_no_partial(tmp_path, monkeypatch):
    log = write_log(log_path(tmp_path, "one"), [message(1), message(2)])
    output = log_path(tmp_path, "merged")

    def explode(*args):
        raise KeyboardInterrupt

    monkeypatch.setattr(merge, "merge_runs", explode)
    with pytest.raises(KeyboardInterrupt):
        merge.merge_logs([log], output, tmp_dir=tmp_path)
    assert not output.exists()
    assert not merge.partial_path(output).exists()
    assert not list(tmp_path.glob("discord-log-merge-*")), "the sorted runs must be cleaned up"


def test_unusable_lines_are_skipped_not_fatal(tmp_path):
    log = write_log(
        log_path(tmp_path, "one", ".jsonl"),
        [message(1), "not json", '{"id": "2", "channel_id": "abc"}', message(3)],
    )
    _, result, messages = merged(tmp_path, log)
    assert [m["id"] for m in messages] == ["1", "3"]
    assert result.skipped == 1


# --- argument checks ------------------------------------------------------------------


def run_main(monkeypatch, *argv):
    monkeypatch.setattr(sys, "argv", ["discord-log-merge", *map(str, argv)])
    merge.main()


def test_refuses_to_overwrite_an_existing_file(tmp_path, monkeypatch):
    log = write_log(log_path(tmp_path, "one"), [message(1)])
    existing = write_log(log_path(tmp_path, "existing"), [message(9)])
    before = existing.read_bytes()
    with pytest.raises(SystemExit, match="already exists"):
        run_main(monkeypatch, existing, log)
    assert existing.read_bytes() == before


def test_refuses_an_output_folder_that_does_not_exist_before_reading_anything(tmp_path, monkeypatch):
    """Reading a guild's history takes minutes; finding the folder missing after that wastes them."""
    log = write_log(log_path(tmp_path, "one"), [message(1)])
    read = []
    monkeypatch.setattr(merge, "spool_inputs", lambda *args: read.append(args))
    with pytest.raises(SystemExit, match="No such folder"):
        run_main(monkeypatch, tmp_path / "missing" / log_path(tmp_path, "merged").name, log)
    assert not read


def test_refuses_an_output_that_is_also_an_input(tmp_path, monkeypatch):
    log = write_log(log_path(tmp_path, "one"), [message(1)])
    with pytest.raises(SystemExit, match="already exists"):
        run_main(monkeypatch, log, log)


def test_refuses_the_same_input_twice(tmp_path, monkeypatch):
    log = write_log(log_path(tmp_path, "one"), [message(1)])
    with pytest.raises(SystemExit, match="more than once"):
        run_main(monkeypatch, log_path(tmp_path, "merged"), log, log)


def test_refuses_to_mix_guilds(tmp_path, monkeypatch):
    ours = write_log(log_path(tmp_path, "one"), [message(1)])
    theirs = write_log(tmp_path / "discord_log_111_other_2026-01-01_00_00_00.jsonl.zst", [message(2)])
    with pytest.raises(SystemExit, match="different guilds"):
        run_main(monkeypatch, log_path(tmp_path, "merged"), ours, theirs)


def test_refuses_an_output_named_for_another_guild(tmp_path, monkeypatch):
    log = write_log(log_path(tmp_path, "one"), [message(1)])
    with pytest.raises(SystemExit, match="names 111"):
        run_main(monkeypatch, tmp_path / "discord_log_111_merged_2026-01-01_00_00_00.jsonl.zst", log)


def test_rejects_a_7zip_archive_up_front_with_what_to_do(tmp_path, monkeypatch):
    archive = log_path(tmp_path, "archived")
    archive.write_bytes(b"\x37\x7a\xbc\xaf\x27\x1c" + b"\x00" * 32)
    with pytest.raises(SystemExit, match="7-Zip-zstd or py7zr"):
        run_main(monkeypatch, log_path(tmp_path, "merged"), archive)


def test_end_to_end_through_the_command_line(tmp_path, monkeypatch, capsys):
    old = write_log(log_path(tmp_path, "old"), [message(1), message(2)])
    new = write_log(log_path(tmp_path, "new"), [message(2), message(3)])
    output = log_path(tmp_path, "merged")
    run_main(monkeypatch, output, old, new, "--tmp-dir", tmp_path)
    assert [m["id"] for m in logfile.iter_log(output)] == ["1", "2", "3"]
    assert "3 unique message(s) across 1 channel(s)" in capsys.readouterr().out
