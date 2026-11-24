"""The shared state-file helper: saves are atomic, and any damage reads as "start fresh"."""

import json

import pytest

from discord_message_retriever import statefile


def test_state_round_trips_as_readable_versioned_json(tmp_path):
    path = tmp_path / "not-yet-created" / "s.json"
    assert statefile.save(str(path), {"things": {"100": 1}}) is True

    assert statefile.load(str(path)) == {"version": 1, "things": {"100": 1}}
    assert path.read_text() == json.dumps({"version": 1, "things": {"100": 1}}, indent=2)
    assert [p.name for p in path.parent.iterdir()] == ["s.json"], "no staging file is left behind"


def test_a_missing_file_is_simply_empty(tmp_path, captured_logs):
    assert statefile.load(str(tmp_path / "never-created" / "s.json")) == {}
    assert captured_logs == [], "a first run is not worth a warning"


@pytest.mark.parametrize(
    "contents",
    [b"not json at all", b"", b"\xff not utf-8", b'["a list, not an object"]', b'{"version": 999}', b'{"no": "version"}'],
)
def test_a_damaged_file_reads_as_empty_rather_than_raising(tmp_path, captured_logs, contents):
    path = tmp_path / "s.json"
    path.write_bytes(contents)
    assert statefile.load(str(path)) == {}
    assert any("Ignoring" in line for line in captured_logs)


def test_an_unreadable_file_reads_as_empty(tmp_path):
    assert statefile.load(str(tmp_path)) == {}, "a directory where the file should be"


def test_a_failed_save_is_a_warning_and_leaves_no_staging_file(tmp_path, captured_logs):
    path = tmp_path / "s.json"
    path.mkdir()  # a file cannot be renamed over a directory
    assert statefile.save(str(path), {"things": {}}) is False
    assert [p.name for p in tmp_path.iterdir()] == ["s.json"]
    assert any("Could not save" in line for line in captured_logs)
