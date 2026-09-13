"""The access backoff: stop asking about channels that have stopped answering.

The schedule itself is simple arithmetic; what these tests actually guard is the pair of
rules that keep it from turning into silent data loss - only outright refusals count, and
a channel that answers is forgotten rather than decremented.
"""

import json

import pytest

from discord_message_retriever import backoff


def test_an_unknown_channel_is_always_due(tmp_path):
    state = backoff.AccessBackoff(str(tmp_path / "s.json"))
    assert state.due("100") is True
    assert state.wait_remaining("100") is None


@pytest.mark.parametrize(
    ("refusals", "expected_wait"),
    [
        (1, 60 * 60),
        (2, 3 * 60 * 60),
        (3, 24 * 60 * 60),
        (4, 7 * 24 * 60 * 60),
        (5, 30 * 24 * 60 * 60),
        # The last entry is a cap, not a step: refusing forever must not overflow it.
        (6, 30 * 24 * 60 * 60),
        (50, 30 * 24 * 60 * 60),
    ],
)
def test_the_schedule_widens_then_caps(tmp_path, refusals, expected_wait):
    state = backoff.AccessBackoff(str(tmp_path / "s.json"))
    for _ in range(refusals):
        wait = state.record_refusal("100", now=1000)
    assert wait == expected_wait
    assert state.failures("100") == refusals


def test_a_refused_channel_is_skipped_until_its_next_check(tmp_path):
    state = backoff.AccessBackoff(str(tmp_path / "s.json"))
    state.record_refusal("100", now=1000)

    assert state.due("100", now=1000 + 60) is False
    assert state.due("100", now=1000 + 3599) is False
    assert state.due("100", now=1000 + 3600) is True, "due exactly on the hour"


def test_success_forgets_the_channel_outright(tmp_path):
    """Decrementing would make regaining access cost five slow runs instead of one."""
    state = backoff.AccessBackoff(str(tmp_path / "s.json"))
    for _ in range(4):
        state.record_refusal("100", now=1000)
    assert state.failures("100") == 4

    state.record_success("100")

    assert state.failures("100") == 0
    assert state.due("100", now=1000) is True
    assert "100" not in state.tracked()


def test_success_on_an_untracked_channel_is_harmless(tmp_path):
    state = backoff.AccessBackoff(str(tmp_path / "s.json"))
    state.record_success("999")  # never failed; must not raise or create an entry
    assert state.tracked() == set()


def test_state_round_trips_through_disk(tmp_path):
    path = tmp_path / "data" / "channel_access.json"
    state = backoff.AccessBackoff(str(path))
    state.record_refusal("100", now=1000)
    state.record_refusal("100", now=1000)
    state.record_refusal("200", now=1000)
    state.save()

    reloaded = backoff.AccessBackoff.load(str(tmp_path / "data"))

    assert reloaded.failures("100") == 2
    assert reloaded.failures("200") == 1
    assert reloaded.due("100", now=1000) is False
    assert reloaded.due("100", now=1000 + 3 * 3600) is True


def test_saving_is_atomic_and_leaves_no_staging_file(tmp_path):
    state = backoff.AccessBackoff(str(tmp_path / "s.json"))
    state.record_refusal("100")
    state.save()
    assert [p.name for p in tmp_path.iterdir()] == ["s.json"]


def test_a_clean_state_writes_nothing(tmp_path):
    """Nothing learned, nothing to persist - a read-only run leaves no file behind."""
    path = tmp_path / "s.json"
    backoff.AccessBackoff(str(path)).save()
    assert not path.exists()


@pytest.mark.parametrize(
    "contents",
    [
        "not json at all",
        '{"version": 999, "channels": {}}',
        '["a list, not an object"]',
        '{"version": 1, "channels": {"100": "not an entry"}}',
    ],
)
def test_an_unusable_state_file_costs_a_slow_run_not_a_failed_one(tmp_path, contents):
    """This file is an optimisation; corruption must never break a top-up."""
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    (data_dir / "channel_access.json").write_text(contents)

    state = backoff.AccessBackoff.load(str(data_dir))

    assert state.tracked() == set()
    assert state.due("100") is True, "every channel is re-checked when state is unusable"


def test_missing_state_directory_is_not_an_error(tmp_path):
    state = backoff.AccessBackoff.load(str(tmp_path / "never-created"))
    assert state.due("100") is True


def test_an_entry_missing_next_due_does_not_crash_reporting(tmp_path):
    """load() only vets `failures`, so a truncated entry can reach wait_remaining without
    a next_due - and reporting it must cost a slow run, not a TypeError at summary time."""
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    (data_dir / "channel_access.json").write_text(json.dumps({"version": 1, "channels": {"100": {"failures": 1}}}))

    state = backoff.AccessBackoff.load(str(data_dir))

    assert state.due("100", now=1000) is True  # no next_due reads as due
    assert state.wait_remaining("100", now=1000) == -1000  # 0 - now, not a crash


def test_saved_state_is_readable_json(tmp_path):
    """Machine-local, but a human debugging a stuck channel should be able to read it."""
    state = backoff.AccessBackoff(str(tmp_path / "s.json"))
    state.record_refusal("100", now=1000)
    state.save()

    data = json.loads((tmp_path / "s.json").read_text())
    assert data["version"] == backoff.STATE_VERSION
    assert data["channels"]["100"]["failures"] == 1
    assert data["channels"]["100"]["next_due"] == 1000 + 3600


@pytest.mark.parametrize(
    ("seconds", "expected"),
    [(0, "now"), (-5, "now"), (30, "30s"), (90, "1m"), (3600, "1h"), (86400, "1d"), (700000, "8d")],
)
def test_format_delay_is_readable(seconds, expected):
    assert backoff.format_delay(seconds) == expected
