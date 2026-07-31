"""The dormancy schedule: check quiet threads less often, without ever losing one.

The tiers are simple arithmetic. What these tests actually guard is the property that
makes the design work - the interval is recomputed from the thread's current age on every
run, so a thread that keeps ageing slides into a slower tier without having to be checked
first to learn that it has.
"""

import json

import pytest

from discord_message_retriever import dormancy

DAY = 24 * 60 * 60


def test_a_thread_the_schedule_has_never_seen_is_due(tmp_path):
    """Never checked is always worth one look, whatever its age suggests."""
    state = dormancy.ThreadSchedule(str(tmp_path / "s.json"))
    assert state.due("900", content_age=400 * DAY) is True
    assert state.wait_remaining("900", content_age=400 * DAY) is None


@pytest.mark.parametrize(
    ("content_age", "expected"),
    [
        (0, 0),
        (13 * DAY, 0),
        (14 * DAY, 0),  # "over 14 days" is strict: exactly 14 is still every run
        (14 * DAY + 1, 7 * DAY),
        (200 * DAY, 7 * DAY),
        (365 * DAY, 7 * DAY),  # likewise "over a year"
        (365 * DAY + 1, 30 * DAY),
        (10 * 365 * DAY, 30 * DAY),
    ],
)
def test_the_tier_follows_the_content_age(content_age, expected):
    assert dormancy.recheck_interval(content_age) == expected


def test_a_checked_thread_is_not_due_until_its_interval_elapses(tmp_path):
    state = dormancy.ThreadSchedule(str(tmp_path / "s.json"))
    state.record_check("900", now=1000)

    quiet_a_month = 30 * DAY
    assert state.due("900", quiet_a_month, now=1000 + 7 * DAY - 1) is False
    assert state.due("900", quiet_a_month, now=1000 + 7 * DAY) is True, "due exactly on time"


def test_ageing_migrates_a_thread_to_a_slower_tier_without_a_check(tmp_path):
    """The reason last_checked is stored and next_due is not.

    A thread checked while it was just under a year quiet must widen to the monthly tier
    as it crosses that line - not stay on the weekly one until some future check happens
    to notice. A stored next_due could only widen at check time, which is exactly the
    request this feature exists to avoid spending.
    """
    state = dormancy.ThreadSchedule(str(tmp_path / "s.json"))
    state.record_check("900", now=0)

    # Eight days later it would be due on the weekly tier it was checked under...
    assert state.due("900", content_age=364 * DAY, now=8 * DAY) is True
    # ...but by then it has been quiet over a year, so the monthly tier applies instead.
    assert state.due("900", content_age=372 * DAY, now=8 * DAY) is False
    assert state.due("900", content_age=395 * DAY, now=30 * DAY) is True


def test_changing_the_tiers_takes_effect_without_a_migration(tmp_path, monkeypatch):
    """Storing the input rather than the opinion means the file never needs a version bump."""
    state = dormancy.ThreadSchedule(str(tmp_path / "s.json"))
    state.record_check("900", now=1000)
    assert state.due("900", content_age=30 * DAY, now=1000 + 2 * DAY) is False

    monkeypatch.setattr(dormancy, "RECHECK_TIERS", ((14 * DAY, DAY),))
    assert state.due("900", content_age=30 * DAY, now=1000 + 2 * DAY) is True


def test_a_last_checked_in_the_future_reads_as_due(tmp_path):
    """A clock that moved backwards must not park a thread for a month."""
    state = dormancy.ThreadSchedule(str(tmp_path / "s.json"))
    state.record_check("900", now=10_000)
    assert state.due("900", content_age=400 * DAY, now=5_000) is True


def test_an_active_thread_is_due_on_every_run(tmp_path):
    state = dormancy.ThreadSchedule(str(tmp_path / "s.json"))
    state.record_check("900", now=1000)
    assert state.due("900", content_age=DAY, now=1000) is True


def test_wait_remaining_counts_down(tmp_path):
    state = dormancy.ThreadSchedule(str(tmp_path / "s.json"))
    state.record_check("900", now=1000)
    remaining = state.wait_remaining("900", content_age=30 * DAY, now=1000 + DAY)
    assert remaining == pytest.approx(6 * DAY)


def test_state_round_trips_through_disk(tmp_path):
    path = tmp_path / "data"
    state = dormancy.ThreadSchedule(str(path / "thread_dormancy.json"))
    state.record_check("900", now=1000)
    state.record_check("901", now=1000)
    state.save()

    reloaded = dormancy.ThreadSchedule.load(str(path))

    assert reloaded.tracked() == {"900", "901"}
    assert reloaded.due("900", content_age=30 * DAY, now=1000 + DAY) is False
    assert reloaded.due("900", content_age=30 * DAY, now=1000 + 8 * DAY) is True


def test_saving_is_atomic_and_leaves_no_staging_file(tmp_path):
    state = dormancy.ThreadSchedule(str(tmp_path / "s.json"))
    state.record_check("900")
    state.save()
    assert [p.name for p in tmp_path.iterdir()] == ["s.json"]


def test_a_clean_state_writes_nothing(tmp_path):
    path = tmp_path / "s.json"
    dormancy.ThreadSchedule(str(path)).save()
    assert not path.exists()


@pytest.mark.parametrize(
    "contents",
    [
        "not json at all",
        '{"version": 999, "threads": {}}',
        '["a list, not an object"]',
        '{"version": 1, "threads": {"900": "not an entry"}}',
        '{"version": 1, "threads": {"900": {"last_checked": "soon"}}}',
    ],
)
def test_an_unusable_state_file_costs_a_slow_run_not_a_failed_one(tmp_path, contents):
    """This file is an optimisation; corruption must never break a top-up."""
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    (data_dir / "thread_dormancy.json").write_text(contents)

    state = dormancy.ThreadSchedule.load(str(data_dir))

    assert state.tracked() == set()
    assert state.due("900", content_age=400 * DAY) is True, "unusable state re-checks everything"


def test_missing_state_directory_is_not_an_error(tmp_path):
    state = dormancy.ThreadSchedule.load(str(tmp_path / "never-created"))
    assert state.due("900", content_age=400 * DAY) is True


def test_saved_state_is_readable_json(tmp_path):
    state = dormancy.ThreadSchedule(str(tmp_path / "s.json"))
    state.record_check("900", now=1000)
    state.save()

    data = json.loads((tmp_path / "s.json").read_text())
    assert data["version"] == dormancy.STATE_VERSION
    assert data["threads"]["900"]["last_checked"] == 1000
