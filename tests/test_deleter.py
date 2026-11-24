"""Deleting a user's messages: selection, safety gating, and per-message outcomes."""

import functools
import itertools
import json
import sys

import httpx
import pytest

from discord_message_retriever import deleter, throttle

from .conftest import message
from .test_throttle import FakeTime


def write_log(tmp_path, messages, name="log.jsonl"):
    path = tmp_path / name
    with path.open("w") as fh:
        for msg in messages:
            fh.write(json.dumps(msg) + "\n")
    return path


def by(author_id, message_id, channel_id="100", username="target"):
    msg = message(message_id, channel_id=channel_id, username=username)
    msg["author"]["id"] = author_id
    return msg


MIXED = [
    by("111", 1000),
    by("222", 1001),
    by("111", 1002),
    by("333", 1003),
    by("222", 1004, channel_id="200"),
]


def delete_one():
    return deleter.delete_message("100", "1000", deleter.AdaptiveThrottle())


def run_main(monkeypatch, argv):
    monkeypatch.setattr(sys, "argv", argv)
    try:
        deleter.main()
    except SystemExit as exc:
        return exc.code or 0
    return 0


# --- choosing what to delete ----------------------------------------------------------


def test_only_the_named_authors_are_selected():
    targets = deleter.targets_from_log(MIXED, ["111"])
    assert [m["id"] for m in targets] == ["1000", "1002"]


def test_several_authors_can_be_wiped_at_once():
    targets = deleter.targets_from_log(MIXED, ["111", "222"])
    assert {m["author"]["id"] for m in targets} == {"111", "222"}
    assert len(targets) == 4


def test_targets_are_ordered_oldest_first():
    """An interrupted run should leave the newest messages, which are easiest to finish."""
    shuffled = [by("111", 1009), by("111", 1001), by("111", 1005)]
    assert [m["id"] for m in deleter.targets_from_log(shuffled, ["111"])] == [
        "1001",
        "1005",
        "1009",
    ]


def test_an_unknown_author_selects_nothing():
    assert deleter.targets_from_log(MIXED, ["999"]) == []


def test_author_ids_match_as_strings_or_ints():
    assert len(deleter.targets_from_log(MIXED, [111])) == 2


# --- the safety gate ------------------------------------------------------------------


def test_without_confirm_nothing_is_deleted(tmp_path, monkeypatch, capsys):
    """The default must be a preview. A destructive default would be indefensible."""
    log = write_log(tmp_path, MIXED)
    monkeypatch.chdir(tmp_path)

    called = []

    def record(channel_id, message_id, pace):
        called.append(message_id)
        return deleter.STATUS_DELETED, ""

    monkeypatch.setattr(deleter, "delete_message", record)
    # No token is set either: a dry run must not even need credentials.
    monkeypatch.delenv("DISCORD_TOKEN", raising=False)

    assert run_main(monkeypatch, ["prog", str(log), "111"]) == 0
    assert called == []

    out = capsys.readouterr().out
    assert "nothing has been deleted" in out.lower()
    assert "2 message(s) would be deleted" in out
    assert "cannot be undone" in out.lower()
    assert list(tmp_path.glob("deleted_*.jsonl")) == []


def test_preview_reports_attachments_separately(tmp_path):
    """Attachments are purged with the message, so they are worth calling out."""
    msg = by("111", 1000)
    msg["attachments"] = [{"id": "1", "url": "https://cdn/x", "filename": "clip.mp4"}]
    text = "\n".join(deleter.build_preview(deleter.targets_from_log([msg], ["111"]), ["111"]))
    assert "1 of them carry attachments" in text


def test_preview_of_nothing_says_so():
    text = "\n".join(deleter.build_preview([], ["999"]))
    assert "No logged messages by: 999" in text


# --- per-message outcomes -------------------------------------------------------------


def test_a_successful_delete_is_reported(mock_api):
    mock_api(lambda request: httpx.Response(204))
    assert delete_one() == (deleter.STATUS_DELETED, "")


def test_an_already_deleted_message_is_not_an_error(mock_api):
    """404 is the desired end state, which is what makes re-running safe."""
    mock_api(lambda request: httpx.Response(404))
    status, _ = delete_one()
    assert status == deleter.STATUS_ALREADY_GONE


def test_a_dead_token_aborts_instead_of_grinding(tmp_path, mock_api):
    """A 401 is not a per-message outcome: every further paced request would be futile.

    Before this, a token that died mid-run turned each remaining message into a 2.5s+
    "no-access" request - hours of nothing - and then the run exited 0.
    """
    requested = []

    def handler(request):
        requested.append(1)
        return httpx.Response(401)

    mock_api(handler)
    targets = deleter.targets_from_log(MIXED, ["111", "222"])
    counts, aborted = deleter.run_deletion(targets, delay=0, manifest_path=str(tmp_path / "m.jsonl"))

    assert aborted, "a rejected token must abort the run"
    assert len(requested) == 1, "no further messages should be attempted"
    assert sum(counts.values()) == 0


def test_an_aborted_run_exits_nonzero(tmp_path, mock_api, monkeypatch):
    log = write_log(tmp_path, MIXED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DISCORD_TOKEN", "x")
    client = mock_api(lambda request: httpx.Response(401))
    monkeypatch.setattr(deleter, "build_client", lambda token: client)

    assert run_main(monkeypatch, ["prog", str(log), "111", "--confirm", "--delay", "0"]) == 1


def test_undeletable_messages_make_the_run_exit_nonzero(tmp_path, mock_api, monkeypatch):
    """An erasure tool must not report success while the messages still exist."""
    log = write_log(tmp_path, MIXED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DISCORD_TOKEN", "x")
    client = mock_api(lambda request: httpx.Response(403))
    monkeypatch.setattr(deleter, "build_client", lambda token: client)

    assert run_main(monkeypatch, ["prog", str(log), "111", "--confirm", "--delay", "0"]) == 1


def test_missing_permission_is_reported_not_retried(mock_api):
    attempts = []

    def handler(request):
        attempts.append(1)
        return httpx.Response(403)

    mock_api(handler)
    status, detail = delete_one()

    assert status == deleter.STATUS_NO_ACCESS
    assert "403" in detail
    assert len(attempts) == 1, "a permission error will not fix itself by retrying"


def test_rate_limits_are_retried(mock_api):
    calls = []

    def handler(request):
        calls.append(1)
        if len(calls) < 3:
            return httpx.Response(429, headers={"retry-after": "0"})
        return httpx.Response(204)

    mock_api(handler)
    status, _ = delete_one()

    assert status == deleter.STATUS_DELETED
    assert len(calls) == 3


def test_a_persistent_failure_gives_up_and_says_so(mock_api):
    mock_api(lambda request: httpx.Response(500))
    status, detail = delete_one()
    assert status == deleter.STATUS_FAILED
    assert "gave up" in detail


def test_delete_uses_the_delete_verb_on_the_right_url(mock_api):
    seen = []

    def handler(request):
        seen.append((request.method, str(request.url)))
        return httpx.Response(204)

    mock_api(handler)
    delete_one()

    method, url = seen[0]
    assert method == "DELETE"
    assert url.endswith("/channels/100/messages/1000")


# --- the run --------------------------------------------------------------------------


def test_run_records_every_outcome_in_a_manifest(tmp_path, mock_api, monkeypatch):
    """What was destroyed has to be recoverable as a record, even though the content is not."""
    monkeypatch.chdir(tmp_path)
    seen = []

    def handler(request):
        seen.append(str(request.url))
        return httpx.Response(404 if "1002" in str(request.url) else 204)

    mock_api(handler)
    targets = deleter.targets_from_log(MIXED, ["111"])
    counts, aborted = deleter.run_deletion(targets, delay=0, manifest_path=str(tmp_path / "m.jsonl"))

    assert aborted is None
    assert counts[deleter.STATUS_DELETED] == 1
    assert counts[deleter.STATUS_ALREADY_GONE] == 1

    with open(tmp_path / "m.jsonl", encoding="utf-8") as fh:
        records = [json.loads(line) for line in fh]
    assert [r["id"] for r in records] == ["1000", "1002"]
    # The content is preserved in the record; Discord no longer has it.
    assert records[0]["content"] == "hello"
    assert records[0]["status"] == deleter.STATUS_DELETED
    assert records[1]["status"] == deleter.STATUS_ALREADY_GONE
    assert "posted" in records[0]


def test_confirmed_run_deletes_and_exits_zero(tmp_path, mock_api, monkeypatch, capsys):
    log = write_log(tmp_path, MIXED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DISCORD_TOKEN", "x")
    client = mock_api(lambda request: httpx.Response(204))
    monkeypatch.setattr(deleter, "build_client", lambda token: client)

    code = run_main(monkeypatch, ["prog", str(log), "111", "--confirm", "--delay", "0"])

    assert code == 0
    out = capsys.readouterr().out
    assert "DELETION SUMMARY" in out
    manifest = tmp_path / "deleted_111.jsonl"
    assert len(manifest.read_text().strip().splitlines()) == 2


def test_a_failed_deletion_makes_the_run_exit_nonzero(tmp_path, mock_api, monkeypatch):
    log = write_log(tmp_path, MIXED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DISCORD_TOKEN", "x")
    client = mock_api(lambda request: httpx.Response(500))
    monkeypatch.setattr(deleter, "build_client", lambda token: client)

    assert run_main(monkeypatch, ["prog", str(log), "111", "--confirm", "--delay", "0"]) == 1


def test_negative_delay_is_rejected(tmp_path, monkeypatch):
    log = write_log(tmp_path, MIXED)
    monkeypatch.chdir(tmp_path)
    assert run_main(monkeypatch, ["prog", str(log), "111", "--delay", "-1"]) == 1


def test_an_unusable_log_exits_with_an_error(tmp_path, monkeypatch):
    """The log is now streamed, but an empty one must still refuse to run."""
    log = tmp_path / "log.jsonl"
    log.write_text("junk\n")
    monkeypatch.chdir(tmp_path)
    assert run_main(monkeypatch, ["prog", str(log), "111"]) == 1


def test_rerunning_after_a_completed_wipe_is_a_no_op(tmp_path, mock_api, monkeypatch):
    """Everything 404s the second time, so a repeat run is safe rather than destructive."""
    monkeypatch.chdir(tmp_path)
    mock_api(lambda request: httpx.Response(404))
    targets = deleter.targets_from_log(MIXED, ["111"])
    counts, _ = deleter.run_deletion(targets, delay=0, manifest_path=str(tmp_path / "m.jsonl"))

    assert counts[deleter.STATUS_ALREADY_GONE] == 2
    assert counts[deleter.STATUS_DELETED] == 0
    assert counts[deleter.STATUS_FAILED] == 0


def test_summary_lists_each_outcome(tmp_path):
    counts = {
        deleter.STATUS_DELETED: 120,
        deleter.STATUS_ALREADY_GONE: 5,
        deleter.STATUS_NO_ACCESS: 2,
        deleter.STATUS_FAILED: 1,
    }
    text = "\n".join(deleter.build_summary(counts, "deleted_x.jsonl"))
    assert "deleted" in text
    assert "already gone" in text
    assert "no permission" in text
    assert "FAILED" in text
    assert "deleted_x.jsonl" in text


# --- resuming an interrupted run ------------------------------------------------------


def test_a_resumed_run_does_not_re_contact_discord(tmp_path, mock_api, monkeypatch):
    """The bug this exists to prevent: re-running used to re-check every message.

    That cost one API call per already-deleted message, so continuing a run interrupted
    280 messages in meant 280 pointless requests against the rate limit that stopped it.
    """
    log = write_log(tmp_path, MIXED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DISCORD_TOKEN", "x")

    requested = []

    def handler(request):
        requested.append(str(request.url))
        return httpx.Response(204)

    client = mock_api(handler)
    monkeypatch.setattr(deleter, "build_client", lambda token: client)
    argv = ["prog", str(log), "111", "--confirm", "--delay", "0"]

    assert run_main(monkeypatch, argv) == 0
    assert len(requested) == 2

    requested.clear()
    assert run_main(monkeypatch, argv) == 0
    assert requested == [], "a completed wipe must cost no further requests"


def test_resume_skips_only_the_settled_messages(tmp_path, mock_api, monkeypatch):
    log = write_log(tmp_path, MIXED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DISCORD_TOKEN", "x")

    # A prior run finished 1000 and failed 1002.
    manifest = tmp_path / "deleted_111.jsonl"
    manifest.write_text(
        json.dumps({"id": "1000", "status": deleter.STATUS_DELETED})
        + "\n"
        + json.dumps({"id": "1002", "status": deleter.STATUS_FAILED})
        + "\n"
    )

    requested = []

    def handler(request):
        requested.append(str(request.url))
        return httpx.Response(204)

    client = mock_api(handler)
    monkeypatch.setattr(deleter, "build_client", lambda token: client)
    run_main(monkeypatch, ["prog", str(log), "111", "--confirm", "--delay", "0"])

    assert len(requested) == 1
    assert requested[0].endswith("/messages/1002"), "a failure is exactly what a re-run retries"


def test_restart_ignores_the_manifest(tmp_path, mock_api, monkeypatch):
    log = write_log(tmp_path, MIXED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DISCORD_TOKEN", "x")
    (tmp_path / "deleted_111.jsonl").write_text(json.dumps({"id": "1000", "status": deleter.STATUS_DELETED}) + "\n")

    requested = []
    client = mock_api(lambda r: (requested.append(str(r.url)), httpx.Response(204))[1])
    monkeypatch.setattr(deleter, "build_client", lambda token: client)
    run_main(monkeypatch, ["prog", str(log), "111", "--confirm", "--delay", "0", "--restart"])

    assert len(requested) == 2


def test_manifest_name_is_stable_across_runs():
    """A dated name per run cannot be found by the next one - which broke resume."""
    first = deleter.manifest_filename(["111", "222"])
    second = deleter.manifest_filename(["222", "111"])
    assert first == second == "deleted_111_222.jsonl"


def test_already_done_tolerates_a_truncated_final_line(tmp_path):
    path = tmp_path / "m.jsonl"
    path.write_text(json.dumps({"id": "1", "status": deleter.STATUS_DELETED}) + '\n{"id": "2", "sta')
    assert deleter.already_done(str(path)) == {"1"}


def test_already_done_on_a_missing_manifest_is_empty(tmp_path):
    assert deleter.already_done(str(tmp_path / "nope.jsonl")) == set()


# --- pacing ---------------------------------------------------------------------------


def paced_run(tmp_path, mock_api, fake_time, respond, delay, count):
    """Delete `count` messages and return the fake-clock gap before each request after the first."""
    sent = []

    def handler(request):
        sent.append(fake_time.now)
        return respond(len(sent))

    mock_api(handler)
    targets = [by("111", 1000 + n) for n in range(count)]
    deleter.run_deletion(targets, delay=delay, manifest_path=str(tmp_path / "m.jsonl"))
    return [later - earlier for earlier, later in itertools.pairwise(sent)]


def limit_the_first(n):
    return httpx.Response(429 if n == 1 else 204)


def test_deletes_are_never_closer_together_than_the_delay(tmp_path, mock_api, fake_time):
    """Whatever comes back - nothing at all, a 5xx, a 429 asking for no wait - the next
    DELETE, a retry included, is at least --delay after the last. A burst is what gets an
    account flagged, and the retries here all back off by zero."""

    def respond(n):
        if n == 2:
            raise httpx.ConnectError("boom")
        return httpx.Response({3: 500, 5: 429, 6: 403, 7: 404}.get(n, 204), headers={"retry-after": "0"})

    gaps = paced_run(tmp_path, mock_api, fake_time, respond, delay=2.5, count=8)

    assert len(gaps) == 10, "8 messages and 3 retries"
    assert min(gaps) == 2.5


@pytest.mark.parametrize("delay", [1.0, 0])
def test_the_run_slows_itself_when_rate_limited_then_eases_back(tmp_path, mock_api, fake_time, delay):
    """A 429 means the bucket is empty, so the next message needs more room too. --delay 0
    used to multiply its way to no widening at all."""
    gaps = paced_run(tmp_path, mock_api, fake_time, limit_the_first, delay=delay, count=throttle.RECOVERY * 20)

    widened = max(delay * throttle.GROWTH, throttle.MIN_STEP)
    assert gaps[0] == widened, "the retry and every later message wait out the wider gap"
    assert gaps[throttle.RECOVERY - 1] == widened, "and it holds until a clean streak"
    assert gaps[-1] == delay, "then eases all the way back"
    assert min(gaps) == delay, "but never below the requested floor"


def test_a_delay_above_the_throttles_own_cap_is_still_the_floor(tmp_path, mock_api, fake_time):
    gaps = paced_run(tmp_path, mock_api, fake_time, limit_the_first, delay=90.0, count=3)
    assert gaps == [90.0, 90.0, 90.0]


@pytest.fixture(autouse=True)
def fake_time(monkeypatch):
    """One fake clock under both the pacing and the retry sleeps, so the suite never
    actually waits and the gap between requests can be read off exactly."""
    ft = FakeTime()
    monkeypatch.setattr(deleter, "AdaptiveThrottle", functools.partial(throttle.AdaptiveThrottle, clock=ft.clock, sleep=ft.sleep))
    monkeypatch.setattr(deleter.time, "sleep", ft.sleep)
    return ft
