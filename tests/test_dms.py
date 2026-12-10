"""Backing up every DM: one log per conversation, nothing skipped silently, nothing redone unasked."""

import datetime as dt
import json

import httpx
import pytest

from discord_message_retriever import dms, history, logfile, retriever, topup

from .conftest import exit_code, message, paging_handler

ALICE = {"id": "500", "type": 1, "last_message_id": "1002", "recipients": [{"id": "71", "username": "alice"}]}
GROUP = {
    "id": "600",
    "type": 3,
    "name": None,
    "last_message_id": "2001",
    "recipients": [{"id": "72", "username": "bob"}, {"id": "73", "username": "carol"}],
}
NEVER_USED = {"id": "700", "type": 1, "last_message_id": None, "recipients": [{"id": "74", "username": "dave"}]}
GUILD_CHANNEL = {"id": "800", "type": 0, "name": "general", "guild_id": "1"}

LIVE = [message(i, channel_id="500") for i in range(1000, 1003)] + [message(i, channel_id="600") for i in range(2000, 2002)]


def install(monkeypatch, listing=(ALICE, GROUP, NEVER_USED, GUILD_CHANNEL), live=LIVE, listing_status=200, denied=(), closed=()):
    pager = paging_handler(live, denied=denied)
    requested = []
    closed_by_id = {c["id"]: c for c in closed}

    def handler(request):
        url = str(request.url)
        requested.append(url)
        bare = url.split("?")[0]
        if bare.endswith("/users/@me/channels"):
            return httpx.Response(listing_status, json=list(listing))
        for channel_id, channel in closed_by_id.items():
            if bare.endswith(f"/channels/{channel_id}"):
                return httpx.Response(200, json=channel)
        return pager(request)

    monkeypatch.setattr(retriever, "build_client", lambda token: httpx.Client(transport=httpx.MockTransport(handler), timeout=5))
    monkeypatch.setenv("DISCORD_TOKEN", "test")
    return requested


def run(monkeypatch, *argv):
    monkeypatch.setattr("sys.argv", ["discord-dm-backup", *argv])
    return exit_code(dms.main)


def logs(tmp_path):
    folder = tmp_path / retriever.DEFAULT_LOG_DIR
    return sorted(folder.iterdir()) if folder.is_dir() else []


def ids_in(path):
    return sorted(int(m["id"]) for m in logfile.iter_log(path))


def test_every_dm_and_group_dm_gets_its_own_log(monkeypatch, tmp_path):
    install(monkeypatch)
    assert run(monkeypatch) == 0
    produced = {p.name.split("_")[2]: p for p in logs(tmp_path)}
    assert set(produced) == {"500", "600"}, "one log per conversation; the never-used DM and the guild channel get none"
    assert ids_in(produced["500"]) == [1000, 1001, 1002]
    assert ids_in(produced["600"]) == [2000, 2001]


def test_logs_are_named_like_a_single_dm_run_so_the_topup_can_read_them(monkeypatch, tmp_path):
    install(monkeypatch)
    run(monkeypatch)
    names = [p.name for p in logs(tmp_path)]
    assert any(n.startswith("discord_log_500_aliceDM_") for n in names)
    assert any(n.startswith("discord_log_600_bob, carolDM_") for n in names), "an unnamed group is labelled by its members"
    for path in logs(tmp_path):
        assert topup.log_scope_id(path) == path.name.split("_")[2]


def write_log(tmp_path, channel_id, messages, label="aliceDM"):
    folder = tmp_path / retriever.DEFAULT_LOG_DIR
    folder.mkdir(exist_ok=True)
    path = folder / f"discord_log_{channel_id}_{label}_2026-01-01_00_00_00.jsonl"
    path.write_text("".join(json.dumps(m) + "\n" for m in messages), encoding="utf-8")
    return path


def message_requests(requested, channel_id):
    return [url for url in requested if f"/channels/{channel_id}/messages" in url]


def history_records(tmp_path, scope_id):
    return list(history.iter_records(history.history_path(scope_id, tmp_path / history.DEFAULT_HISTORY_DIR)))


def test_a_logged_dm_is_topped_up_in_place(monkeypatch, tmp_path):
    existing = write_log(tmp_path, "500", [message(1000, channel_id="500"), message(1001, channel_id="500")])
    install(monkeypatch)
    assert run(monkeypatch) == 0
    assert ids_in(existing) == [1000, 1001, 1002], "only the message past the log's cursor is appended"
    assert [p.name.split("_")[2] for p in logs(tmp_path)] == ["500", "600"], "no second log for the DM"


def test_an_up_to_date_dm_costs_no_message_requests(monkeypatch, tmp_path):
    existing = write_log(tmp_path, "500", [message(i, channel_id="500") for i in (1000, 1001, 1002)])
    before = existing.read_bytes()
    requested = install(monkeypatch)
    assert run(monkeypatch) == 0
    assert message_requests(requested, "500") == [], "the listing's last_message_id already says nothing is new"
    assert existing.read_bytes() == before


def test_a_quiet_dm_still_has_its_recipients_recorded(monkeypatch, tmp_path):
    write_log(tmp_path, "500", [message(i, channel_id="500") for i in (1000, 1001, 1002)])
    install(monkeypatch)
    assert run(monkeypatch, "--no-download-avatars") == 0
    kinds = {(r["kind"], str(r["id"])) for r in history_records(tmp_path, "500")}
    assert ("dm", "500") in kinds and ("user", "71") in kinds


def test_recent_edits_and_deletions_are_caught_without_new_messages(monkeypatch, tmp_path):
    now = dt.datetime.now(dt.UTC)
    kept, edited, deleted = (int(retriever.snowflake_from_time(now - dt.timedelta(hours=h))) for h in (3, 2, 1))
    existing = write_log(tmp_path, "500", [message(kept, "500"), message(edited, "500"), message(deleted, "500")])
    live = [message(kept, "500"), message(edited, "500", content="changed")]
    listing = ({**ALICE, "last_message_id": str(deleted)},)  # a deletion leaves last_message_id alone
    install(monkeypatch, listing=listing, live=live)
    assert run(monkeypatch, "--no-download-avatars") == 0
    contents = [m["content"] for m in logfile.iter_log(existing) if int(m["id"]) == edited]
    assert contents == ["hello", "changed"], "the edit is appended after the original"
    deletions = [r for r in history_records(tmp_path, "500") if r["kind"] == "message-deleted"]
    assert [str(r["id"]) for r in deletions] == [str(deleted)]


def test_old_quiet_dms_are_not_rechecked(monkeypatch, tmp_path):
    """Ids 1000-1002 date from 2015: nothing of theirs is inside the window."""
    write_log(tmp_path, "500", [message(i, channel_id="500") for i in (1000, 1001, 1002)])
    requested = install(monkeypatch)
    assert run(monkeypatch, "--recheck-days", "30") == 0
    assert message_requests(requested, "500") == []


def test_closed_dms_are_reported_and_only_checked_when_asked(monkeypatch, tmp_path, captured_logs):
    closed = {"id": "900", "type": 1, "last_message_id": "9002", "recipients": [{"id": "79", "username": "erin"}]}
    existing = write_log(tmp_path, "900", [message(9000, channel_id="900")], label="erinDM")
    live = [*LIVE, message(9001, channel_id="900"), message(9002, channel_id="900")]

    requested = install(monkeypatch, live=live, closed=[closed])
    assert run(monkeypatch) == 0
    assert message_requests(requested, "900") == []
    assert any("closed in the client" in line and "--include-closed" in line for line in captured_logs)

    install(monkeypatch, live=live, closed=[closed])
    assert run(monkeypatch, "--include-closed") == 0
    assert ids_in(existing) == [9000, 9001, 9002]


def test_an_unreadable_log_is_skipped_and_fails_the_run(monkeypatch, tmp_path):
    folder = tmp_path / retriever.DEFAULT_LOG_DIR
    folder.mkdir()
    broken = folder / "discord_log_500_aliceDM_2026-01-01_00_00_00.jsonl.zst"
    broken.write_bytes(b"not zstd at all")
    requested = install(monkeypatch)
    assert run(monkeypatch) == 1
    assert message_requests(requested, "500") == []
    assert broken.read_bytes() == b"not zstd at all"
    assert any(p.name.startswith("discord_log_600_") for p in logs(tmp_path)), "the other DMs still run"


def test_include_existing_makes_a_fresh_log_anyway(monkeypatch, tmp_path):
    write_log(tmp_path, "500", [message(1000, channel_id="500")])
    install(monkeypatch)
    assert run(monkeypatch, "--include-existing") == 0
    assert len([p for p in logs(tmp_path) if p.name.startswith("discord_log_500_")]) == 2


@pytest.mark.parametrize("excluded", ["500", "71"], ids=["by channel id", "by user id"])
def test_exclude_takes_a_channel_or_a_user_id(monkeypatch, tmp_path, excluded):
    install(monkeypatch)
    assert run(monkeypatch, "--exclude", excluded) == 0
    assert [p.name.split("_")[2] for p in logs(tmp_path)] == ["600"]


def test_a_failed_listing_is_an_error_not_an_empty_backup(monkeypatch, tmp_path):
    install(monkeypatch, listing_status=500)
    monkeypatch.setattr(retriever, "MAX_ATTEMPTS", 1)
    assert run(monkeypatch) == 1
    assert logs(tmp_path) == []


def test_list_only_lists(monkeypatch, tmp_path, capsys):
    requested = install(monkeypatch)
    assert run(monkeypatch, "--list") == 0
    out = capsys.readouterr().out
    assert "aliceDM" in out and "bob, carolDM" in out and "3 open DM(s)" in out
    assert not any("/messages" in url for url in requested)
    assert logs(tmp_path) == []


def test_a_dm_that_can_no_longer_be_read_does_not_stop_the_others(monkeypatch, tmp_path):
    install(monkeypatch, denied={"500"})
    assert run(monkeypatch) == 0
    assert [p.name.split("_")[2] for p in logs(tmp_path)] == ["600"]


def test_after_limits_every_dm(monkeypatch, tmp_path):
    """The cutoff reaches every DM. Parsing it is parse_after's job, tested on its own."""
    install(monkeypatch)
    monkeypatch.setattr(retriever, "parse_after", lambda text: 1001)
    assert run(monkeypatch, "--after", "2 months ago") == 0
    produced = {p.name.split("_")[2]: p for p in logs(tmp_path)}
    assert ids_in(produced["500"]) == [1002]
    assert ids_in(produced["600"]) == [2000, 2001]


def test_most_recently_active_dms_go_first():
    older = {**ALICE, "id": "1", "last_message_id": "5"}
    newer = {**ALICE, "id": "2", "last_message_id": "9"}
    retriever_listing = [older, NEVER_USED, newer]

    class Fake:
        @staticmethod
        def get(url, headers=None):
            return httpx.Response(200, json=retriever_listing)

    original = retriever.HTTPX_CLIENT
    retriever.HTTPX_CLIENT = Fake
    try:
        assert [c["id"] for c in dms.list_dm_channels()] == ["2", "1", "700"]
    finally:
        retriever.HTTPX_CLIENT = original


def test_list_says_whether_each_log_is_current(monkeypatch, tmp_path, capsys):
    write_log(tmp_path, "500", [message(1000, channel_id="500")])
    write_log(tmp_path, "600", [message(2000, channel_id="600"), message(2001, channel_id="600")], label="groupDM")
    install(monkeypatch)
    assert run(monkeypatch, "--list") == 0
    out = capsys.readouterr().out
    assert "(new messages: discord_log_500_" in out
    assert "(up to date: discord_log_600_" in out


def test_avatars_for_every_dm_are_fetched_in_one_pass(monkeypatch, tmp_path):
    calls = []

    def fake_download(jobs, asset_dir=None, client=None, workers=None):
        calls.append(sorted(rel for rel, _ in jobs))
        return history.Counter()

    monkeypatch.setattr(history, "download_assets", fake_download)
    alice = {**ALICE, "recipients": [{"id": "71", "username": "alice", "avatar": "aaa"}]}
    group = {**GROUP, "recipients": [{"id": "72", "username": "bob", "avatar": "bbb"}, {"id": "73", "username": "carol"}]}
    write_log(tmp_path, "600", [message(2000, channel_id="600"), message(2001, channel_id="600")], label="groupDM")
    install(monkeypatch, listing=(alice, group))
    assert run(monkeypatch) == 0
    assert len(calls) == 1, "one bar and one summary line for the whole run, not one per DM"
    assert any("71/aaa" in rel for rel in calls[0]) and any("72/bbb" in rel for rel in calls[0])
