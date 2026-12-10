"""History: what servers, channels, roles and people looked like, recorded only when it changes."""

import json
import sys

import httpx
import pytest

from discord_message_retriever import dms, history, logfile, merge, retriever, topup, versions

from .conftest import exit_code, message, paging_handler, snowflake_at


def records(path, kind=None):
    return [r for r in history.iter_records(path) if kind is None or r["kind"] == kind]


def author(user_id="71", username="xeo", avatar="abc", **extra):
    return {"id": user_id, "username": username, "global_name": username.title(), "avatar": avatar, "discriminator": "0", **extra}


def message_by(message_id, user, channel_id="100", **extra):
    return {**message(message_id, channel_id=channel_id), "author": user, **extra}


# --- the file ----------------------------------------------------------------------


def test_an_unchanged_thing_is_recorded_once_across_runs(tmp_path):
    channel = {"id": "100", "type": 0, "name": "general", "topic": "hi"}
    with history.History("1", tmp_path) as h:
        assert h.observe("channel", "100", channel)
        assert not h.observe("channel", "100", channel)
    with history.History("1", tmp_path) as h:
        assert not h.observe("channel", "100", dict(channel)), "a reopened file remembers"
        assert h.observe("channel", "100", {**channel, "name": "general-chat"})
    names = [r["data"]["name"] for r in records(history.history_path("1", tmp_path))]
    assert names == ["general", "general-chat"]


def test_fields_that_move_on_every_fetch_are_not_a_change(tmp_path):
    with history.History("1", tmp_path) as h:
        h.observe("channel", "100", {"id": "100", "name": "general", "last_message_id": "5"})
        assert not h.observe("channel", "100", {"id": "100", "name": "general", "last_message_id": "9"})
        h.observe("guild", "1", {"id": "1", "name": "G", "approximate_member_count": 10})
        assert not h.observe("guild", "1", {"id": "1", "name": "G", "approximate_member_count": 11})


def test_a_complete_listing_records_what_disappeared_and_what_came_back(tmp_path):
    path = history.history_path("1", tmp_path)
    with history.History("1", tmp_path) as h:
        h.observe_channels([{"id": "100", "name": "a"}, {"id": "200", "name": "b"}])
    with history.History("1", tmp_path) as h:
        h.observe_channels([{"id": "100", "name": "a"}])
    with history.History("1", tmp_path) as h:
        h.observe_channels([{"id": "100", "name": "a"}, {"id": "200", "name": "b"}])
    about_200 = [r for r in records(path) if r["id"] == "200"]
    assert [bool(r.get("absent")) for r in about_200] == [False, True, False]


def test_threads_are_never_marked_absent(tmp_path):
    """No thread listing is complete (private archived threads are not listed at all)."""
    path = history.history_path("1", tmp_path)
    with history.History("1", tmp_path) as h:
        h.observe_threads([{"id": "900", "name": "t"}])
    with history.History("1", tmp_path) as h:
        h.observe_threads([])
    assert not any(r.get("absent") for r in records(path))


def test_the_guild_object_gives_roles_emojis_and_stickers_their_own_records(tmp_path):
    guild = {
        "id": "1",
        "name": "G",
        "icon": "i1",
        "roles": [{"id": "10", "name": "mod", "color": 5}],
        "emojis": [{"id": "20", "name": "pog", "animated": False}],
        "stickers": [{"id": "30", "name": "wave", "format_type": 1}],
    }
    with history.History("1", tmp_path) as h:
        h.observe_guild(guild)
    path = history.history_path("1", tmp_path)
    assert {r["kind"] for r in records(path)} == {"guild", "role", "emoji", "sticker"}
    (stored,) = records(path, "guild")
    assert "roles" not in stored["data"], "kept once, as their own records"


def test_a_dm_records_its_members_by_id_and_each_profile_separately(tmp_path):
    channel = {"id": "600", "type": 3, "name": None, "recipients": [author("71"), author("72", "bob")]}
    with history.History("600", tmp_path) as h:
        h.observe_dm(channel)
    path = history.history_path("600", tmp_path)
    (dm,) = records(path, "dm")
    assert dm["data"]["recipients"] == ["71", "72"]
    assert {r["id"] for r in records(path, "user")} == {"71", "72"}


def test_profiles_come_from_authors_mentions_and_replied_to_authors(tmp_path):
    reply = message_by(2, author("71"), mentions=[author("72", "bob")], referenced_message=message_by(1, author("73", "carol")))
    webhook = message_by(3, author("999", "Captain Hook"), webhook_id="999")
    with history.History("1", tmp_path) as h:
        h.observe_message(reply)
        h.observe_message(webhook)
    assert {r["id"] for r in records(history.history_path("1", tmp_path), "user")} == {"71", "72", "73"}


def test_a_new_avatar_is_a_new_snapshot_and_a_repeat_is_not(tmp_path):
    with history.History("1", tmp_path) as h:
        for avatar in ("one", "one", "two", "two"):
            h.observe_message(message_by(1, author(avatar=avatar)))
    assert [r["data"]["avatar"] for r in records(history.history_path("1", tmp_path), "user")] == ["one", "two"]


# --- the images ---------------------------------------------------------------------


def test_images_are_asked_for_at_full_size_and_animated_when_they_are():
    user = {"kind": "user", "id": "71", "data": {"avatar": "a_moving", "avatar_decoration_data": {"asset": "deco"}}}
    jobs = dict(history.asset_jobs(user))
    assert jobs["avatars/71/a_moving.gif"].endswith("?size=4096")
    assert "avatar-decoration-presets/deco.png" in jobs
    static = dict(history.asset_jobs({"kind": "user", "id": "71", "data": {"avatar": "still"}}))
    assert list(static) == ["avatars/71/still.png"]
    guild = dict(history.asset_jobs({"kind": "guild", "id": "1", "data": {"icon": "i", "banner": "b"}}))
    assert set(guild) == {"icons/1/i.png", "banners/1/b.png"}
    assert history.asset_jobs({"kind": "role", "id": "10", "data": {"icon": "r"}}) == [
        ("role-icons/10/r.png", "https://cdn.discordapp.com/role-icons/10/r.png?size=4096")
    ]


def test_assets_are_saved_once_and_a_missing_one_is_never_asked_for_again(tmp_path):
    asked = []

    def cdn(request):
        asked.append(request.url.path)
        return httpx.Response(200, content=b"png") if "here" in request.url.path else httpx.Response(404)

    client = httpx.Client(transport=httpx.MockTransport(cdn))
    jobs = [
        ("avatars/1/here.png", "https://cdn.example/avatars/1/here.png"),
        ("avatars/1/gone.png", "https://cdn.example/avatars/1/gone.png"),
    ]
    counts = history.download_assets(jobs, tmp_path, client=client)
    assert (counts["saved"], counts["gone"]) == (1, 1)
    assert (tmp_path / "avatars/1/here.png").read_bytes() == b"png"
    assert history.download_assets(jobs, tmp_path, client=client) == {}
    assert len(asked) == 2, "neither the saved one nor the missing one is fetched twice"


# --- backfill ------------------------------------------------------------------------


def test_backfill_dates_each_snapshot_no_earlier_than_the_log_was_taken(tmp_path):
    old = tmp_path / "discord_log_1_g_2025-01-01_00_00_00.jsonl"
    new = tmp_path / "discord_log_1_g_2026-06-01_00_00_00.jsonl"
    posted = {"timestamp": "2024-05-05T10:00:00+00:00"}
    old.write_text(json.dumps(message_by(1, author(avatar="first"), **posted)) + "\n")
    new.write_text(json.dumps(message_by(1, author(avatar="second"), **posted)) + "\n")
    h = history.History("1", tmp_path / "history")
    assert history.backfill_log(old, h) == 1
    assert history.backfill_log(new, h) == 1
    assert history.backfill_log(new, h) == 0, "a re-run adds nothing"
    h.close()
    snaps = [(r["seen"], r["data"]["avatar"]) for r in records(h.path, "user")]
    assert snaps == [("2025-01-01T00:00:00Z", "first"), ("2026-06-01T00:00:00Z", "second")]


def test_backfill_command_reads_logs_and_saves_their_images(tmp_path, monkeypatch):
    log = tmp_path / "discord_log_1_g_2025-01-01_00_00_00.jsonl"
    log.write_text(json.dumps(message_by(1, author(avatar="pic"), timestamp="2024-01-01T00:00:00+00:00")) + "\n")
    monkeypatch.setattr(
        history, "make_client", lambda: httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(200, content=b"img")))
    )
    monkeypatch.setattr(
        sys, "argv", ["discord-history-backfill", str(log), "--history-dir", str(tmp_path / "h"), "--asset-dir", str(tmp_path / "a")]
    )
    assert exit_code(history.backfill_main) == 0
    assert (tmp_path / "a/avatars/71/pic.png").read_bytes() == b"img"
    assert records(history.history_path("1", tmp_path / "h"), "user")


# --- versions of a message ------------------------------------------------------------


def test_a_re_signed_url_or_new_reaction_is_not_a_new_version():
    first = {**message(1), "attachments": [{"id": "5", "url": "https://cdn.discordapp.com/a/5/x.png?ex=1&is=2&hm=3"}]}
    refetched = {
        **first,
        "attachments": [{"id": "5", "url": "https://cdn.discordapp.com/a/5/x.png?ex=9&is=8&hm=7"}],
        "reactions": [{"count": 4}],
        "author": author(avatar="new"),
    }
    assert versions.signature(first) == versions.signature(refetched)
    assert versions.signature(first) != versions.signature({**first, "content": "edited", "edited_timestamp": "x"})


def test_versions_file_sits_beside_its_log():
    assert versions.versions_path("logs/discord_log_1_x.jsonl.zst").name == "discord_log_1_x.versions.jsonl.zst"


def test_the_merge_keeps_every_earlier_version_of_an_edited_message(tmp_path):
    def write(name, items):
        path = tmp_path / f"discord_log_1_{name}_2026-01-01_00_00_00.jsonl"
        path.write_text("".join(json.dumps(m) + "\n" for m in items))
        return path

    a = write("a", [message(5, content="v1"), message(6)])
    b = write("b", [message(5, content="v2"), message(7)])
    c = write("c", [message(5, content="v2"), message(8)])  # same as b: not another version
    output = tmp_path / "discord_log_1_merged_2026-01-01_00_00_00.jsonl.zst"
    result = merge.merge_logs([a, b, c], output, tmp_dir=tmp_path)
    assert {m["id"]: m["content"] for m in logfile.iter_log(output)}["5"] == "v2"
    assert result.versions == 1
    assert [m["content"] for m in logfile.iter_log(versions.versions_path(output))] == ["v1"]


def test_a_merge_without_edits_writes_no_versions_file(tmp_path):
    a = tmp_path / "discord_log_1_a_2026-01-01_00_00_00.jsonl"
    a.write_text(json.dumps(message(5)) + "\n")
    output = tmp_path / "discord_log_1_merged_2026-01-01_00_00_00.jsonl.zst"
    assert merge.merge_logs([a], output, tmp_dir=tmp_path).versions == 0
    assert not versions.versions_path(output).exists()


# --- a run records history ------------------------------------------------------------


GUILD = {"id": "1", "name": "TestGuild", "icon": None, "roles": [{"id": "10", "name": "mod"}], "emojis": [], "stickers": []}


def test_a_guild_run_records_the_guild_its_channels_and_who_posted(monkeypatch, tmp_path):
    live = [message_by(1000 + i, author("71")) for i in range(3)]
    pager = paging_handler(live)

    def handler(request):
        path = request.url.path
        if path.endswith("/guilds/1"):
            return httpx.Response(200, json=GUILD)
        if path.endswith("/guilds/1/channels"):
            return httpx.Response(200, json=[{"id": "100", "type": 0, "name": "general"}])
        return pager(request)

    monkeypatch.setattr(retriever, "build_client", lambda token: httpx.Client(transport=httpx.MockTransport(handler), timeout=5))
    monkeypatch.setenv("DISCORD_TOKEN", "test")
    monkeypatch.setattr("sys.argv", ["prog", "1", "json", "guild", "--no-download-avatars"])
    assert exit_code(retriever.main) == 0
    path = history.history_path("1", tmp_path / "history")
    assert {r["kind"] for r in records(path)} == {"guild", "role", "channel", "user"}
    (user,) = records(path, "user")
    assert user["data"]["username"] == "xeo"


def test_the_dm_backup_writes_a_history_per_conversation(monkeypatch, tmp_path):
    dm = {"id": "500", "type": 1, "last_message_id": "1002", "recipients": [author("71")]}
    pager = paging_handler([message_by(1000, author("71"), channel_id="500")])

    def handler(request):
        if request.url.path.endswith("/users/@me/channels"):
            return httpx.Response(200, json=[dm])
        return pager(request)

    monkeypatch.setattr(retriever, "build_client", lambda token: httpx.Client(transport=httpx.MockTransport(handler), timeout=5))
    monkeypatch.setenv("DISCORD_TOKEN", "test")
    monkeypatch.setattr("sys.argv", ["discord-dm-backup", "--no-download-avatars"])
    assert exit_code(dms.main) == 0
    path = history.history_path("500", tmp_path / "history")
    assert {r["kind"] for r in records(path)} == {"dm", "user"}


# --- the top-up recheck ---------------------------------------------------------------


def recent_log(tmp_path, items):
    path = tmp_path / "discord_log_100_general_2026-01-01_00_00_00.jsonl"
    path.write_text("".join(json.dumps(m) + "\n" for m in items))
    return path


def run_topup(monkeypatch, live, log, *flags):
    handler = paging_handler(live)

    def with_channel(request):
        if request.url.path.endswith("/channels/100"):
            return httpx.Response(
                200, json={"id": "100", "type": 0, "name": "general", "last_message_id": str(max(int(m["id"]) for m in live))}
            )
        return handler(request)

    monkeypatch.setattr(
        topup, "build_client", lambda token, data_dir=None: httpx.Client(transport=httpx.MockTransport(with_channel), timeout=5)
    )
    monkeypatch.setenv("DISCORD_TOKEN", "test")
    monkeypatch.setattr("sys.argv", ["prog", str(log), *flags])
    return exit_code(topup.main)


def test_the_recheck_appends_edits_and_missed_messages_and_records_deletions(monkeypatch, tmp_path):
    ids = [snowflake_at(days) for days in (2.0, 1.5, 1.0, 0.5)]
    logged = [message(ids[0], content="original"), message(ids[1], content="doomed"), message(ids[3], content="same")]
    live = [message(ids[0], content="edited"), message(ids[2], content="missed"), message(ids[3], content="same")]
    log = recent_log(tmp_path, logged)
    assert run_topup(monkeypatch, live, log) == 0
    lines = [json.loads(line) for line in log.read_text().splitlines()]
    assert [(m["id"], m["content"]) for m in lines[len(logged) :]] == [(str(ids[0]), "edited"), (str(ids[2]), "missed")]
    deleted = records(history.history_path("100", tmp_path / "history"), "message-deleted")
    assert [r["id"] for r in deleted] == [str(ids[1])]


def test_the_recheck_leaves_messages_older_than_its_window_alone(monkeypatch, tmp_path):
    old, recent = snowflake_at(5), snowflake_at(1)
    log = recent_log(tmp_path, [message(old, content="original"), message(recent)])
    assert run_topup(monkeypatch, [message(old, content="edited later"), message(recent)], log) == 0
    assert len(log.read_text().splitlines()) == 2, "5 days ago is outside the default 3-day window"


def test_the_recheck_can_be_turned_off(monkeypatch, tmp_path):
    ids = [snowflake_at(1), snowflake_at(0.5)]
    log = recent_log(tmp_path, [message(ids[0], content="original"), message(ids[1])])
    assert run_topup(monkeypatch, [message(ids[0], content="edited"), message(ids[1])], log, "--recheck-days", "0") == 0
    assert len(log.read_text().splitlines()) == 2


@pytest.mark.parametrize("days", [3])
def test_a_second_topup_does_not_record_the_same_deletion_again(monkeypatch, tmp_path, days):
    ids = [snowflake_at(1), snowflake_at(0.5)]
    log = recent_log(tmp_path, [message(ids[0]), message(ids[1])])
    live = [message(ids[1])]
    assert run_topup(monkeypatch, live, log) == 0
    assert run_topup(monkeypatch, live, log) == 0
    assert len(records(history.history_path("100", tmp_path / "history"), "message-deleted")) == 1
