"""Top-ups: fetch what is new, never re-fetch what is already logged."""

import datetime
import errno
import fcntl
import json
import os
import re
import signal
import threading
import time

import httpx
import pytest

from discord_message_retriever import attachments, dormancy, emotes, logfile, retriever, topup

from .conftest import (
    blob_for,
    make_image_bytes,
    message,
    paging_handler,
    read_log_text,
    snowflake_at,
    thread_object,
)

LOGGED = [message(i) for i in range(1000, 1100)]


def write_log(tmp_path, messages, name="log.jsonl"):
    path = tmp_path / name
    with path.open("w") as fh:
        for msg in messages:
            fh.write(json.dumps(msg) + "\n")
    return path


# --- working out where the log left off ----------------------------------------------


def test_latest_by_channel_finds_the_high_water_mark():
    messages = [message(i, channel_id="10") for i in (500, 900, 700)]
    messages += [message(i, channel_id="20") for i in (100, 300)]
    assert logfile.latest_by_channel(messages) == {"10": 900, "20": 300}


def test_latest_is_unaffected_by_log_ordering():
    forwards = logfile.latest_by_channel([message(i) for i in range(1000, 1010)])
    backwards = logfile.latest_by_channel([message(i) for i in range(1009, 999, -1)])
    assert forwards == backwards


def test_scan_log_streams_the_high_water_marks(tmp_path):
    """One pass, no materialised log: just the count and each channel's newest id."""
    messages = [message(i, channel_id="10") for i in (500, 900, 700)]
    messages += [message(i, channel_id="20") for i in (100, 300)]
    path = write_log(tmp_path, messages)

    total, latest = logfile.scan_log(path)

    assert total == 5
    assert latest == {"10": 900, "20": 300}


def test_scan_log_rejects_an_unusable_log(tmp_path):
    path = tmp_path / "junk.jsonl"
    path.write_text("junk\n")
    with pytest.raises(SystemExit):
        logfile.scan_log(str(path))


def test_scan_log_skips_lines_that_only_look_like_messages(tmp_path):
    """Valid JSON that is not a usable message must cost its line, not the run.

    A JSON string containing "id" and "channel_id" passes an `in` check by substring;
    a non-numeric id would crash the cursor arithmetic hours later. Both are junk.
    """
    path = tmp_path / "log.jsonl"
    lines = [
        json.dumps(message(1000)),
        '"idchannel_id"',
        json.dumps({"id": "not-a-number", "channel_id": "100"}),
        json.dumps({"id": None, "channel_id": "100"}),
    ]
    path.write_text("\n".join(lines) + "\n")

    total, latest = logfile.scan_log(str(path))

    assert (total, latest) == (1, {"100": 1000})


# --- fetching only what is new -------------------------------------------------------


def test_only_newer_messages_are_fetched(mock_api):
    live = LOGGED + [message(i) for i in range(1100, 1150)]
    mock_api(paging_handler(live))

    count, status = topup.topup_channel("100", after_id=1099)

    assert status == "ok"
    assert count == 50, "should fetch the 50 new ones, not all 150"
    queued = [json.loads(retriever.write_queue.get()) for _ in range(count)]
    assert [int(m["id"]) for m in queued] == list(range(1100, 1150))


def test_nothing_new_fetches_nothing(mock_api):
    mock_api(paging_handler(list(LOGGED)))
    count, status = topup.topup_channel("100", after_id=1099)

    assert (count, status) == (0, "ok")
    assert retriever.write_queue.empty()


def test_topping_up_twice_is_idempotent(mock_api):
    """The second run must find nothing, or repeated top-ups would duplicate history."""
    live = LOGGED + [message(i) for i in range(1100, 1120)]
    mock_api(paging_handler(live))

    first, _ = topup.topup_channel("100", after_id=1099)
    fetched = [json.loads(retriever.write_queue.get()) for _ in range(first)]

    # Feed the first run's output back in, exactly as appending to the log would.
    new_high_water = logfile.latest_by_channel(LOGGED + fetched)["100"]
    second, _ = topup.topup_channel("100", after_id=new_high_water)

    assert first == 20
    assert second == 0, "a second top-up must not re-fetch anything"


def test_no_access_is_reported_without_failing_the_run(mock_api):
    mock_api(paging_handler(list(LOGGED), denied={"100"}))
    count, status = topup.topup_channel("100", after_id=1099)
    assert (count, status) == (0, "no-access")


def test_api_failure_is_reported_as_truncated(mock_api):
    live = LOGGED + [message(i) for i in range(1100, 1400)]
    mock_api(paging_handler(live, die_after_pages=1))

    count, status = topup.topup_channel("100", after_id=1099)

    assert status == "truncated", "an incomplete top-up must not look successful"
    assert count > 0, "whatever was fetched is still kept"


# --- estimating how much is new ------------------------------------------------------


def test_plan_estimates_only_what_is_new(mock_api):
    """The cursor bounds the search, so the estimate covers new messages, not the log."""
    live = LOGGED + [message(i) for i in range(1100, 1130)]
    mock_api(paging_handler(live))

    plan, estimated, _ = topup.plan_targets({"100": (1099, None)})

    assert estimated == 30, "should count what is past the cursor, not all 130"
    assert [(cid, after, note) for cid, after, note, _ in plan] == [("100", 1099, None)]


def test_plan_estimate_tracks_the_cursor(mock_api):
    """A cursor further along must estimate less, or it is not using min_id at all."""
    live = LOGGED + [message(i) for i in range(1100, 1130)]
    mock_api(paging_handler(live))

    _, from_far_back, _ = topup.plan_targets({"100": (1049, False)})
    _, from_recent, _ = topup.plan_targets({"100": (1119, False)})

    assert from_far_back == 80
    assert from_recent == 10


def test_plan_reports_nothing_when_there_is_nothing_new(mock_api, captured_logs):
    """An idle channel is a real answer, not a missing one - it must not be apologised for."""
    mock_api(paging_handler(list(LOGGED)))
    _, estimated, _ = topup.plan_targets({"100": (1099, False)})

    assert estimated == 0
    assert not any("No estimate" in line for line in captured_logs)


def test_plan_says_so_when_a_count_could_not_be_obtained(mock_api, captured_logs):
    """The distinction only earns its keep if the restricted case is still reported.

    The cursor sits below the channel's newest message on purpose: an up-to-date
    channel would skip the search as idle and never reach the restriction.
    """

    def handler(request):
        if "/messages/search" in str(request.url):
            return httpx.Response(403)
        return paging_handler(list(LOGGED))(request)

    mock_api(handler)
    topup.plan_targets({"100": (1090, False)})

    assert any("No estimate" in line for line in captured_logs)


def test_plan_survives_a_channel_whose_search_is_restricted(mock_api):
    """Search needs permissions listing does not; a missing count must not stop the run."""

    def handler(request):
        if "/messages/search" in str(request.url):
            return httpx.Response(403)
        return paging_handler(LOGGED + [message(1100)])(request)

    mock_api(handler)
    plan, estimated, _ = topup.plan_targets({"100": (1099, False)})

    assert estimated == 0, "an unavailable count reads as unknown, and the bar goes unbounded"
    assert len(plan) == 1, "the channel is still queued for fetching"


def test_plan_does_not_search_a_channel_with_no_guild(mock_api):
    """Without a guild there is no search URL to build, so it must not try."""
    searched = []

    def handler(request):
        url = str(request.url)
        if "/messages/search" in url:
            searched.append(url)
            return httpx.Response(200, json={"total_results": 5})
        if "/channels/" in url and "/messages" not in url:
            return httpx.Response(200, json={"name": "orphan"})  # no guild_id
        return httpx.Response(200, json=[])

    mock_api(handler)
    _, estimated, _ = topup.plan_targets({"100": (1099, False)})

    assert searched == []
    assert estimated == 0


def test_estimate_is_only_a_hint_and_never_limits_the_fetch(mock_api):
    """An undercounting search must not stop messages being fetched."""

    def handler(request):
        if "/messages/search" in str(request.url):
            return httpx.Response(200, json={"total_results": 1})  # badly wrong
        return paging_handler(LOGGED + [message(i) for i in range(1100, 1130)])(request)

    mock_api(handler)
    _, estimated, _ = topup.plan_targets({"100": (1099, False)})
    count, status = topup.topup_channel("100", after_id=1099)

    assert estimated == 1
    assert (count, status) == (30, "ok"), "all 30 arrive regardless of the estimate"


# --- idle channels skip the search ---------------------------------------------------


def searching_handler(inner):
    """Wrap a handler, capturing every search URL it is asked for."""
    searched = []

    def handler(request):
        url = str(request.url)
        if "/messages/search" in url:
            searched.append(url)
        return inner(request)

    return handler, searched


def test_idle_channel_skips_the_search_but_is_still_planned(mock_api):
    """last_message_id at the cursor means the search could only answer 0 - skip it."""
    handler, searched = searching_handler(paging_handler(list(LOGGED)))
    mock_api(handler)

    plan, estimated, _ = topup.plan_targets({"100": (1099, False)})

    assert searched == [], "nothing new, so the search must not be spent"
    assert estimated == 0
    assert [(cid, after) for cid, after, _, _ in plan] == [("100", 1099)]


def test_an_active_channel_is_still_searched(mock_api):
    handler, searched = searching_handler(paging_handler(LOGGED + [message(1100)]))
    mock_api(handler)

    _, estimated, _ = topup.plan_targets({"100": (1099, False)})

    assert len(searched) == 1
    assert estimated == 1


def test_a_stale_idle_verdict_cannot_lose_messages(mock_api):
    """last_message_id is a hint for the estimate, never a gate on the fetch."""
    live = LOGGED + [message(i) for i in range(1100, 1106)]

    def describe_lies(request):
        url = str(request.url)
        if "/channels/" in url and "/messages" not in url:
            # A stale channel object: it claims nothing past the cursor.
            return httpx.Response(200, json={"name": "stale", "guild_id": "1", "last_message_id": "1099"})
        return paging_handler(live)(request)

    handler, searched = searching_handler(describe_lies)
    mock_api(handler)

    plan, estimated, _ = topup.plan_targets({"100": (1099, False)})
    count, status = topup.topup_channel("100", after_id=1099)

    assert searched == [] and estimated == 0, "the stale hint reads as nothing new"
    assert len(plan) == 1, "but the channel is still fetched"
    assert (count, status) == (6, "ok"), "and the fetch is the ground truth"


def test_recheck_all_forces_the_search_on_idle_channels(mock_api):
    handler, searched = searching_handler(paging_handler(list(LOGGED)))
    mock_api(handler)

    topup.plan_targets({"100": (1099, False)}, recheck_all=True)

    assert len(searched) == 1, "--recheck-all must distrust the idle shortcut too"


def test_idle_skip_is_reported_not_silent(mock_api, captured_logs):
    mock_api(paging_handler(list(LOGGED)))
    topup.plan_targets({"100": (1099, False)})

    assert any("had nothing new since the log" in line for line in captured_logs)
    assert not any("No estimate" in line for line in captured_logs), "an idle channel is a real answer, not a restricted search"


def test_missing_last_message_id_falls_back_to_searching(mock_api, captured_logs):
    """Absent or null means "no idea", and no idea must cost what it always cost."""

    def describe_without_field(request):
        url = str(request.url)
        if "/channels/" in url and "/messages" not in url:
            return httpx.Response(200, json={"name": "chan", "guild_id": "1"})
        return paging_handler(list(LOGGED))(request)

    handler, searched = searching_handler(describe_without_field)
    mock_api(handler)

    plan, estimated, _ = topup.plan_targets({"100": (1099, False)})

    assert len(searched) == 1, "without the hint the search is the only source of a count"
    assert estimated == 0
    assert len(plan) == 1
    assert not any("No estimate" in line for line in captured_logs), "search answered 0, which is a real answer and needs no apology"


def test_an_idle_dm_skips_the_search_too(mock_api):
    """DM search uses a different URL shape; neither shape may be requested."""

    def dm_describe(request):
        url = str(request.url)
        if "/channels/" in url and "/messages" not in url:
            return httpx.Response(
                200,
                json={
                    "type": 1,
                    "recipients": [{"username": "bob"}],
                    "last_message_id": "1099",
                },
            )
        return httpx.Response(200, json=[])

    handler, searched = searching_handler(dm_describe)
    mock_api(handler)

    plan, estimated, _ = topup.plan_targets({"100": (1099, False)})

    assert searched == []
    assert (estimated, len(plan)) == (0, 1)


def test_end_to_end_idle_run_never_touches_the_search(monkeypatch, tmp_path):
    """The point of the feature: a run over an up-to-date log spends zero searches."""
    inner = paging_handler(list(LOGGED))

    def with_guild_name(request):
        url = str(request.url)
        if "/guilds/" in url and "/channels" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return inner(request)

    handler, searched = searching_handler(with_guild_name)
    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0
    assert searched == []


# --- discovering channels added since the log ----------------------------------------


def test_new_channels_are_found_and_read_from_the_start(mock_api):
    def handler(request):
        url = str(request.url)
        if url.split("?")[0].endswith("/threads/active"):
            return httpx.Response(200, json={"threads": []})
        if "/guilds/" in url and "/channels" in url:
            return httpx.Response(200, json=[{"id": "100", "type": 0}, {"id": "555", "type": 0}])
        if "/channels/" in url and "/messages" not in url:
            return httpx.Response(200, json={"name": "chan", "guild_id": "77"})
        return httpx.Response(200, json=[])

    mock_api(handler)
    guild_id, new, failures, *_ = topup.discover_new_channels(["100"])

    assert guild_id == "77"
    assert new == ["555"], "only the channel missing from the log"
    assert failures == []


def test_discovery_includes_threads_the_log_has_never_seen(mock_api):
    def handler(request):
        url = str(request.url)
        if url.split("?")[0].endswith("/threads/active"):
            return httpx.Response(200, json={"threads": [{"id": "900", "parent_id": "100"}]})
        if "/guilds/" in url and "/channels" in url:
            return httpx.Response(200, json=[{"id": "100", "type": 0}])
        if "/channels/" in url and "/messages" not in url:
            return httpx.Response(200, json={"name": "chan", "guild_id": "77"})
        return httpx.Response(200, json=[])

    mock_api(handler)
    guild_id, new, failures, *_ = topup.discover_new_channels(["100"])

    assert new == ["900"], "the thread counts as new; the logged channel does not"
    assert failures == []


def test_discovery_reports_a_failed_listing_instead_of_shrugging(mock_api):
    """A listing that failed must not read as a guild with nothing new in it."""

    def handler(request):
        url = str(request.url)
        if "/guilds/" in url and "/channels" in url:
            return httpx.Response(500)
        if url.split("?")[0].endswith("/threads/active"):
            return httpx.Response(200, json={"threads": []})
        if "/channels/" in url and "/messages" not in url:
            return httpx.Response(200, json={"name": "chan", "guild_id": "77"})
        return httpx.Response(200, json=[])

    mock_api(handler)
    guild_id, new, failures, *_ = topup.discover_new_channels(["100"])

    assert guild_id == "77"
    assert new == []
    assert failures, "the caller must learn the listing failed"


def test_discovery_degrades_gracefully_without_a_guild(mock_api):
    mock_api(lambda request: httpx.Response(200, json={"name": "dm"}))  # no guild_id
    assert topup.discover_new_channels(["100"]) == (None, [], [], {}, set(), None)


def guild_with_three_channels(urls=None):
    """A fake guild whose channels 100, 200 and 300 each hold messages; 100 has a thread."""
    live = [message(i, channel_id="100") for i in range(1000, 1105)]
    live += [message(i, channel_id="200") for i in range(2000, 2010)]
    live += [message(i, channel_id="300") for i in range(3000, 3010)]
    live += [message(i, channel_id="150") for i in range(1500, 1503)]
    pager = paging_handler(live)

    def handler(request):
        url = str(request.url)
        if urls is not None:
            urls.append(url)
        if url.split("?")[0].endswith("/threads/active"):
            return httpx.Response(200, json={"threads": [thread_object("150", parent_id="100", last_message_id="1502")]})
        if "/guilds/" in url and url.split("?")[0].endswith("/channels"):
            listing = [{"id": cid, "type": 0, "name": f"chan-{cid}", "last_message_id": last} for cid, last in CHANNELS]
            return httpx.Response(200, json=listing)
        return pager(request)

    return handler


CHANNELS = [("100", "1104"), ("200", "2009"), ("300", "3009")]


def test_topping_up_a_one_channel_log_stays_inside_that_channel(monkeypatch, tmp_path):
    """A log taken with `<channel> json channel` is that channel and its threads.

    Discovery used to treat every other channel in the guild as "not in the log yet" and
    read each from its creation, so one top-up turned a single-channel archive into the
    whole guild.
    """
    install_topup_client(monkeypatch, guild_with_three_channels())
    log = write_log(tmp_path, LOGGED, name="discord_log_100_general_2026-01-01_00_00_00.jsonl")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0
    channels = {json.loads(line)["channel_id"] for line in read_log_text(log).splitlines()}
    assert channels == {"100", "150"}, "the channel and its thread, and nothing else in the guild"


@pytest.mark.parametrize("name", ["discord_log_1_TestGuild_2026-01-01_00_00_00.jsonl", "renamed.jsonl"])
def test_a_guild_log_still_discovers_the_whole_guild(monkeypatch, tmp_path, name):
    """Named for the guild, or renamed so the name says nothing, a log covers the guild."""
    install_topup_client(monkeypatch, guild_with_three_channels())
    log = write_log(tmp_path, LOGGED, name=name)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0
    channels = {json.loads(line)["channel_id"] for line in read_log_text(log).splitlines()}
    assert channels == {"100", "150", "200", "300"}


def test_planning_asks_nothing_about_a_channel_the_listings_described(monkeypatch, tmp_path):
    """The guild and thread listings are fetched on every run and carry each channel's
    name and newest message id, so asking for every channel again by id only repeated
    them: over a third of a quiet run's requests."""
    urls = []
    install_topup_client(monkeypatch, guild_with_three_channels(urls))
    log = write_log(tmp_path, LOGGED, name="discord_log_1_TestGuild_2026-01-01_00_00_00.jsonl")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0
    described = [u for u in urls if re.search(r"/channels/\d+$", u)]
    assert described == ["https://discord.com/api/v9/channels/100"], "only the one lookup that finds the guild"
    assert not any(re.search(r"/guilds/\d+$", u) for u in urls), "the guild's name is only needed by --no-append"


# --- end to end ----------------------------------------------------------------------


@pytest.fixture
def topup_api(monkeypatch):
    live = LOGGED + [message(i) for i in range(1100, 1130)]

    def handler(request):
        url = str(request.url)
        if "/guilds/" in url and "/channels" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return paging_handler(live)(request)

    # topup imports build_client by name, so the binding to patch lives on topup.
    monkeypatch.setattr(
        topup,
        "build_client",
        lambda token, data_dir=None: httpx.Client(transport=httpx.MockTransport(handler), timeout=5),
    )
    monkeypatch.setenv("DISCORD_TOKEN", "test")


@pytest.fixture
def topup_api_nothing_new(monkeypatch):
    """A fake Discord holding exactly what the log already has, and nothing more."""

    def handler(request):
        url = str(request.url)
        if "/guilds/" in url and "/channels" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return paging_handler(list(LOGGED))(request)

    install_topup_client(monkeypatch, handler)


def run_topup():
    try:
        topup.main()
    except SystemExit as exc:
        return exc.code or 0
    return 0


def test_data_dir_is_forwarded_to_the_client_identity(monkeypatch, tmp_path):
    """--data-dir moves the request identity and cookies too, not only the backoff and
    schedule, so every piece of machine-local state relocates together."""
    seen = {}

    def handler(request):
        if "/guilds/" in str(request.url) and "/channels" not in str(request.url):
            return httpx.Response(200, json={"name": "TestGuild"})
        return paging_handler(LOGGED)(request)

    def fake_build_client(token, data_dir=None):
        seen["data_dir"] = data_dir
        return httpx.Client(transport=httpx.MockTransport(handler), timeout=5)

    monkeypatch.setattr(topup, "build_client", fake_build_client)
    monkeypatch.setenv("DISCORD_TOKEN", "test")

    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log), "--data-dir", "custom_state"])

    assert run_topup() == 0
    assert seen["data_dir"] == "custom_state"


def test_topup_fetches_attachments_for_the_new_messages(monkeypatch, tmp_path, stub_download, threaded_pool):
    """A top-up is a live fetch, so its URLs are freshly signed - same as the retriever."""
    newest = message(1100)
    newest["attachments"] = [
        {
            "id": "77",
            "url": "https://cdn.discordapp.com/attachments/100/77/pic.png",
            "filename": "pic.png",
            "content_type": "image/png",
            "size": 100,
        }
    ]
    live = LOGGED + [newest]

    def handler(request):
        if "/guilds/" in str(request.url) and "/channels" not in str(request.url):
            return httpx.Response(200, json={"name": "TestGuild"})
        return paging_handler(live)(request)

    monkeypatch.setattr(
        topup,
        "build_client",
        lambda token, data_dir=None: httpx.Client(transport=httpx.MockTransport(handler), timeout=5),
    )
    monkeypatch.setenv("DISCORD_TOKEN", "test")

    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    calls = stub_download({newest["attachments"][0]["url"]: make_image_bytes()})
    monkeypatch.setattr(
        "sys.argv",
        ["prog", str(log), "--download-attachments", "--attachment-effort", "0"],
    )

    assert run_topup() == 0

    # Only the new message's attachment was fetched; the 100 already-logged ones were not
    # re-read, so nothing else could have been collected.
    assert len(calls) == 1
    outdir = tmp_path / attachments.DEFAULT_ATTACHMENT_DIR
    assert blob_for(make_image_bytes(), outdir).exists()


def test_topup_without_the_flag_fetches_no_attachments(topup_api, monkeypatch, tmp_path):
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0
    assert not (tmp_path / attachments.DEFAULT_ATTACHMENT_DIR).exists()


# --- emotes, which a top-up collects by default ---------------------------------------

EMOTE_ID = "957722431030722620"  # <:flushedbread:...>, a real id from logs/
PNG_BYTES = b"\x89PNG\r\n\x1a\n" + b"payload"


def emote_topup_client(monkeypatch, content):
    """Install a fake Discord whose one new message carries `content`."""
    live = LOGGED + [message(1100, content=content)]

    def handler(request):
        if "/guilds/" in str(request.url) and "/channels" not in str(request.url):
            return httpx.Response(200, json={"name": "TestGuild"})
        return paging_handler(live)(request)

    install_topup_client(monkeypatch, handler)


def test_topup_collects_emotes_with_no_flag_at_all(monkeypatch, tmp_path, stub_fetch):
    """The default. An archive kept up to date by top-ups keeps its images too.

    Without this, a log grown over a year of top-ups is a year of `<:name:id>` markup
    with nothing to render it, and the emotes only look fine because the first retrieval
    happened to collect them.
    """
    emote_topup_client(monkeypatch, f"new one <:flushedbread:{EMOTE_ID}>")
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    calls = stub_fetch({f"{emotes.EMOJI_CDN}/{EMOTE_ID}.png": PNG_BYTES})
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0
    assert (tmp_path / emotes.DEFAULT_EMOTE_DIR / f"flushedbread_{EMOTE_ID}.png").exists()
    assert len(calls) == 1


def test_topup_skips_an_emote_it_already_has(monkeypatch, tmp_path, stub_fetch, captured_logs):
    """The steady state of a repeated top-up: the same handful of emotes, every run.

    Keyed on the id alone, so the file already on disk counts even though the emote has
    been renamed since - which is the difference between one dict lookup per run and
    re-downloading the guild's whole emote set every time.

    The summary is asserted as well as the empty call list, because "no request was made"
    on its own is also what a run that never looked would report.
    """
    emote_topup_client(monkeypatch, f"again <:flushedbread:{EMOTE_ID}>")
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    (tmp_path / emotes.DEFAULT_EMOTE_DIR).mkdir()
    (tmp_path / emotes.DEFAULT_EMOTE_DIR / f"itsoldnamewas_{EMOTE_ID}.png").write_bytes(PNG_BYTES)
    calls = stub_fetch({f"{emotes.EMOJI_CDN}/{EMOTE_ID}.png": PNG_BYTES})
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0
    assert calls == [], "an emote already on disk was downloaded again"
    assert any(f"Emotes and stickers: {emotes.STATUS_EXISTS}=1" in line for line in captured_logs)


def test_topup_opting_out_collects_no_emotes(monkeypatch, tmp_path, stub_fetch):
    emote_topup_client(monkeypatch, f"new one <:flushedbread:{EMOTE_ID}>")
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    calls = stub_fetch({f"{emotes.EMOJI_CDN}/{EMOTE_ID}.png": PNG_BYTES})
    monkeypatch.setattr("sys.argv", ["prog", str(log), "--no-download-emotes"])

    assert run_topup() == 0
    assert calls == []
    assert not (tmp_path / emotes.DEFAULT_EMOTE_DIR).exists()


def test_a_topup_with_no_emotes_in_it_leaves_no_directories(topup_api, monkeypatch, tmp_path, stub_fetch):
    """What makes the default free: nothing is created until there is something to fetch."""
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    calls = stub_fetch({})
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0
    assert calls == []
    assert not (tmp_path / emotes.DEFAULT_EMOTE_DIR).exists()
    assert not (tmp_path / emotes.DEFAULT_STICKER_DIR).exists()


def test_no_append_writes_only_the_new_messages(topup_api, monkeypatch, tmp_path):
    """--no-append: a snapshot of what is new, with the log left exactly as it was."""
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log), "--no-append"])

    assert run_topup() == 0

    produced = [p for p in (tmp_path / retriever.DEFAULT_LOG_DIR).iterdir() if p.name.startswith("discord_topup_")]
    assert len(produced) == 1
    new_ids = [int(json.loads(line)["id"]) for line in read_log_text(produced[0]).splitlines()]
    assert new_ids == list(range(1100, 1130))
    assert log.read_text().count("\n") == 100, "the source log must be left untouched"


def test_end_to_end_grows_the_original_log_with_no_flag_at_all(topup_api, monkeypatch, tmp_path):
    """The default. Topping up a log means the log now holds what was topped up.

    Anything else leaves the cursor where it was, so the next run re-fetches the same
    messages into a second file, and the one after that into a third.
    """
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0

    assert not [p for p in tmp_path.iterdir() if p.name.startswith("discord_topup_")]
    ids = [int(json.loads(line)["id"]) for line in log.read_text().splitlines()]
    assert ids == list(range(1000, 1130)), "log should now run to the newest message"


def test_appended_log_is_a_valid_input_for_a_further_topup(topup_api, monkeypatch, tmp_path):
    """The output must be re-loadable, or top-ups could not chain."""
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])
    run_topup()

    reloaded = logfile.load_log(log)
    assert logfile.latest_by_channel(reloaded) == {"100": 1129}


def test_a_second_topup_run_fetches_nothing_at_all(monkeypatch, tmp_path):
    """Why appending is the default, stated as a cost: run twice, pay once.

    The cursor advanced with the first run, so the second has nothing to ask for. Without
    appending the log would still end at 1099 and the second run would re-fetch all
    thirty messages - the redundancy the default exists to remove.
    """
    live = LOGGED + [message(i) for i in range(1100, 1130)]
    fetched = []

    def handler(request):
        url = str(request.url)
        if "/guilds/" in url and "/channels" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        if "/messages" in url and "search" not in url:
            fetched.append(url)
        return paging_handler(live)(request)

    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0
    first_run_pages = len(fetched)
    assert first_run_pages, "the first run has to have fetched something to be worth re-running"

    ids_after_first = [int(json.loads(line)["id"]) for line in log.read_text().splitlines()]
    assert ids_after_first == list(range(1000, 1130))

    fetched.clear()
    assert run_topup() == 0

    assert [int(json.loads(line)["id"]) for line in log.read_text().splitlines()] == ids_after_first
    assert not any("after=1099" in url for url in fetched), "the second run re-read what the first already logged"


def test_append_repairs_a_log_whose_final_line_has_no_newline(topup_api, monkeypatch, tmp_path):
    """An interrupted writer can leave the last line unterminated; appending straight
    onto it would glue the first new message to it and corrupt both."""
    log = write_log(tmp_path, LOGGED)
    log.write_text(log.read_text().rstrip("\n"))
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log), "--append"])

    assert run_topup() == 0

    ids = [int(json.loads(line)["id"]) for line in log.read_text().splitlines()]
    assert ids == list(range(1000, 1130)), "every line parses; nothing was glued together"


def write_zstd_log(tmp_path, messages, name="log.jsonl.zst"):
    path = tmp_path / name
    with logfile.open_log_writer(path, frame_lines=40) as writer:
        for msg in messages:
            writer.write_line(json.dumps(msg))
    return path


def test_topup_grows_a_zstd_log_in_place_as_new_frames(topup_api, monkeypatch, tmp_path):
    log = write_zstd_log(tmp_path, LOGGED)
    before = log.read_bytes()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0

    after = log.read_bytes()
    assert after.startswith(before), "appending must add frames, not rewrite the existing ones"
    assert logfile.detect_compression(log) == "zstd"
    ids = [int(json.loads(line)["id"]) for line in read_log_text(log).splitlines()]
    assert ids == list(range(1000, 1130))


def test_topup_appends_after_cutting_a_torn_zstd_frame(topup_api, monkeypatch, tmp_path):
    """A killed run leaves a half-written final frame. Appending after it would make the
    new messages unreadable, so it is cut away and its messages are fetched again."""
    log = write_zstd_log(tmp_path, LOGGED)
    with log.open("rb+") as fh:
        fh.truncate(log.stat().st_size - 10)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0

    ids = [int(json.loads(line)["id"]) for line in read_log_text(log).splitlines()]
    # Frames hold 40 lines: the torn third frame (1080-1099) is gone, and the top-up
    # re-fetches from 1079 onwards, so the log is whole again.
    assert ids == list(range(1000, 1130))


def test_no_append_writes_zstd_unless_told_not_to(topup_api, monkeypatch, tmp_path):
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)

    monkeypatch.setattr("sys.argv", ["prog", str(log), "--no-append"])
    assert run_topup() == 0
    monkeypatch.setattr("sys.argv", ["prog", str(log), "--no-append", "--no-zstd"])
    assert run_topup() == 0

    names = sorted(p.name for p in (tmp_path / retriever.DEFAULT_LOG_DIR).iterdir() if p.name.startswith("discord_topup_"))
    assert [n.rsplit(".", 2)[-2:] for n in names].count(["jsonl", "zst"]) == 1
    assert sum(n.endswith(".jsonl") for n in names) == 1


def test_nothing_new_leaves_no_file_behind(monkeypatch, tmp_path):
    def handler(request):
        url = str(request.url)
        if "/guilds/" in url and "/channels" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return paging_handler(list(LOGGED))(request)

    # topup imports build_client by name, so the binding to patch lives on topup.
    monkeypatch.setattr(
        topup,
        "build_client",
        lambda token, data_dir=None: httpx.Client(transport=httpx.MockTransport(handler), timeout=5),
    )
    monkeypatch.setenv("DISCORD_TOKEN", "test")

    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log), "--no-append"])

    assert run_topup() == 0
    assert not [p for p in tmp_path.iterdir() if p.name.startswith("discord_topup_")]


def test_nothing_new_leaves_the_log_byte_for_byte_unchanged(topup_api_nothing_new, monkeypatch, tmp_path):
    """Appending in place must still be a no-op when there is nothing to append.

    The default now writes into the caller's own archive, so "no new messages" has to
    mean the file is not touched at all - not even a stray newline.
    """
    log = write_log(tmp_path, LOGGED)
    before = log.read_bytes()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0
    assert log.read_bytes() == before


def test_truncated_topup_exits_nonzero(monkeypatch, tmp_path):
    live = LOGGED + [message(i) for i in range(1100, 1400)]
    # Build the pager once: rebuilding it per request would reset its page counter and
    # the simulated failure would never fire.
    pager = paging_handler(live, die_after_pages=1)

    def handler(request):
        url = str(request.url)
        if "/guilds/" in url and "/channels" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return pager(request)

    # topup imports build_client by name, so the binding to patch lives on topup.
    monkeypatch.setattr(
        topup,
        "build_client",
        lambda token, data_dir=None: httpx.Client(transport=httpx.MockTransport(handler), timeout=5),
    )
    monkeypatch.setenv("DISCORD_TOKEN", "test")

    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 1, "an incomplete top-up must not exit 0"


def install_topup_client(monkeypatch, handler):
    # topup imports build_client by name, so the binding to patch lives on topup.
    monkeypatch.setattr(
        topup,
        "build_client",
        lambda token, data_dir=None: httpx.Client(transport=httpx.MockTransport(handler), timeout=5),
    )
    monkeypatch.setenv("DISCORD_TOKEN", "test")


def test_new_channels_are_topped_up_by_default(monkeypatch, tmp_path):
    """A channel created since the log was taken is fetched without being asked for.

    Written with --no-append so the assertion can be "exactly these ids arrived" against
    a file holding only what this run fetched.
    """
    live = LOGGED + [message(i, channel_id="555") for i in range(5000, 5003)]
    pager = paging_handler(live)

    def handler(request):
        url = str(request.url)
        if "/guilds/" in url and "/channels" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return pager(request)

    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log), "--no-append"])

    assert run_topup() == 0
    produced = [p for p in (tmp_path / retriever.DEFAULT_LOG_DIR).iterdir() if p.name.startswith("discord_topup_")]
    ids = sorted(int(json.loads(line)["id"]) for line in read_log_text(produced[0]).splitlines())
    assert ids == list(range(5000, 5003)), "the new channel's history arrives unprompted"


def test_new_threads_are_discovered_and_fetched(monkeypatch, tmp_path):
    """A thread the log has never seen is read from its creation, like a new channel."""
    live = LOGGED + [message(i, channel_id="900") for i in range(7000, 7002)]
    pager = paging_handler(live)

    def handler(request):
        url = str(request.url)
        if url.split("?")[0].endswith("/threads/active"):
            return httpx.Response(200, json={"threads": [{"id": "900", "parent_id": "100"}]})
        if "/guilds/" in url and "/channels" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return pager(request)

    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log), "--no-append"])

    assert run_topup() == 0
    produced = [p for p in (tmp_path / retriever.DEFAULT_LOG_DIR).iterdir() if p.name.startswith("discord_topup_")]
    ids = sorted(int(json.loads(line)["id"]) for line in read_log_text(produced[0]).splitlines())
    assert ids == list(range(7000, 7002))


def _topup_channels_written(tmp_path):
    """The set of channel ids in the --no-append snapshot this run produced.

    An empty set when nothing was fetched: the writer opens lazily, so a run that writes
    nothing leaves neither a file nor the logs/ directory behind.
    """
    log_dir = tmp_path / retriever.DEFAULT_LOG_DIR
    if not log_dir.exists():
        return set()
    produced = [p for p in log_dir.iterdir() if p.name.startswith("discord_topup_")]
    if not produced:
        return set()
    return {json.loads(line)["channel_id"] for line in read_log_text(produced[0]).splitlines()}


def test_topup_excludes_a_channel_already_in_the_log(monkeypatch, tmp_path):
    """An --exclude-channel id in the log is dropped, not just kept out of discovery."""
    logged = [message(i, channel_id="100") for i in range(1000, 1010)]
    logged += [message(i, channel_id="200") for i in range(1000, 1010)]
    live = logged + [message(2000, channel_id="100"), message(2001, channel_id="200")]
    pager = paging_handler(live)

    def handler(request):
        if "/guilds/" in str(request.url) and "/channels" not in str(request.url):
            return httpx.Response(200, json={"name": "TestGuild"})
        return pager(request)

    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, logged)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log), "--no-append", "--exclude-channel", "200"])

    assert run_topup() == 0
    assert _topup_channels_written(tmp_path) == {"100"}, "the excluded channel must not be topped up"


def test_topup_excludes_a_newly_discovered_channel_by_name(monkeypatch, tmp_path):
    """A channel the log never had, matched by name, is never discovered into the plan."""
    live = LOGGED + [message(i, channel_id="555") for i in range(5000, 5003)]
    pager = paging_handler(live)

    def handler(request):
        url = str(request.url)
        # A named listing so the name pattern has something to resolve against.
        if "/guilds/" in url and url.split("?")[0].endswith("/channels"):
            return httpx.Response(200, json=[{"id": "100", "type": 0, "name": "general"}, {"id": "555", "type": 0, "name": "mod-log"}])
        if "/guilds/" in url and "/channels" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return pager(request)

    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log), "--no-append", "--exclude-name", "mod"])

    assert run_topup() == 0
    assert _topup_channels_written(tmp_path) == set(), "nothing new should be fetched once the mod channel is excluded"


def test_topup_excludes_a_thread_under_an_excluded_parent(monkeypatch, tmp_path):
    """Excluding a channel by name takes its threads (forum posts) with it."""
    live = LOGGED + [message(i, channel_id="900") for i in range(7000, 7003)]  # thread under 555
    pager = paging_handler(live)

    def handler(request):
        url = str(request.url)
        if url.split("?")[0].endswith("/threads/active"):
            return httpx.Response(200, json={"threads": [{"id": "900", "parent_id": "555", "type": 11}]})
        if "/guilds/" in url and url.split("?")[0].endswith("/channels"):
            return httpx.Response(200, json=[{"id": "100", "type": 0, "name": "general"}, {"id": "555", "type": 15, "name": "mod-forum"}])
        if "/guilds/" in url and "/channels" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return pager(request)

    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log), "--no-append", "--exclude-name", "mod"])

    assert run_topup() == 0
    assert "900" not in _topup_channels_written(tmp_path), "a thread under an excluded parent is skipped too"


def test_failed_discovery_makes_the_topup_exit_nonzero(monkeypatch, tmp_path):
    """New channels may exist behind the failed listing, so the run is not complete."""
    pager = paging_handler(list(LOGGED))

    def handler(request):
        url = str(request.url)
        if "/guilds/" in url and url.split("?")[0].endswith("/channels"):
            return httpx.Response(500)
        if "/guilds/" in url and "/channels" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return pager(request)

    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 1


def test_a_second_topup_of_the_same_log_refuses_to_run(topup_api, monkeypatch, tmp_path):
    """Two runs appending to one log both read the same cursors and both append everything
    new, so every message lands twice and both exit 0."""
    log = write_log(tmp_path, LOGGED)
    before = log.read_bytes()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    with log.open("rb") as other_run:
        fcntl.flock(other_run, fcntl.LOCK_EX)
        assert run_topup() == 1
        assert log.read_bytes() == before

    assert run_topup() == 0, "the lock goes with the run that held it"
    assert len(read_log_text(log).splitlines()) == len(LOGGED) + 30


ATTACHMENT_JOB = {
    "message_id": "1100",
    "attachment_id": "77",
    "url": "https://cdn.discordapp.com/attachments/100/77/pic.png",
    "filename": "pic.png",
    "size": 1,
    "kind": "image",
}


def topup_cut_short(monkeypatch, tmp_path, cut_short):
    """Run an appending top-up whose walk submits one attachment job, then calls `cut_short`."""
    release = threading.Event()

    def blocked_download(job, outdir, settings):
        release.wait(timeout=10)
        return job, attachments.STATUS_FAILED, "released after the run"

    monkeypatch.setattr(attachments, "download_attachment", blocked_download)
    monkeypatch.setattr(attachments, "DOWNLOAD_ABANDON_GRACE", 0.05)

    def fake_topup_channel(channel_id, after_id, bar=None, pipeline=None, emote_pipeline=None):
        pipeline.submit([ATTACHMENT_JOB])
        cut_short()
        return 0, "ok"

    monkeypatch.setattr(topup, "topup_channel", fake_topup_channel)
    install_topup_client(monkeypatch, paging_handler(list(LOGGED)))
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log), "--download-attachments"])

    try:
        return run_topup()
    finally:
        release.set()


def rescued_jobs(tmp_path):
    rescue = tmp_path / "attachments.rescue.jsonl"
    return [json.loads(line) for line in rescue.read_text().splitlines()] if rescue.exists() else []


def test_interrupted_topup_saves_attachment_jobs_for_rescue(monkeypatch, tmp_path):
    """--append moves the cursor past fetched messages; their URLs must survive a Ctrl-C.

    Without the rescue file this is the one unrecoverable loss in the design: no later
    top-up revisits those messages, and the CDN links expire within a day.
    """

    def ctrl_c():
        raise KeyboardInterrupt

    assert topup_cut_short(monkeypatch, tmp_path, ctrl_c) == 130
    assert rescued_jobs(tmp_path) == [ATTACHMENT_JOB]


@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGHUP])
def test_a_terminated_topup_saves_attachment_jobs_for_rescue(monkeypatch, tmp_path, signum):
    """`kill`, a systemd stop and a closed terminal take the Ctrl-C path.

    At their default disposition they ended the process without unwinding it: the log had
    taken the messages and the cursor, and their attachment URLs were simply gone.
    """
    before = signal.getsignal(signum)

    def terminated():
        os.kill(os.getpid(), signum)
        time.sleep(5)  # the handler interrupts this; reaching the end means it did not

    try:
        assert topup_cut_short(monkeypatch, tmp_path, terminated) == 130
    finally:
        signal.signal(signum, before)
    assert rescued_jobs(tmp_path) == [ATTACHMENT_JOB]


def test_a_walk_that_dies_for_any_reason_saves_attachment_jobs_for_rescue(monkeypatch, tmp_path):
    """Not only Ctrl-C: the token being revoked mid-run strands exactly the same URLs."""

    def token_revoked():
        raise retriever.DiscordAuthError("Discord rejected the token (HTTP 401)")

    assert topup_cut_short(monkeypatch, tmp_path, token_revoked) == 1
    assert rescued_jobs(tmp_path) == [ATTACHMENT_JOB]


def test_a_rejected_token_fails_the_run_and_teaches_the_backoff_nothing(monkeypatch, tmp_path):
    """A dead token used to read as every channel refusing us.

    The run exited 0 with nothing fetched, and each repeat widened every channel's access
    backoff, so a week of cron left the whole log deferred for a month - still skipping
    everything after the token was fixed.
    """
    install_topup_client(monkeypatch, lambda request: httpx.Response(401))
    log = write_log(tmp_path, LOGGED)
    before = log.read_bytes()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 1
    assert log.read_bytes() == before
    assert not (tmp_path / ".data" / "channel_access.json").exists()


def test_a_write_failure_at_close_fails_the_run(topup_api, monkeypatch, tmp_path, capsys):
    """A small top-up's only real write is the one at close, so that is where a full disk shows.

    It used to go unnoticed there: the summary said "Written to", the run exited 0, and
    the log had not grown by a byte.
    """

    class FullDisk(logfile.LogWriter):
        def close(self):
            raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr(logfile, "open_log_writer", FullDisk)
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 1
    out = capsys.readouterr().out
    assert "NOT written" in out
    assert "Written to" not in out


def test_nothing_more_is_fetched_once_the_writer_has_failed(topup_api, monkeypatch, tmp_path):
    """With nowhere to put them, walking the rest of the guild only spends requests."""
    walked = []
    real = topup.iter_message_pages

    def counting(channel_id, after_id, until_id=None):
        walked.append(channel_id)
        return real(channel_id, after_id, until_id)

    monkeypatch.setattr(topup, "iter_message_pages", counting)
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])
    retriever.writer_failed.set()

    assert run_topup() == 1
    assert walked == []


# --- summary -------------------------------------------------------------------------


def test_interrupt_during_planning_still_saves_and_summarises(monkeypatch, tmp_path, capsys):
    """Planning is the long serial stretch on a big guild - exactly where Ctrl-C lands.

    What the backoff learned there must survive, and the summary must still print,
    or the interrupt throws away the very work the run existed to do.
    """

    def interrupted_plan(targets, backoff, recheck_all, **kwargs):
        backoff.record_refusal("200")
        raise KeyboardInterrupt

    monkeypatch.setattr(topup, "plan_targets", interrupted_plan)

    def handler(request):
        url = str(request.url)
        if "/guilds/" in url and "/channels" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return paging_handler(list(LOGGED))(request)

    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 130

    state = json.loads((tmp_path / ".data" / "channel_access.json").read_text())
    assert "200" in state["channels"], "the refusal learned during planning is on disk"
    assert "TOP-UP SUMMARY" in capsys.readouterr().out


def test_summary_flags_incomplete_and_new_channels():
    results = [
        ("general", "100", 30, "ok", None),
        ("newchan", "555", 12, "ok", "NEW CHANNEL"),
        ("broken", "200", 4, "truncated", None),
        ("secret", "300", 0, "no-access", None),
    ]
    text = "\n".join(topup.build_summary(results, 46, "discord_topup_x.jsonl"))

    assert "NEW CHANNEL" in text
    assert "INCOMPLETE - run again" in text
    assert "no access" in text
    assert "46 new message(s)" in text


# --- what "absent from the log" actually means ----------------------------------------
#
# The log is its own state file, and a channel with no messages leaves no trace in it.
# That made "absent from the log" indistinguishable from "new", so an empty thread from
# 2022 was announced as a NEW CHANNEL on every re-check.


def _snowflake(when):
    """A Discord id created at `when`, for readable dates in the tests below."""
    return str((int(when.timestamp() * 1000) - retriever.DISCORD_EPOCH) << 22)


LOG_TAKEN = datetime.datetime(2026, 7, 28, tzinfo=datetime.UTC)
HIGH_WATER = int(_snowflake(LOG_TAKEN))


def test_thread_older_than_the_log_is_not_called_new():
    """The reported bug: an empty 2022 thread announced as a NEW CHANNEL every month."""
    old_thread = _snowflake(datetime.datetime(2022, 9, 16, tzinfo=datetime.UTC))

    note = topup.absence_note(old_thread, HIGH_WATER, {old_thread: None})

    assert note == "no messages logged"
    assert "NEW" not in note


def test_channel_older_than_the_log_is_not_called_new():
    old_channel = _snowflake(datetime.datetime(2023, 11, 17, tzinfo=datetime.UTC))

    assert topup.absence_note(old_channel, HIGH_WATER, {}) == "no messages logged"


def test_thread_created_since_the_log_is_news_and_named_a_thread():
    fresh = _snowflake(datetime.datetime(2026, 7, 30, tzinfo=datetime.UTC))

    assert topup.absence_note(fresh, HIGH_WATER, {fresh: None}) == "NEW THREAD"


def test_channel_created_since_the_log_is_news():
    fresh = _snowflake(datetime.datetime(2026, 7, 30, tzinfo=datetime.UTC))

    assert topup.absence_note(fresh, HIGH_WATER, {}) == "NEW CHANNEL"


def test_summary_reports_an_old_empty_thread_without_claiming_it_is_new():
    results = [("old-thread-b", "1175220042149933000", 0, "ok", "no messages logged")]

    text = "\n".join(topup.build_summary(results, 0, "log.jsonl", appending=True))

    assert "no messages logged" in text
    assert "NEW CHANNEL" not in text


def test_summary_in_append_mode_does_not_claim_no_file_was_written():
    """With --append the "file" is the caller's own log, which very much exists."""
    text = "\n".join(topup.build_summary([], 0, "log.jsonl", appending=True))
    assert "no file written" not in text
    assert "unchanged" in text


# --- access backoff -------------------------------------------------------------------


def test_hidden_channels_are_not_asked_about_twice(monkeypatch, tmp_path):
    """The whole point: hidden channels cost requests once, not on every future run.

    The real shape of the problem - a guild where some channels still work and a batch
    have been hidden. After the first run learns which is which, the hidden ones must
    cost nothing at all, because each one that reaches the search endpoint risks a 429
    worth up to 75 minutes of `time.sleep` on a serial walk.
    """
    hidden = {"200", "300", "400"}
    logged = [message(i, channel_id="100") for i in range(1000, 1100)]
    logged += [message(1000 + n, channel_id=cid) for n, cid in enumerate(sorted(hidden))]
    asked = []

    def handler(request):
        url = str(request.url)
        if "/guilds/" in url and "/channels" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        channel = url.split("/channels/")[1].split("/")[0].split("?")[0] if "/channels/" in url else ""
        if channel in hidden:
            asked.append(url)
            return httpx.Response(403)
        return paging_handler(logged)(request)

    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, logged)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0
    first_run = len(asked)
    assert first_run >= len(hidden), "the first run has to find out the hard way"

    assert run_topup() == 0
    assert len(asked) == first_run, "the second run must not ask about them at all"

    # And the reason it did not ask is on disk, not a happy accident.
    state = json.loads((tmp_path / ".data" / "channel_access.json").read_text())
    assert set(state["channels"]) == hidden
    assert all(entry["failures"] == 1 for entry in state["channels"].values())


def test_recheck_all_ignores_the_schedule(monkeypatch, tmp_path):
    """Regaining access must not mean waiting a month for the schedule to come round."""
    asked = []

    def handler(request):
        url = str(request.url)
        if "/guilds/" in url and "/channels" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        if "/channels/100" in url and "/messages" not in url:
            asked.append(url)
            return httpx.Response(403)
        return paging_handler(list(LOGGED))(request)

    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)

    monkeypatch.setattr("sys.argv", ["prog", str(log)])
    assert run_topup() == 0
    after_first = len(asked)

    monkeypatch.setattr("sys.argv", ["prog", str(log), "--recheck-all"])
    assert run_topup() == 0
    assert len(asked) > after_first, "--recheck-all must ask regardless of the schedule"


def test_regaining_access_clears_the_backoff(monkeypatch, tmp_path):
    """A channel that answers is forgotten outright, not decremented."""
    denied = {"value": True}

    def handler(request):
        url = str(request.url)
        if "/guilds/" in url and "/channels" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        if denied["value"] and "/channels/100" in url and "/messages" not in url:
            return httpx.Response(403)
        return paging_handler(LOGGED + [message(1100)])(request)

    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)

    monkeypatch.setattr("sys.argv", ["prog", str(log)])
    assert run_topup() == 0
    assert json.loads((tmp_path / ".data" / "channel_access.json").read_text())["channels"]

    # Permissions come back; --recheck-all is how you say so without waiting.
    denied["value"] = False
    monkeypatch.setattr("sys.argv", ["prog", str(log), "--recheck-all"])
    assert run_topup() == 0

    state = json.loads((tmp_path / ".data" / "channel_access.json").read_text())
    assert state["channels"] == {}, "one good answer wipes the record, not one step of it"


def test_a_rate_limit_never_counts_as_lost_access(monkeypatch, tmp_path):
    """The data-loss bug this feature could introduce, guarded directly.

    A 429 means Discord is throttling us, not that the channel is gone. Recording it as
    a refusal would silently stop reading a channel we can still read.
    """
    calls = {"n": 0}

    def handler(request):
        url = str(request.url)
        if "/guilds/" in url and "/channels" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        if "/channels/100" in url and "/messages" not in url:
            calls["n"] += 1
            # Throttle every describe attempt, so the probe exhausts its retries.
            return httpx.Response(429, headers={"retry-after": "0"}, json={})
        return paging_handler(list(LOGGED))(request)

    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    run_topup()

    state_file = tmp_path / ".data" / "channel_access.json"
    if state_file.exists():
        state = json.loads(state_file.read_text())
        assert state["channels"] == {}, "a 429 must never widen the backoff schedule"


# --- threads that have gone quiet -----------------------------------------------------


def thread_guild(logged, threads, denied=()):
    """A fake guild whose active-thread listing returns `threads`, plus a URL log.

    Returns (handler, asked) where `asked` collects every URL requested, so a test can
    assert that a deferred thread cost no requests at all rather than merely fewer.
    """
    asked = []
    pager = paging_handler(logged, denied=denied)

    def handler(request):
        url = str(request.url)
        asked.append(url)
        if url.split("?")[0].endswith("/threads/active"):
            return httpx.Response(200, json={"threads": threads})
        if "/guilds/" in url and "/channels" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return pager(request)

    return handler, asked


def touching(asked, channel_id):
    """The per-target requests naming `channel_id`: its describe and its message walk.

    Thread *listings* are deliberately excluded. Discovery enumerates threads whatever
    the schedule says - that cost is unchanged by this feature and is not what a
    deferral is claimed to save. What a deferral saves is exactly these two.
    """
    return [u for u in asked if f"/channels/{channel_id}" in u and "/threads/" not in u]


def test_a_dormant_thread_costs_no_requests_at_all(monkeypatch, tmp_path):
    """The headline. A quiet thread must cost neither a describe nor a fetch.

    Skipping only one of the two would leave the run making a request per thread, which
    on a guild with thousands of them is the whole problem this feature exists to solve.
    """
    logged = LOGGED + [message(7000, channel_id="900")]
    handler, asked = thread_guild(logged, [thread_object("900", last_message_id=7000)])
    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, logged)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0
    assert touching(asked, "900"), "the first run has to look at it to learn anything"

    asked.clear()
    assert run_topup() == 0
    assert touching(asked, "900") == [], "a deferred thread must cost nothing whatsoever"


def test_an_ordinary_channel_is_never_deferred_by_dormancy(monkeypatch, tmp_path):
    """Channels keep today's behaviour exactly; only threads go on a slower cadence."""
    handler, asked = thread_guild(list(LOGGED), [])
    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0
    asked.clear()
    assert run_topup() == 0

    assert touching(asked, "100"), "channel 100 is ancient but must still be checked"


def test_an_active_thread_is_checked_on_every_run(monkeypatch, tmp_path):
    """A thread posted in recently is in the every-run tier, schedule or no schedule."""
    recent = snowflake_at(2)
    logged = LOGGED + [message(recent, channel_id="900")]
    handler, asked = thread_guild(logged, [thread_object("900", last_message_id=recent)])
    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, logged)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0
    asked.clear()
    assert run_topup() == 0

    assert touching(asked, "900"), "two days quiet is not dormant"


def test_a_revived_thread_is_checked_despite_its_tier(monkeypatch, tmp_path):
    """The free signal: the listing says there is something past our cursor."""
    logged = LOGGED + [message(7000, channel_id="900")]
    # The listing reports a newer message than the log holds, so the thread has woken up.
    handler, asked = thread_guild(logged, [thread_object("900", last_message_id=9999)])
    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, logged)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0
    asked.clear()
    assert run_topup() == 0

    assert touching(asked, "900"), "revival outranks the schedule"


def test_an_unknown_last_message_id_leaves_the_tier_in_charge(monkeypatch, tmp_path):
    """Absent means "no idea". The schedule still governs, so one quirk cannot disable it."""
    logged = LOGGED + [message(7000, channel_id="900")]
    handler, asked = thread_guild(logged, [thread_object("900")])  # no last_message_id
    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, logged)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0
    asked.clear()
    assert run_topup() == 0

    assert touching(asked, "900") == []


def test_a_deferred_thread_never_loses_a_message(monkeypatch, tmp_path):
    """The invariant. Deferral delays retrieval; it cannot lose anything.

    The cursor is never advanced by a skip, so whenever the thread is next checked it
    still fetches everything posted since the log - however long it waited.
    """
    logged = LOGGED + [message(7000, channel_id="900")]
    live = list(logged)
    threads = [thread_object("900", last_message_id=7000)]
    asked = []
    state = {"pager": paging_handler(live)}

    def handler(request):
        url = str(request.url)
        asked.append(url)
        if url.split("?")[0].endswith("/threads/active"):
            return httpx.Response(200, json={"threads": threads})
        if "/guilds/" in url and "/channels" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return state["pager"](request)

    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, logged, name="log.jsonl")
    monkeypatch.chdir(tmp_path)

    monkeypatch.setattr("sys.argv", ["prog", str(log), "--append"])
    assert run_topup() == 0

    # It goes quiet, gets deferred, and only then does someone post in it.
    asked.clear()
    assert run_topup() == 0
    assert touching(asked, "900") == [], "deferred, as expected"

    live.append(message(7001, channel_id="900"))
    state["pager"] = paging_handler(live)
    monkeypatch.setattr("sys.argv", ["prog", str(log), "--append", "--recheck-threads"])
    assert run_topup() == 0

    ids = [int(json.loads(line)["id"]) for line in log.read_text().splitlines()]
    assert 7001 in ids, "the message waited, it was never lost"


def test_a_deferred_thread_does_not_reset_its_own_timer(monkeypatch, tmp_path):
    """Refreshing last_checked on a skip would livelock the thread into never coming due."""
    logged = LOGGED + [message(7000, channel_id="900")]
    handler, _ = thread_guild(logged, [thread_object("900", last_message_id=7000)])
    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, logged)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0
    state_file = tmp_path / ".data" / "thread_dormancy.json"
    after_first = state_file.read_text()

    assert run_topup() == 0

    assert state_file.read_text() == after_first, "a skip must not count as a check"


def test_a_truncated_thread_is_not_recorded_as_checked(monkeypatch, tmp_path):
    """A rate limit is not a clean bill of health, and deferring on one loses messages."""
    logged = LOGGED + [message(7000, channel_id="900")]
    live = logged + [message(i, channel_id="900") for i in range(7001, 7300)]
    pager = paging_handler(live, die_after_pages=1)

    def handler(request):
        url = str(request.url)
        if url.split("?")[0].endswith("/threads/active"):
            return httpx.Response(200, json={"threads": [thread_object("900")]})
        if "/guilds/" in url and "/channels" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return pager(request)

    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, logged)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 1, "a truncated run still exits non-zero"

    state_file = tmp_path / ".data" / "thread_dormancy.json"
    recorded = json.loads(state_file.read_text())["threads"] if state_file.exists() else {}
    assert "900" not in recorded


def test_a_thread_that_refused_access_is_not_recorded_as_checked(monkeypatch, tmp_path):
    """That is the access backoff's business; an entry here would linger forever."""
    logged = LOGGED + [message(7000, channel_id="900")]
    handler, _ = thread_guild(logged, [thread_object("900")], denied={"900"})
    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, logged)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0

    state_file = tmp_path / ".data" / "thread_dormancy.json"
    recorded = json.loads(state_file.read_text())["threads"] if state_file.exists() else {}
    assert "900" not in recorded


def test_a_thread_that_cannot_be_classified_is_checked(monkeypatch, tmp_path):
    """A failed discovery must degrade to today's behaviour, not to skipping everything."""
    logged = LOGGED + [message(7000, channel_id="900")]
    pager = paging_handler(logged)

    def handler(request):
        url = str(request.url)
        if "/guilds/" in url and url.split("?")[0].endswith("/channels"):
            return httpx.Response(500)  # discovery cannot enumerate anything
        if url.split("?")[0].endswith("/threads/active"):
            return httpx.Response(500)
        if "/guilds/" in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return pager(request)

    asked = []

    def logging_handler(request):
        asked.append(str(request.url))
        return handler(request)

    install_topup_client(monkeypatch, logging_handler)
    log = write_log(tmp_path, logged)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    run_topup()
    asked.clear()
    run_topup()

    assert touching(asked, "900"), "unclassifiable means check it, never skip it"


@pytest.mark.parametrize("flag", ["--recheck-threads", "--recheck-all"])
def test_the_recheck_flags_ignore_the_dormancy_schedule(monkeypatch, tmp_path, flag):
    logged = LOGGED + [message(7000, channel_id="900")]
    handler, asked = thread_guild(logged, [thread_object("900", last_message_id=7000)])
    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, logged)
    monkeypatch.chdir(tmp_path)

    monkeypatch.setattr("sys.argv", ["prog", str(log)])
    assert run_topup() == 0

    asked.clear()
    monkeypatch.setattr("sys.argv", ["prog", str(log), flag])
    assert run_topup() == 0

    assert touching(asked, "900"), f"{flag} must ask regardless of the schedule"


def test_deleting_the_schedule_costs_one_slow_run_not_a_failed_one(monkeypatch, tmp_path):
    """The sidecar is an optimisation; losing it must never be an error."""
    logged = LOGGED + [message(7000, channel_id="900")]
    handler, asked = thread_guild(logged, [thread_object("900", last_message_id=7000)])
    install_topup_client(monkeypatch, handler)
    log = write_log(tmp_path, logged)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0
    (tmp_path / ".data" / "thread_dormancy.json").unlink()

    asked.clear()
    assert run_topup() == 0
    assert touching(asked, "900"), "forgetting means re-checking, not failing"


def test_plan_defers_a_dormant_thread_and_says_when_it_is_due(mock_api):
    """Unit level: the thread leaves the plan and arrives in deferred with a reason."""
    mock_api(paging_handler(list(LOGGED)))
    schedule = dormancy.ThreadSchedule("unused.json")
    schedule.record_check("900")

    plan, _, deferred = topup.plan_targets({"900": (1099, False)}, schedule=schedule, threads={"900": 1099})

    assert plan == []
    assert [(d.channel_id, d.reason) for d in deferred] == [("900", "dormant")]
    assert deferred[0].wait_seconds > 0


def test_dormant_threads_are_reported_not_hidden():
    """A thread that silently stops being read is the failure mode here."""
    text = "\n".join(topup.build_summary([], 0, "out.jsonl", deferred=[topup.Deferral("900", 3 * 86400, "dormant")]))

    assert "1 thread(s) not checked" in text
    assert "next check in 3d" in text
    assert "--recheck-threads" in text


def test_access_and_dormancy_deferrals_are_reported_separately():
    """Two very different pieces of news; merging their counts would hide both."""
    text = "\n".join(
        topup.build_summary(
            [],
            0,
            "out.jsonl",
            deferred=[
                topup.Deferral("100", 7200),
                topup.Deferral("900", 3 * 86400, "dormant"),
            ],
        )
    )

    assert "1 channel(s) not asked about" in text
    assert "1 thread(s) not checked" in text


def test_a_summary_tolerates_an_unknown_next_check():
    """wait_remaining answers None for an untracked id; that must not take the run down."""
    text = "\n".join(topup.build_summary([], 0, "out.jsonl", deferred=[topup.Deferral("100", None)]))
    assert "1 channel(s) not asked about" in text


def test_deferred_channels_are_reported_not_hidden():
    """A channel that silently stops being read is the failure mode here."""
    text = "\n".join(topup.build_summary([], 0, "out.jsonl", deferred=[topup.Deferral("100", 7200)]))

    assert "1 channel(s) not asked about" in text
    assert "next check in 2h" in text
    assert "--recheck-all" in text


# --- --spot --------------------------------------------------------------------------


def _topup_with_one_new_image(monkeypatch, tmp_path, extra_args):
    newest = message(1100)
    newest["attachments"] = [
        {
            "id": "77",
            "url": "https://cdn.discordapp.com/attachments/100/77/pic.png",
            "filename": "pic.png",
            "content_type": "image/png",
            "size": 100,
        }
    ]
    live = LOGGED + [newest]

    def handler(request):
        if "/guilds/" in str(request.url) and "/channels" not in str(request.url):
            return httpx.Response(200, json={"name": "TestGuild"})
        return paging_handler(live)(request)

    monkeypatch.setattr(topup, "build_client", lambda token, data_dir=None: httpx.Client(transport=httpx.MockTransport(handler), timeout=5))
    monkeypatch.setenv("DISCORD_TOKEN", "test")
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log), "--download-attachments", "--attachment-effort", "0", *extra_args])
    return log, newest["attachments"][0]["url"]


def test_spot_runs_on_the_grown_log_before_the_local_sweep(monkeypatch, tmp_path, stub_download, threaded_pool):
    from discord_message_retriever import spot

    seen = {}

    def fake_run_spot(outdir, settings, log_paths, instance_type, max_price, env_file, fetch_message):
        seen.update(logs=log_paths, type=instance_type, spooled=len(attachments.spooled_files(outdir)), quality=settings.quality)
        seen["refresher"] = fetch_message
        return {}

    monkeypatch.setattr(spot, "run_spot", fake_run_spot)
    log, url = _topup_with_one_new_image(monkeypatch, tmp_path, ["--spot", "c8a.large"])
    stub_download({url: make_image_bytes()})

    assert run_topup() == 0
    # Appending, so the log being grown is the only place the new URLs can be.
    assert seen["logs"] == [str(log)]
    assert seen["type"] == "c8a.large"
    # The top-up's live Discord session is handed over, so expired URLs can be re-signed.
    assert seen["refresher"] is retriever.get_message
    # It ran while the image was still spooled - before the local sweep, not after it.
    assert seen["spooled"] == 1
    # And the local sweep still ran: the stub delivered nothing, so it encoded the image itself.
    assert blob_for(make_image_bytes(), tmp_path / attachments.DEFAULT_ATTACHMENT_DIR).exists()


def test_a_failed_spot_run_falls_back_to_compressing_locally(monkeypatch, tmp_path, stub_download, threaded_pool):
    from discord_message_retriever import spot

    def broken(*args, **kwargs):
        raise RuntimeError("no capacity anywhere")

    monkeypatch.setattr(spot, "run_spot", broken)
    _, url = _topup_with_one_new_image(monkeypatch, tmp_path, ["--spot"])
    stub_download({url: make_image_bytes()})

    assert run_topup() == 0
    assert blob_for(make_image_bytes(), tmp_path / attachments.DEFAULT_ATTACHMENT_DIR).exists()


@pytest.mark.parametrize("args", [["--spot"], ["--spot", "--download-attachments", "--defer-compression"]])
def test_spot_refuses_flag_combinations_where_it_could_never_run(monkeypatch, tmp_path, args):
    log = write_log(tmp_path, LOGGED)
    monkeypatch.setattr("sys.argv", ["prog", str(log), *args])
    assert run_topup() == 1
