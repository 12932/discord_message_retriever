"""Top-ups: fetch what is new, never re-fetch what is already logged."""

import json

import httpx
import pytest

from discord_message_retriever import logfile, retriever, topup

from .conftest import message, paging_handler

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


# --- discovering channels added since the log ----------------------------------------


def test_new_channels_are_found_and_read_from_the_start(mock_api):
    def handler(request):
        url = str(request.url)
        if "/guilds/" in url and "/channels" in url:
            return httpx.Response(200, json=[{"id": "100", "type": 0}, {"id": "555", "type": 0}])
        if "/channels/" in url and "/messages" not in url:
            return httpx.Response(200, json={"name": "chan", "guild_id": "77"})
        return httpx.Response(200, json=[])

    mock_api(handler)
    guild_id, new = topup.discover_new_channels(["100"])

    assert guild_id == "77"
    assert new == ["555"], "only the channel missing from the log"


def test_discovery_degrades_gracefully_without_a_guild(mock_api):
    mock_api(lambda request: httpx.Response(200, json={"name": "dm"}))  # no guild_id
    guild_id, new = topup.discover_new_channels(["100"])
    assert (guild_id, new) == (None, [])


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
        lambda token: httpx.Client(transport=httpx.MockTransport(handler), timeout=5),
    )
    monkeypatch.setenv("DISCORD_TOKEN", "test")


def run_topup():
    try:
        topup.main()
    except SystemExit as exc:
        return exc.code or 0
    return 0


def test_end_to_end_writes_only_the_new_messages(topup_api, monkeypatch, tmp_path):
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0

    produced = [p for p in tmp_path.iterdir() if p.name.startswith("discord_topup_")]
    assert len(produced) == 1
    new_ids = [int(json.loads(line)["id"]) for line in produced[0].read_text().splitlines()]
    assert new_ids == list(range(1100, 1130))
    assert log.read_text().count("\n") == 100, "the source log must be left untouched"


def test_end_to_end_append_grows_the_original_log(topup_api, monkeypatch, tmp_path):
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log), "--append"])

    assert run_topup() == 0

    assert not [p for p in tmp_path.iterdir() if p.name.startswith("discord_topup_")]
    ids = [int(json.loads(line)["id"]) for line in log.read_text().splitlines()]
    assert ids == list(range(1000, 1130)), "log should now run to the newest message"


def test_appended_log_is_a_valid_input_for_a_further_topup(topup_api, monkeypatch, tmp_path):
    """The output must be re-loadable, or top-ups could not chain."""
    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log), "--append"])
    run_topup()

    reloaded = logfile.load_log(log)
    assert logfile.latest_by_channel(reloaded) == {"100": 1129}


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
        lambda token: httpx.Client(transport=httpx.MockTransport(handler), timeout=5),
    )
    monkeypatch.setenv("DISCORD_TOKEN", "test")

    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 0
    assert not [p for p in tmp_path.iterdir() if p.name.startswith("discord_topup_")]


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
        lambda token: httpx.Client(transport=httpx.MockTransport(handler), timeout=5),
    )
    monkeypatch.setenv("DISCORD_TOKEN", "test")

    log = write_log(tmp_path, LOGGED)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", str(log)])

    assert run_topup() == 1, "an incomplete top-up must not exit 0"


# --- summary -------------------------------------------------------------------------


def test_summary_flags_incomplete_and_new_channels():
    results = [
        ("general", "100", 30, "ok", False),
        ("newchan", "555", 12, "ok", True),
        ("broken", "200", 4, "truncated", False),
        ("secret", "300", 0, "no-access", False),
    ]
    text = "\n".join(topup.build_summary(results, 46, "discord_topup_x.jsonl"))

    assert "NEW CHANNEL" in text
    assert "INCOMPLETE - run again" in text
    assert "no access" in text
    assert "46 new message(s)" in text
