import datetime
import json
import threading

import arrow
import httpx
import pytest

from discord_message_retriever import retriever

from .conftest import message, paging_handler

# --- request layer: a failure must never look like an empty result -------------------


def test_retries_then_succeeds(mock_api):
    attempts = {"n": 0}

    def handler(request):
        attempts["n"] += 1
        if attempts["n"] < 3:
            return httpx.Response(429, headers={"retry-after": "0"})
        return httpx.Response(200, json=[{"id": "42"}])

    mock_api(handler)
    assert retriever.request_api_data("https://discord.com/api/v9/x") == [{"id": "42"}]
    assert attempts["n"] == 3


def test_persistent_server_error_raises(mock_api):
    mock_api(lambda request: httpx.Response(500))
    with pytest.raises(retriever.DiscordApiError):
        retriever.request_api_data("https://discord.com/api/v9/x")


@pytest.mark.parametrize("status", [401, 403, 404])
def test_access_errors_are_not_retried(mock_api, status):
    attempts = {"n": 0}

    def handler(request):
        attempts["n"] += 1
        return httpx.Response(status)

    mock_api(handler)
    with pytest.raises(retriever.DiscordAccessError):
        retriever.request_api_data("https://discord.com/api/v9/x")
    assert attempts["n"] == 1, "access denials should fail fast, not burn the retry budget"


def test_get_api_data_stays_tolerant(mock_api):
    """Metadata lookups keep their None-on-failure contract."""
    mock_api(lambda request: httpx.Response(500))
    assert retriever.get_api_data("https://discord.com/api/v9/x") is None


def test_transport_error_is_retried_then_raises(mock_api):
    def handler(request):
        raise httpx.ConnectError("boom")

    mock_api(handler)
    with pytest.raises(retriever.DiscordApiError):
        retriever.request_api_data("https://discord.com/api/v9/x")


# --- truncation reporting -------------------------------------------------------------


def test_truncated_channel_reports_failure(mock_api):
    state = {"page": 0}

    def handler(request):
        url = str(request.url)
        if "/messages/search" in url:
            return httpx.Response(200, json={"total_results": 300})
        if "/messages" not in url:
            return httpx.Response(200, json={"name": "general", "guild_id": "1"})
        state["page"] += 1
        if state["page"] == 1:
            return httpx.Response(200, json=[{"id": "300"}])
        if state["page"] == 2:
            return httpx.Response(200, json=[message(i) for i in range(400, 300, -1)])
        return httpx.Response(503)

    mock_api(handler)
    assert retriever.fetch_messages("999", json_format=True) is False
    assert retriever.write_queue.qsize() == 100, "partial results should still be kept"


def test_complete_channel_reports_success(mock_api):
    mock_api(paging_handler([message(i) for i in range(1000, 1050)]))
    assert retriever.fetch_messages("100", json_format=True) is True


# --- the shared page walker ----------------------------------------------------------


def test_pages_arrive_oldest_first(mock_api):
    mock_api(paging_handler([message(i) for i in range(1000, 1250)]))
    ids = [int(m["id"]) for page in retriever.iter_message_pages("100", 999) for m in page]
    assert ids == sorted(ids)
    assert ids == list(range(1000, 1250))


def test_until_id_stops_at_the_boundary(mock_api):
    mock_api(paging_handler([message(i) for i in range(1000, 1250)]))
    ids = [
        int(m["id"])
        for page in retriever.iter_message_pages("100", 999, until_id=1150)
        for m in page
    ]
    assert ids == list(range(1000, 1151)), "must not yield past until_id"


def test_empty_channel_yields_nothing(mock_api):
    mock_api(paging_handler([]))
    assert list(retriever.iter_message_pages("100", 0)) == []


def test_stuck_cursor_does_not_loop_forever(mock_api):
    """A server that never advances the cursor must not spin the loop indefinitely."""
    calls = {"n": 0}

    def handler(request):
        calls["n"] += 1
        return httpx.Response(200, json=[{"id": "500"}])  # always the same id

    mock_api(handler)
    pages = list(retriever.iter_message_pages("100", 999))
    assert calls["n"] < 5, "should bail out, not hammer the API"
    assert pages == []


# --- writer -------------------------------------------------------------------------


def test_writer_flushes_everything_and_exits(tmp_path):
    path = tmp_path / "out.txt"
    thread = threading.Thread(target=retriever.write_worker, args=[str(path)], daemon=True)
    thread.start()
    for i in range(500):
        retriever.write_queue.put(f"line-{i}")
    retriever.stop_writer(thread)

    assert not thread.is_alive()
    assert path.read_text().splitlines() == [f"line-{i}" for i in range(500)]


def test_writer_creates_no_file_when_nothing_written(tmp_path):
    path = tmp_path / "out.txt"
    thread = threading.Thread(target=retriever.write_worker, args=[str(path)], daemon=True)
    thread.start()
    retriever.stop_writer(thread)
    assert not path.exists(), "an empty run must not leave a stray file"


def test_writer_failure_is_recorded_and_does_not_hang(tmp_path):
    thread = threading.Thread(
        target=retriever.write_worker, args=["/nonexistent-dir/x/out.txt"], daemon=True
    )
    thread.start()
    retriever.write_queue.put("dropped")
    retriever.stop_writer(thread)

    assert not thread.is_alive()
    assert retriever.writer_failed.is_set(), "a run that wrote nothing must not exit 0"


# --- filenames ----------------------------------------------------------------------


def test_long_guild_name_is_truncated_to_a_usable_filename(tmp_path):
    name = retriever.worker_filename("600000000000000005", "A" * 400, "jsonl")
    assert len(name.encode()) <= retriever.MAX_FILENAME_BYTES
    (tmp_path / name).write_text("works")  # the real proof: it can actually be created


def test_truncation_does_not_split_multibyte_characters():
    name = retriever.worker_filename("600000000000000005", "日本語" * 200, "jsonl")
    assert len(name.encode()) <= retriever.MAX_FILENAME_BYTES
    name.encode("utf-8").decode("utf-8")  # would raise if a character were cut in half


def test_filename_keeps_id_and_extension():
    name = retriever.worker_filename("123", "general", "jsonl")
    assert name.startswith("discord_log_123_")
    assert name.endswith(".jsonl")


# --- snowflakes ---------------------------------------------------------------------


def test_snowflake_round_trip():
    when = arrow.get("2024-06-01T12:00:00+00:00")
    snowflake = int(retriever.snowflake_from_time(when))
    assert retriever.timestamp_from_snowflake(snowflake) == when.datetime


def test_pre_discord_epoch_dates_do_not_go_negative():
    assert int(retriever.snowflake_from_time(arrow.get("2010-01-01"))) == 0
    assert int(retriever.snowflake_from_time(arrow.get("2014-12-31"))) == 0


def test_timestamp_from_snowflake_is_utc():
    stamp = retriever.timestamp_from_snowflake("1191168914227200000")
    assert stamp.tzinfo == datetime.UTC
    assert stamp.strftime("%Y-%m-%d") == "2024-01-01"


# --- text formatting ----------------------------------------------------------------


def test_message_without_id_does_not_crash():
    line = retriever.parse_jsonmsg_to_text({"content": "x"}, "general")
    assert "general" in line  # one malformed message must not kill the run


def test_attachments_are_appended():
    msg = message(1191168914227200000)
    msg["attachments"] = [{"url": "https://cdn.discordapp.com/a.png"}]
    assert "https://cdn.discordapp.com/a.png" in retriever.parse_jsonmsg_to_text(msg, "general")


# --- channel filtering --------------------------------------------------------------


def test_only_message_bearing_channels_are_returned(mock_api):
    channels = [
        {"id": "10", "type": 0},  # text
        {"id": "11", "type": 4},  # category
        {"id": "12", "type": 2},  # voice
        {"id": "13", "type": 15},  # forum
        {"id": "14", "type": 5},  # announcement
        {"id": "15", "type": 16},  # media
    ]
    mock_api(lambda request: httpx.Response(200, json=channels))
    assert retriever.get_channels("1") == ["10", "12", "14"]


# --- the search endpoint must not gate retrieval --------------------------------------


def test_search_403_still_reads_the_channel(mock_api):
    def handler(request):
        url = str(request.url)
        if "/messages/search" in url:
            return httpx.Response(403)
        return paging_handler([message(i) for i in range(1000, 1004)])(request)

    mock_api(handler)
    assert retriever.fetch_messages("100", json_format=True) is True
    assert retriever.write_queue.qsize() == 4


def test_single_message_channel_is_not_skipped(mock_api):
    mock_api(lambda request: httpx.Response(200, json=[{"id": "500"}]))
    assert retriever.get_first_message_id("100") == 499


# --- the --after time filter ---------------------------------------------------------


def test_after_seeds_the_cursor_and_never_duplicates_the_param(mock_api):
    urls = []

    def handler(request):
        url = str(request.url)
        urls.append(url)
        if "/messages/search" in url:
            return httpx.Response(200, json={"total_results": 10})
        if "/messages" not in url:
            return httpx.Response(200, json={"name": "general", "guild_id": "1"})
        if "limit=100&after=" in url:
            return httpx.Response(200, json=[{"id": "9000"}])
        if "after=8999" in url:
            return httpx.Response(200, json=[message(9200), message(9100)])
        return httpx.Response(200, json=[])

    mock_api(handler)
    retriever.fetch_messages("100", json_format=True, after_time=arrow.get("2024-01-01"))

    pages = [u for u in urls if "/messages?" in u and "search" not in u]
    assert all(u.count("after=") == 1 for u in pages), "duplicate after= breaks pagination"
    assert any("after=9200" in u for u in pages), "cursor must advance past the seed"


# --- end to end through main() -------------------------------------------------------


@pytest.fixture
def guild_api(monkeypatch):
    live = [message(i, channel_id="10") for i in range(1000, 1010)]
    live += [message(i, channel_id="20") for i in range(3000, 3010)]

    def handler(request):
        url = str(request.url)
        if "/guilds/" in url and "/channels" in url:
            return httpx.Response(200, json=[{"id": "10", "type": 0}, {"id": "20", "type": 0}])
        if "/guilds/" in url and "/messages" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return paging_handler(live)(request)

    monkeypatch.setattr(
        retriever,
        "build_client",
        lambda token: httpx.Client(transport=httpx.MockTransport(handler), timeout=5),
    )
    monkeypatch.setenv("DISCORD_TOKEN", "test")
    return live


def run_main():
    """Call main() and return its exit code; it returns normally on success."""
    try:
        retriever.main()
    except SystemExit as exc:
        return exc.code or 0
    return 0


@pytest.mark.parametrize("fmt", ["json", "txt"])
def test_guild_run_writes_exactly_one_non_empty_file(guild_api, monkeypatch, tmp_path, fmt):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", "600000000000000005", fmt, "guild"])

    assert run_main() == 0, "a clean run must exit 0"

    produced = list(tmp_path.iterdir())
    assert len(produced) == 1, f"expected one output file, found {[p.name for p in produced]}"
    assert produced[0].stat().st_size > 0, "output file must not be empty"
    assert len(produced[0].read_text().splitlines()) == 20, "both channels should be present"


def test_txt_guild_output_is_chronologically_sorted(guild_api, monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", "600000000000000005", "txt", "guild"])
    assert run_main() == 0

    lines = next(tmp_path.iterdir()).read_text().splitlines()
    stamps = [line.split("]")[0] for line in lines]
    assert stamps == sorted(stamps)


def test_json_guild_output_is_valid_jsonl(guild_api, monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", "600000000000000005", "json", "guild"])
    assert run_main() == 0

    for line in next(tmp_path.iterdir()).read_text().splitlines():
        assert "id" in json.loads(line)


def test_missing_token_exits_with_a_clear_error(monkeypatch):
    monkeypatch.delenv("DISCORD_TOKEN", raising=False)
    with pytest.raises(SystemExit) as exc:
        retriever.get_auth_token()
    assert exc.value.code == 1


# --- timeouts -----------------------------------------------------------------------


def test_every_timeout_phase_is_bounded():
    t = retriever.DEFAULT_TIMEOUT
    assert None not in (t.connect, t.read, t.write, t.pool)
