import datetime
import json
import os
import threading

import httpx
import pytest

from discord_message_retriever import logfile, retriever, throttle

from .conftest import message, paging_handler, read_log_text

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


@pytest.mark.parametrize("status", [500, 502, 520, 522, 524])
def test_transient_server_and_edge_errors_are_retried(mock_api, status):
    """Discord sits behind Cloudflare, whose 52x blips used to truncate a channel."""
    attempts = {"n": 0}

    def handler(request):
        attempts["n"] += 1
        if attempts["n"] < 3:
            return httpx.Response(status)
        return httpx.Response(200, json={"ok": True})

    mock_api(handler)
    assert retriever.request_api_data("https://discord.com/api/v9/x") == {"ok": True}
    assert attempts["n"] == 3


def test_server_advice_beyond_our_backoff_cap_is_honoured():
    """Sleeping shorter than asked just spends another attempt on a guaranteed 429."""
    response = httpx.Response(429, headers={"retry-after": "300"})
    assert retriever.retry_delay(response, attempt=1) == 300.0


@pytest.mark.parametrize("garbage", ["nan", "-1", "soon"])
def test_a_retry_after_that_is_not_a_wait_falls_back_to_our_own_backoff(garbage):
    """time.sleep raises on NaN and on a negative number, which would end the run."""
    response = httpx.Response(429, headers={"retry-after": garbage})
    assert retriever.retry_delay(response, attempt=1) == retriever.backoff_delay(1)


def test_server_advice_is_still_bounded():
    """A garbage or hostile retry-after header must not park a run for hours."""
    response = httpx.Response(429, headers={"retry-after": "999999"})
    assert retriever.retry_delay(response, attempt=1) == retriever.MAX_SERVER_DELAY


def test_a_rejected_token_is_not_a_channel_refusal(mock_api):
    """401 means the token is dead, for every channel at once.

    Read as "no access to this channel" it let a top-up exit 0 having fetched nothing and
    put every channel on the access backoff, so it must not be a DiscordApiError at all:
    nothing that handles one channel's failure may swallow it.
    """
    attempts = {"n": 0}

    def handler(request):
        attempts["n"] += 1
        return httpx.Response(401)

    mock_api(handler)
    with pytest.raises(retriever.DiscordAuthError) as caught:
        retriever.request_api_data("https://discord.com/api/v9/x")
    assert not isinstance(caught.value, retriever.DiscordApiError)
    assert attempts["n"] == 1
    with pytest.raises(retriever.DiscordAuthError):
        retriever.get_api_data("https://discord.com/api/v9/x")


@pytest.mark.parametrize("status", [403, 404])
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


def test_a_429_teaches_the_route_to_pace_itself(mock_api):
    """The proactive half: request_api_data feeds every outcome to the throttle, so the
    route that just 429'd carries a non-zero spacing into the next request."""
    calls = {"n": 0}

    def handler(request):
        calls["n"] += 1
        # No retry-after, so the reactive retry sleeps ~nothing here; the throttle still
        # learns from the 429 and floors the spacing at MIN_STEP.
        return httpx.Response(429, json={}) if calls["n"] == 1 else httpx.Response(200, json={"ok": True})

    mock_api(handler)
    url = "https://discord.com/api/v9/guilds/1/messages/search?channel_id=2"

    assert retriever.request_api_data(url) == {"ok": True}, "it still recovers on the retry"
    assert retriever.THROTTLE.spacing(url) == throttle.MIN_STEP, "and the route now paces itself"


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
            return httpx.Response(200, json=[message(i) for i in range(400, 300, -1)])
        return httpx.Response(503)

    mock_api(handler)
    assert retriever.fetch_messages("100", json_format=True) is False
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
    ids = [int(m["id"]) for page in retriever.iter_message_pages("100", 999, until_id=1150) for m in page]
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
    # A file where the log's parent directory should be makes the write fail on every OS,
    # without the test ever touching anything outside its own temporary directory.
    blocker = tmp_path / "not-a-directory"
    blocker.write_text("")
    thread = threading.Thread(target=retriever.write_worker, args=[str(blocker / "out.txt")], daemon=True)
    thread.start()
    retriever.write_queue.put("dropped")
    retriever.stop_writer(thread)

    assert not thread.is_alive()
    assert retriever.writer_failed.is_set(), "a run that wrote nothing must not exit 0"


# --- filenames ----------------------------------------------------------------------


def test_long_guild_name_is_truncated_to_a_usable_filename(tmp_path):
    path = retriever.log_filename("discord_log", "600000000000000005", "A" * 400, "jsonl")
    # The 255-byte cap is per path component, so it is the name that has to fit.
    assert len(os.path.basename(path).encode()) <= retriever.MAX_FILENAME_BYTES
    target = tmp_path / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("works")  # the real proof: it can actually be created


def test_truncation_does_not_split_multibyte_characters():
    path = retriever.log_filename("discord_log", "600000000000000005", "日本語" * 200, "jsonl")
    name = os.path.basename(path)
    assert len(name.encode()) <= retriever.MAX_FILENAME_BYTES
    name.encode("utf-8").decode("utf-8")  # would raise if a character were cut in half


def test_filename_keeps_id_and_extension():
    path = retriever.log_filename("discord_log", "123", "general", "jsonl")
    assert os.path.basename(path).startswith("discord_log_123_")
    assert path.endswith(".jsonl")


def test_logs_default_into_the_log_directory():
    assert retriever.log_filename("discord_log", "123", "general", "jsonl").startswith(f"{retriever.DEFAULT_LOG_DIR}{os.sep}")


def test_an_empty_directory_means_the_working_directory():
    """The escape hatch behind --output-dir '', so output can still land in cwd."""
    assert os.sep not in retriever.log_filename("discord_log", "123", "general", "jsonl", "")


# --- channel metadata and counts -----------------------------------------------------


def test_get_message_returns_the_raw_message(mock_api):
    def handler(request):
        assert str(request.url) == f"{retriever.DISCORD_API_ENDPOINT}/channels/100/messages/200"
        return httpx.Response(200, json={"id": "200", "channel_id": "100", "attachments": []})

    mock_api(handler)
    assert retriever.get_message("100", "200") == {"id": "200", "channel_id": "100", "attachments": []}


@pytest.mark.parametrize("status", [403, 404])
def test_get_message_returns_none_when_the_message_or_channel_is_gone(mock_api, status):
    mock_api(lambda request: httpx.Response(status))
    assert retriever.get_message("100", "200") is None


def test_get_message_returns_none_and_warns_on_a_persistent_error(mock_api, captured_logs):
    mock_api(lambda request: httpx.Response(500))
    assert retriever.get_message("100", "200") is None
    assert any("Could not refresh message 200" in message for message in captured_logs)


def test_describe_channel_returns_name_dm_flag_and_guild_in_one_request(mock_api):
    """The channel object carries all three; asking separately would double the calls."""
    calls = []

    def handler(request):
        calls.append(str(request.url))
        return httpx.Response(200, json={"name": "general", "guild_id": "77"})

    mock_api(handler)
    assert retriever.describe_channel("100") == ("general", 0, "77", None)
    assert len(calls) == 1


def test_describe_channel_handles_a_dm(mock_api):
    mock_api(lambda request: httpx.Response(200, json={"recipients": [{"username": "bob"}]}))
    assert retriever.describe_channel("100") == ("bob", 1, None, None)


def test_unnamed_group_dm_is_labelled_by_its_members(mock_api):
    """Group DM objects carry name: null until someone sets one - which is the default.

    The old key-presence check saw the null name and returned it, and the run crashed
    building a filename from None.
    """
    mock_api(
        lambda request: httpx.Response(
            200,
            json={
                "type": 3,
                "name": None,
                "recipients": [{"username": "alice"}, {"username": "bob"}],
            },
        )
    )
    name, is_dm, guild_id, _ = retriever.describe_channel("100")

    assert (is_dm, guild_id) == (1, None)
    assert "alice" in name and "bob" in name
    # The end of the path that used to crash: the name must survive filename building.
    assert retriever.log_filename("discord_log", "100", name, "jsonl")


def test_named_group_dm_keeps_its_name_and_counts_as_a_dm(mock_api):
    """The type field decides DM-ness; a group DM with a name is still not a guild."""
    mock_api(lambda request: httpx.Response(200, json={"type": 3, "name": "the gang", "recipients": [{"username": "alice"}]}))
    assert retriever.describe_channel("100") == ("the gang", 1, None, None)


def test_group_dm_with_no_recipients_still_gets_a_name(mock_api):
    """Everyone else has left: recipients is present but empty, and must not IndexError."""
    mock_api(lambda request: httpx.Response(200, json={"type": 3, "name": None, "recipients": []}))
    name, is_dm, _, _ = retriever.describe_channel("100")
    assert name
    assert is_dm == 1


def test_null_named_guild_channel_gets_a_placeholder(mock_api):
    mock_api(lambda request: httpx.Response(200, json={"type": 0, "name": None, "guild_id": "1"}))
    assert retriever.describe_channel("100") == ("Unknown Channel", 0, "1", None)


def test_describe_channel_carries_last_message_id_as_an_int(mock_api):
    """The planner compares it against the log's cursor, so it must arrive parsed."""
    mock_api(lambda request: httpx.Response(200, json={"name": "general", "guild_id": "77", "last_message_id": "1234"}))
    assert retriever.describe_channel("100").last_message_id == 1234


def test_unparsable_last_message_id_reads_as_unknown(mock_api):
    """Garbage must fall back to "no idea", which upstream treats as not idle."""
    mock_api(lambda request: httpx.Response(200, json={"name": "general", "guild_id": "77", "last_message_id": "not-a-snowflake"}))
    assert retriever.describe_channel("100").last_message_id is None


def test_message_count_bounds_the_search_by_snowflake(mock_api):
    """min_id is what lets a top-up estimate only what is new."""
    seen = []

    def handler(request):
        seen.append(str(request.url))
        return httpx.Response(200, json={"total_results": 42})

    mock_api(handler)
    count = retriever.get_message_count("100", "channel", guild_id="77", min_id=1099)

    assert count == 42
    assert "min_id=1099" in seen[0]
    assert "channel_id=100" in seen[0]


def test_message_count_omits_min_id_when_unbounded(mock_api):
    seen = []

    def handler(request):
        seen.append(str(request.url))
        return httpx.Response(200, json={"total_results": 7})

    mock_api(handler)
    retriever.get_message_count("100", "channel", guild_id="77")
    assert "min_id" not in seen[0]


def test_message_count_separates_unavailable_from_genuinely_zero(mock_api):
    """A failed request and an empty channel look alike unless they are kept apart."""
    mock_api(lambda request: httpx.Response(403))
    assert retriever.get_message_count("100", "channel", guild_id="77") is None

    mock_api(lambda request: httpx.Response(200, json={"total_results": 0}))
    assert retriever.get_message_count("100", "channel", guild_id="77") == 0


# --- snowflakes ---------------------------------------------------------------------


def test_snowflake_round_trip():
    when = datetime.datetime(2024, 6, 1, 12, tzinfo=datetime.UTC)
    snowflake = int(retriever.snowflake_from_time(when))
    assert retriever.timestamp_from_snowflake(snowflake) == when


def test_pre_discord_epoch_dates_do_not_go_negative():
    assert int(retriever.snowflake_from_time(datetime.datetime(2010, 1, 1, tzinfo=datetime.UTC))) == 0
    assert int(retriever.snowflake_from_time(datetime.datetime(2014, 12, 31, tzinfo=datetime.UTC))) == 0


def test_timestamp_from_snowflake_is_utc():
    stamp = retriever.timestamp_from_snowflake("1191168914227200000")
    assert stamp.tzinfo == datetime.UTC
    assert stamp.strftime("%Y-%m-%d") == "2024-01-01"


# --- text formatting ----------------------------------------------------------------


def test_message_without_id_does_not_crash():
    line = retriever.parse_jsonmsg_to_text({"content": "x"}, "general")
    assert "general" in line  # one malformed message must not kill the run


def test_placeholder_timestamp_survives_the_merge_sort():
    """The old "0000-00-00" placeholder crashed strptime in the merged-file sort -
    a defensive placeholder that itself destroyed the merged file at the end of a run."""
    line = retriever.parse_jsonmsg_to_text({"content": "x"}, "general")
    assert retriever.merge_sort_key(line) == datetime.datetime(1970, 1, 1)


def test_merge_sort_tolerates_a_malformed_line():
    """A crash in the sort key would lose the whole merged file; an odd line first does not."""
    real = retriever.parse_jsonmsg_to_text(message(1191168914227200000), "general")
    ordered = sorted(["complete garbage", real], key=retriever.merge_sort_key)
    assert ordered == ["complete garbage", real]


def test_message_without_id_mid_page_does_not_end_the_walk(mock_api):
    """The cursor is computed from the ids that exist; the odd message is still kept."""
    state = {"page": 0}

    def handler(request):
        state["page"] += 1
        if state["page"] == 1:
            # Newest-first, as Discord sends them, with a malformed one in the middle.
            return httpx.Response(200, json=[message(1002), {"content": "no id"}, message(1001)])
        return httpx.Response(200, json=[])

    mock_api(handler)
    pages = list(retriever.iter_message_pages("100", 999))

    flattened = [m for page in pages for m in page]
    assert {m.get("id") for m in flattened} == {"1001", "1002", None}


def test_page_of_only_idless_messages_stops_cleanly(mock_api):
    calls = {"n": 0}

    def handler(request):
        calls["n"] += 1
        return httpx.Response(200, json=[{"content": "no id"}])

    mock_api(handler)
    assert list(retriever.iter_message_pages("100", 999)) == []
    assert calls["n"] < 5, "an unusable page must stop the walk, not spin it"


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
    assert retriever.message_channel_ids(retriever.get_guild_channels("1")) == ["10", "12", "14"]


def test_a_failed_channel_listing_raises_instead_of_reading_as_empty(mock_api):
    """[] from a failed listing is how a guild run exits 0 having fetched nothing."""
    mock_api(lambda request: httpx.Response(500))
    with pytest.raises(retriever.DiscordApiError):
        retriever.get_guild_channels("1")


# --- thread listings ------------------------------------------------------------------


def test_archived_threads_are_walked_through_pagination(mock_api):
    calls = []

    def handler(request):
        url = str(request.url)
        calls.append(url)
        if "before=" not in url:
            return httpx.Response(
                200,
                json={
                    "threads": [
                        {
                            "id": "900",
                            "thread_metadata": {"archive_timestamp": "2024-06-01T00:00:00+00:00"},
                        }
                    ],
                    "has_more": True,
                },
            )
        return httpx.Response(
            200,
            json={
                "threads": [
                    {
                        "id": "800",
                        "thread_metadata": {"archive_timestamp": "2024-05-01T00:00:00+00:00"},
                    }
                ],
                "has_more": False,
            },
        )

    mock_api(handler)
    assert [t.id for t in retriever.get_archived_threads("10")] == ["900", "800"]
    # The cursor is an ISO timestamp; an unencoded "+" would decode as a space.
    assert "%2B00%3A00" in calls[1]


def test_stuck_archive_cursor_does_not_loop_forever(mock_api):
    calls = []

    def handler(request):
        calls.append(1)
        return httpx.Response(
            200,
            json={
                "threads": [{"id": "900", "thread_metadata": {"archive_timestamp": "same"}}],
                "has_more": True,
            },
        )

    mock_api(handler)
    assert [t.id for t in retriever.get_archived_threads("10")] == ["900"]
    assert len(calls) < 5, "should bail out, not hammer the API"


def test_active_threads_can_be_filtered_by_parent(mock_api):
    mock_api(
        lambda request: httpx.Response(
            200,
            json={
                "threads": [
                    {"id": "900", "parent_id": "10"},
                    {"id": "901", "parent_id": "20"},
                ]
            },
        )
    )
    assert [t.id for t in retriever.get_active_threads("1")] == ["900", "901"]
    assert [t.id for t in retriever.get_active_threads("1", parent_id="10")] == ["900"]


def test_collect_threads_reports_failures_and_skips_denials(mock_api):
    """A 403 channel is quietly skipped; an API failure must be surfaced, not swallowed."""

    def handler(request):
        url = str(request.url)
        if url.split("?")[0].endswith("/threads/active"):
            return httpx.Response(200, json={"threads": [{"id": "900"}]})
        if "/channels/20/" in url:
            return httpx.Response(403)
        if "/channels/30/" in url:
            return httpx.Response(500)
        return httpx.Response(200, json={"threads": [{"id": "800"}], "has_more": False})

    mock_api(handler)
    channels = [{"id": "10", "type": 0}, {"id": "20", "type": 0}, {"id": "30", "type": 0}]
    threads, failures = retriever.collect_threads("1", channels)

    assert [t.id for t in threads] == ["900", "800"]
    assert len(failures) == 1
    assert "30" in failures[0]


def test_thread_listings_keep_the_last_message_id(mock_api):
    """The revival signal, taken from a listing the top-up already walks every run."""

    def handler(request):
        if str(request.url).split("?")[0].endswith("/threads/active"):
            return httpx.Response(
                200,
                json={"threads": [{"id": "900", "type": 11, "last_message_id": "12345"}]},
            )
        return httpx.Response(200, json={"threads": [], "has_more": False})

    mock_api(handler)
    threads, _ = retriever.collect_threads("1", [])

    assert threads == [retriever.ThreadSummary("900", 12345, True)]


def test_a_thread_listing_without_a_type_is_still_trusted_as_a_thread(mock_api):
    """These endpoints return threads by definition, so a missing type is not a doubt."""

    def handler(request):
        if str(request.url).split("?")[0].endswith("/threads/active"):
            return httpx.Response(200, json={"threads": [{"id": "900"}]})
        return httpx.Response(200, json={"threads": [], "has_more": False})

    mock_api(handler)
    threads, _ = retriever.collect_threads("1", [])

    assert threads[0].is_thread is True
    assert threads[0].last_message_id is None, "absent means no idea, never nothing"


def test_an_active_thread_wins_over_its_archived_duplicate(mock_api):
    """First record wins and the active listing runs first, so the fresher one survives."""

    def handler(request):
        if str(request.url).split("?")[0].endswith("/threads/active"):
            return httpx.Response(200, json={"threads": [{"id": "900", "last_message_id": "999"}]})
        return httpx.Response(
            200,
            json={"threads": [{"id": "900", "last_message_id": "111"}], "has_more": False},
        )

    mock_api(handler)
    threads, _ = retriever.collect_threads("1", [{"id": "10", "type": 0}])

    assert [t.last_message_id for t in threads] == [999]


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
    mock_api(paging_handler([message(500)]))
    assert retriever.fetch_messages("100", json_format=True) is True
    assert retriever.write_queue.qsize() == 1


GENERAL = retriever.ChannelDescription("general", 0, "1", None)


def requests_made(mock_api, live, **handler_options):
    """Fetch channel 100 from a fake holding `live`, returning the URLs it was asked for."""
    urls = []
    pager = paging_handler(live, **handler_options)

    def handler(request):
        urls.append(str(request.url))
        return pager(request)

    mock_api(handler)
    assert retriever.fetch_messages("100", json_format=True, description=GENERAL) is True
    return urls


@pytest.mark.parametrize("held", [0, 1, 99])
def test_a_channel_shorter_than_a_page_costs_one_request(mock_api, held):
    """Most threads in a guild are short or empty, and a guild holds thousands of them.

    Each used to cost five requests: its first page twice, its own channel object, a
    search that only sized the progress bar, and a last page asked for just to be told
    there was nothing on it. The search is the most tightly rate-limited endpoint there
    is, so that one alone turned a twenty-minute archive into hours.
    """
    urls = requests_made(mock_api, [message(1000 + i) for i in range(held)])
    assert len(urls) == 1 and "/messages?" in urls[0]
    assert retriever.write_queue.qsize() == held


def test_a_channel_we_cannot_read_costs_one_request(mock_api):
    assert len(requests_made(mock_api, [message(1000)], denied=("100",))) == 1
    assert retriever.write_queue.qsize() == 0


def test_only_a_channel_longer_than_a_page_is_searched_to_size_its_bar(mock_api):
    urls = requests_made(mock_api, [message(1000 + i) for i in range(250)])
    assert sum("/messages/search" in u for u in urls) == 1
    assert sum("/messages?" in u for u in urls) == 3, "100 + 100 + 50, and no page asked for after the short one"
    assert retriever.write_queue.qsize() == 250


# --- parsing --after ------------------------------------------------------------------


def test_after_accepts_a_discord_message_id():
    """The form the ids in a log are already in, so they can be pasted straight back."""
    assert retriever.parse_after("1380972639073472543") == 1380972639073472543


def test_a_message_id_is_not_rounded_through_a_datetime():
    """The round trip zeroes the low 22 bits, landing before the message named.

    Discord's `after` is exclusive, so a cursor even fractionally below the id would
    hand that message back a second time - and re-download its attachments with it.
    """
    message_id = 1380972639073472543
    as_time = retriever.timestamp_from_snowflake(message_id)
    round_tripped = int(retriever.snowflake_from_time(as_time))

    assert round_tripped < message_id, "the round trip really does lose the low bits"
    assert retriever.parse_after(str(message_id)) == message_id


@pytest.mark.parametrize(
    "text",
    ["1 day ago", "1 hour ago", "1 minute ago", "1 month ago", "1 year ago", "1 week ago"],
)
def test_after_accepts_a_quantity_of_one(text):
    assert retriever.parse_after(text) > 0


@pytest.mark.parametrize("text", ["1,000 days ago", "10.5 hours ago", "2 days", "in 2 days", "a while ago"])
def test_a_relative_time_that_is_not_exactly_a_count_and_a_unit_is_refused(text):
    """A looser reading guesses: "1,000 days ago" used to mean today, and "10.5 hours
    ago" five hours, each fetching far less than was asked for without saying so."""
    with pytest.raises(ValueError):
        retriever.parse_after(text)


def test_months_are_calendar_months_clamped_to_the_last_day():
    march_31 = datetime.datetime(2024, 3, 31, 9, tzinfo=datetime.UTC)
    assert retriever.months_before(march_31, 1) == march_31.replace(month=2, day=29)
    assert retriever.months_before(march_31, 14) == march_31.replace(year=2023, month=1)


@pytest.mark.parametrize(("text", "expected"), [("2023", (2023, 1, 1)), ("2023-06", (2023, 6, 1)), ("2023-06-15T12:00", (2023, 6, 15))])
def test_after_accepts_a_bare_year_or_month(text, expected):
    parsed = retriever.timestamp_from_snowflake(retriever.parse_after(text))
    assert (parsed.year, parsed.month, parsed.day) == expected


@pytest.mark.parametrize("text", ["2 months ago", "3 hours ago", "30 minutes ago", "2 days ago"])
def test_after_still_accepts_the_plural_forms(text):
    assert retriever.parse_after(text) > 0


def test_sub_day_units_are_not_floored_to_midnight():
    """Flooring "3 hours ago" to the day reaches back much further than asked."""
    three_hours = retriever.timestamp_from_snowflake(retriever.parse_after("3 hours ago"))
    now = datetime.datetime.now(datetime.UTC)

    assert datetime.timedelta(hours=2) < now - three_hours < datetime.timedelta(hours=4)


def test_coarse_units_are_floored_for_a_stable_cursor():
    """A phrase like '2 months ago' is a rough boundary, so flooring steadies a re-run."""
    moment = retriever.timestamp_from_snowflake(retriever.parse_after("2 months ago"))

    assert (moment.hour, moment.minute, moment.second) == (0, 0, 0)


def test_after_accepts_an_absolute_date():
    parsed = retriever.timestamp_from_snowflake(retriever.parse_after("2023-01-01"))

    assert (parsed.year, parsed.month, parsed.day) == (2023, 1, 1)


def test_an_all_digit_date_is_not_mistaken_for_a_message_id():
    """20230101 is eight digits; a real id is 18-19, so length keeps them apart."""
    parsed = retriever.timestamp_from_snowflake(retriever.parse_after("20230101"))

    assert parsed.year == 2023


def test_after_before_the_discord_epoch_clamps_to_zero():
    assert retriever.parse_after("2010-01-01") == 0


def test_unparseable_after_names_the_accepted_forms():
    with pytest.raises(ValueError) as excinfo:
        retriever.parse_after("whenever o'clock")

    message = str(excinfo.value)
    assert "message id" in message and "2023-01-01" in message and "2 months ago" in message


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
        if f"after={seed}&" in url:
            return httpx.Response(200, json=[message(seed + i) for i in range(retriever.MSG_LIMIT, 0, -1)])
        return httpx.Response(200, json=[message(seed + 500)])

    seed = retriever.parse_after("2024-01-01")
    mock_api(handler)
    retriever.fetch_messages("100", json_format=True, after_id=seed)

    pages = [u for u in urls if "/messages?" in u and "search" not in u]
    assert all(u.count("after=") == 1 for u in pages), "duplicate after= breaks pagination"
    assert f"after={seed}&" in pages[0], "the walk starts at the cursor itself"
    assert f"after={seed + retriever.MSG_LIMIT}&" in pages[1], "and advances past the newest message it was given"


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

    # Logs land in the log directory, not scattered across the working directory.
    assert list(tmp_path.iterdir()) == [tmp_path / retriever.DEFAULT_LOG_DIR]
    produced = list((tmp_path / retriever.DEFAULT_LOG_DIR).iterdir())
    assert len(produced) == 1, f"expected one output file, found {[p.name for p in produced]}"
    assert produced[0].stat().st_size > 0, "output file must not be empty"
    assert len(read_log_text(produced[0]).splitlines()) == 20, "both channels should be present"


@pytest.mark.parametrize(("flags", "suffix", "compressed"), [([], ".jsonl.zst", True), (["--no-zstd"], ".jsonl", False)])
def test_json_logs_are_zstd_unless_told_not_to(guild_api, monkeypatch, tmp_path, flags, suffix, compressed):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", "600000000000000005", "json", "guild", *flags])
    assert run_main() == 0

    (produced,) = (tmp_path / retriever.DEFAULT_LOG_DIR).iterdir()
    assert produced.name.endswith(suffix)
    assert (logfile.detect_compression(produced) == "zstd") is compressed
    assert len(read_log_text(produced).splitlines()) == 20


def test_output_dir_can_be_overridden(guild_api, monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", "600000000000000005", "json", "guild", "--output-dir", "elsewhere"])
    assert run_main() == 0

    assert list(tmp_path.iterdir()) == [tmp_path / "elsewhere"]
    assert len(list((tmp_path / "elsewhere").iterdir())) == 1


def test_a_run_that_writes_nothing_leaves_no_directory(monkeypatch, tmp_path, mock_api):
    """The lazy-open rule extends to the directory: no output, no artefacts at all."""
    mock_api(paging_handler([]))
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", "100", "json", "channel"])

    run_main()
    assert list(tmp_path.iterdir()) == []


def test_txt_guild_output_is_chronologically_sorted(guild_api, monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", "600000000000000005", "txt", "guild"])
    assert run_main() == 0

    lines = read_log_text(next((tmp_path / retriever.DEFAULT_LOG_DIR).iterdir())).splitlines()
    stamps = [line.split("]")[0] for line in lines]
    assert stamps == sorted(stamps)


def test_json_guild_output_is_valid_jsonl(guild_api, monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", "600000000000000005", "json", "guild"])
    assert run_main() == 0

    for line in read_log_text(next((tmp_path / retriever.DEFAULT_LOG_DIR).iterdir())).splitlines():
        assert "id" in json.loads(line)


def test_failed_channel_listing_makes_the_guild_run_exit_nonzero(monkeypatch, tmp_path):
    """A guild whose channels cannot be listed must not exit 0 having read nothing."""
    monkeypatch.setattr(
        retriever,
        "build_client",
        lambda token: httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(500)), timeout=5),
    )
    monkeypatch.setenv("DISCORD_TOKEN", "test")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", "600000000000000005", "json", "guild"])

    assert run_main() == 1
    assert list(tmp_path.iterdir()) == [], "no output file should pretend to be the guild"


@pytest.mark.parametrize("bad_id", ["not-an-id", "12ab34", "1234 5678", ""])
def test_a_non_numeric_id_is_rejected_before_any_request(monkeypatch, captured_logs, bad_id):
    """A typo'd id fails with one clear line, before a client is ever built or a request made."""
    monkeypatch.setenv("DISCORD_TOKEN", "test")
    monkeypatch.setattr(retriever, "build_client", lambda *a, **k: pytest.fail("the guard must fire before build_client"))
    monkeypatch.setattr("sys.argv", ["prog", bad_id, "json", "channel"])

    assert run_main() == 1
    assert any("not a valid Discord id" in line for line in captured_logs)


def test_an_id_with_surrounding_whitespace_is_accepted(guild_api, monkeypatch, tmp_path):
    """Copy-paste picks up stray spaces; stripping them beats rejecting a real id."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", "  600000000000000005 ", "json", "guild"])
    assert run_main() == 0


def install_client(monkeypatch, handler):
    monkeypatch.setattr(
        retriever,
        "build_client",
        lambda token: httpx.Client(transport=httpx.MockTransport(handler), timeout=5),
    )
    monkeypatch.setenv("DISCORD_TOKEN", "test")


def test_guild_run_includes_thread_messages(monkeypatch, tmp_path):
    """Active and archived threads are fetched like channels, so nothing in them is lost."""
    live = [message(i, channel_id="10") for i in range(1000, 1005)]
    live += [message(i, channel_id="900") for i in range(2000, 2003)]  # active thread
    live += [message(i, channel_id="800") for i in range(3000, 3002)]  # archived thread
    pager = paging_handler(live)

    def handler(request):
        url = str(request.url)
        if url.split("?")[0].endswith("/threads/active"):
            return httpx.Response(200, json={"threads": [{"id": "900", "parent_id": "10"}]})
        if "/threads/archived/public" in url and "/channels/10/" in url:
            return httpx.Response(
                200,
                json={
                    "threads": [
                        {
                            "id": "800",
                            "thread_metadata": {"archive_timestamp": "2024-01-01T00:00:00+00:00"},
                        }
                    ],
                    "has_more": False,
                },
            )
        if "/guilds/" in url and url.split("?")[0].endswith("/channels"):
            return httpx.Response(200, json=[{"id": "10", "type": 0}])
        if "/guilds/" in url and "/messages" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return pager(request)

    install_client(monkeypatch, handler)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", "1", "json", "guild"])

    assert run_main() == 0
    produced = next((tmp_path / retriever.DEFAULT_LOG_DIR).iterdir())
    ids = {json.loads(line)["id"] for line in read_log_text(produced).splitlines()}
    assert ids == {str(i) for i in [*range(1000, 1005), *range(2000, 2003), *range(3000, 3002)]}


def test_guild_run_excludes_channels_by_id_and_name_with_their_threads(monkeypatch, tmp_path):
    """--exclude-channel and --exclude-name drop the channels and any thread beneath them."""
    live = [message(i, channel_id="10") for i in range(1000, 1005)]  # keep
    live += [message(i, channel_id="20") for i in range(2000, 2005)]  # exclude by name "mod"
    live += [message(i, channel_id="30") for i in range(3000, 3005)]  # exclude by id
    live += [message(i, channel_id="900") for i in range(4000, 4003)]  # thread under excluded 20
    live += [message(i, channel_id="901") for i in range(5000, 5003)]  # thread under kept 10
    pager = paging_handler(live)

    def handler(request):
        url = str(request.url)
        if url.split("?")[0].endswith("/threads/active"):
            return httpx.Response(
                200,
                json={"threads": [{"id": "900", "parent_id": "20", "type": 11}, {"id": "901", "parent_id": "10", "type": 11}]},
            )
        if "/threads/archived/" in url:
            return httpx.Response(200, json={"threads": [], "has_more": False})
        if "/guilds/" in url and url.split("?")[0].endswith("/channels"):
            return httpx.Response(
                200,
                json=[
                    {"id": "10", "type": 0, "name": "general"},
                    {"id": "20", "type": 0, "name": "mod-log"},
                    {"id": "30", "type": 0, "name": "announcements"},
                ],
            )
        if "/guilds/" in url and "/messages" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return pager(request)

    install_client(monkeypatch, handler)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        "sys.argv",
        ["prog", "1", "json", "guild", "--exclude-name", "mod", "--exclude-channel", "30"],
    )

    assert run_main() == 0
    produced = next((tmp_path / retriever.DEFAULT_LOG_DIR).iterdir())
    channels = {json.loads(line)["channel_id"] for line in read_log_text(produced).splitlines()}
    assert channels == {"10", "901"}, "excluded channels and the thread under one of them are all skipped"


def test_forum_content_is_reached_through_its_threads(monkeypatch, tmp_path):
    """A forum cannot be asked for messages itself; its posts are threads."""
    posts = [message(i, channel_id="800") for i in range(3000, 3003)]
    pager = paging_handler(posts)

    def handler(request):
        url = str(request.url)
        if "/threads/archived/public" in url:
            return httpx.Response(
                200,
                json={
                    "threads": [
                        {
                            "id": "800",
                            "thread_metadata": {"archive_timestamp": "2024-01-01T00:00:00+00:00"},
                        }
                    ],
                    "has_more": False,
                },
            )
        if "/guilds/" in url and url.split("?")[0].endswith("/channels"):
            return httpx.Response(200, json=[{"id": "50", "type": 15}])  # forum only
        if "/guilds/" in url and "/messages" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return pager(request)

    install_client(monkeypatch, handler)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", "1", "json", "guild"])

    assert run_main() == 0
    produced = next((tmp_path / retriever.DEFAULT_LOG_DIR).iterdir())
    ids = {json.loads(line)["id"] for line in read_log_text(produced).splitlines()}
    assert ids == {str(i) for i in range(3000, 3003)}


def test_channel_run_includes_its_own_threads_only(monkeypatch, tmp_path):
    live = [message(i, channel_id="10") for i in range(1000, 1003)]
    live += [message(i, channel_id="900") for i in range(2000, 2002)]
    live += [message(i, channel_id="901") for i in range(4000, 4002)]  # another channel's
    pager = paging_handler(live)

    def handler(request):
        url = str(request.url)
        if url.split("?")[0].endswith("/threads/active"):
            return httpx.Response(
                200,
                json={
                    "threads": [
                        {"id": "900", "parent_id": "10"},
                        {"id": "901", "parent_id": "20"},
                    ]
                },
            )
        if url.split("?")[0].endswith("/channels/10"):
            return httpx.Response(200, json={"name": "general", "type": 0, "guild_id": "1"})
        if "/guilds/" in url and "/messages" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return pager(request)

    install_client(monkeypatch, handler)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", "10", "json", "channel"])

    assert run_main() == 0
    produced = next((tmp_path / retriever.DEFAULT_LOG_DIR).iterdir())
    ids = {json.loads(line)["id"] for line in read_log_text(produced).splitlines()}
    assert ids == {str(i) for i in [*range(1000, 1003), *range(2000, 2002)]}


def test_failed_thread_listing_marks_the_run_incomplete(monkeypatch, tmp_path):
    """Messages still arrive, but the run must not claim to be a complete archive."""
    live = [message(i, channel_id="10") for i in range(1000, 1003)]
    pager = paging_handler(live)

    def handler(request):
        url = str(request.url)
        if "/threads/" in url:
            return httpx.Response(500)
        if "/guilds/" in url and url.split("?")[0].endswith("/channels"):
            return httpx.Response(200, json=[{"id": "10", "type": 0}])
        if "/guilds/" in url and "/messages" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})
        return pager(request)

    install_client(monkeypatch, handler)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", "1", "json", "guild"])

    assert run_main() == 1
    produced = next((tmp_path / retriever.DEFAULT_LOG_DIR).iterdir())
    assert len(read_log_text(produced).splitlines()) == 3, "channel messages are still kept"


def test_unnamed_group_dm_run_writes_a_log(monkeypatch, tmp_path):
    """End to end through main(): the exact input that used to crash before fetching."""
    live = [message(i, channel_id="300") for i in range(1000, 1003)]
    pager = paging_handler(live)

    def handler(request):
        url = str(request.url)
        if url.split("?")[0].endswith("/channels/300"):
            return httpx.Response(
                200,
                json={
                    "type": 3,
                    "name": None,
                    "recipients": [{"username": "alice"}, {"username": "bob"}],
                },
            )
        return pager(request)

    install_client(monkeypatch, handler)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prog", "300", "json", "dm"])

    assert run_main() == 0
    produced = next((tmp_path / retriever.DEFAULT_LOG_DIR).iterdir())
    assert len(read_log_text(produced).splitlines()) == 3
    assert "alice" in produced.name


def test_missing_token_exits_with_a_clear_error(monkeypatch):
    monkeypatch.delenv("DISCORD_TOKEN", raising=False)
    with pytest.raises(SystemExit) as exc:
        retriever.get_auth_token()
    assert exc.value.code == 1


# --- timeouts -----------------------------------------------------------------------


def test_every_timeout_phase_is_bounded():
    # curl_cffi takes (connect, total) where httpx took four separate phases. The property
    # worth holding on to is the same one: neither may be unbounded, or a stalled request
    # outlives the run that made it.
    assert retriever.CONNECT_TIMEOUT > 0
    assert retriever.TOTAL_TIMEOUT > retriever.CONNECT_TIMEOUT


# --- the sign-off -------------------------------------------------------------------


@pytest.mark.parametrize(
    ("size", "expected"),
    [
        (0, "0 B"),
        (575, "575 B"),
        (1024, "1.0 KiB"),
        (3575, "3.5 KiB"),
        (241_300_000, "230.1 MiB"),
        (1024**3, "1.0 GiB"),
        (5 * 1024**4, "5.0 TiB"),
        # Past the last unit it keeps counting in TiB rather than inventing one.
        (2500 * 1024**4, "2,500.0 TiB"),
    ],
)
def test_human_size_is_readable_at_every_scale(size, expected):
    assert retriever.human_size(size) == expected
