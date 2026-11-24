"""The differ's contract: find what is gone, and never invent what is not."""

import json

import pytest

from discord_message_retriever import differ, logfile, retriever

from .conftest import message, paging_handler

LOGGED = [message(i) for i in range(1000, 1250)]  # 250 messages, forces pagination


def write_log(path, messages):
    path.write_text("".join(json.dumps(msg) + "\n" for msg in messages))
    return path


def diff_against(mock_api, live, **kwargs):
    mock_api(paging_handler(live, **kwargs))
    return differ.diff_channel("100", {int(msg["id"]): differ.slim(msg) for msg in LOGGED})


# --- finding real deletions ----------------------------------------------------------


def test_finds_exactly_the_deleted_messages(mock_api):
    live = [m for m in LOGGED if m["id"] not in ("1005", "1100")]
    report = diff_against(mock_api, live)

    assert sorted(m["id"] for m in report.missing) == ["1005", "1100"]
    assert report.present_count == 248
    assert report.verified is True


def test_unchanged_log_reports_nothing(mock_api):
    report = diff_against(mock_api, list(LOGGED))
    assert report.missing_count == 0
    assert report.verified and not report.note


def test_edits_are_reported_separately_from_deletions(mock_api):
    live = [dict(m, content="CHANGED") if m["id"] == "1042" else m for m in LOGGED]
    report = diff_against(mock_api, live)

    assert report.missing_count == 0, "an edited message is still there"
    assert len(report.edited) == 1
    old, new = report.edited[0]
    assert (old["content"], new["content"]) == ("hello", "CHANGED")


# --- refusing to invent deletions ----------------------------------------------------


def test_denied_channel_reports_zero_missing_not_everything(mock_api):
    """A permission change must not read as 'all 250 messages were deleted'."""
    report = diff_against(mock_api, list(LOGGED), denied={"100"})

    assert report.missing_count == 0
    assert report.verified is False
    assert "no access" in report.note


def test_partial_scrape_only_reports_what_it_actually_read(mock_api):
    live = [m for m in LOGGED if m["id"] not in ("1005", "1100")]
    report = diff_against(mock_api, live, die_after_pages=1)

    assert report.verified is False
    assert report.missing_count == 2, "must not claim the unread tail was deleted"
    assert "never checked" in report.note


def test_messages_newer_than_the_log_are_ignored(mock_api):
    live = list(LOGGED) + [message(i) for i in range(2000, 2300)]
    report = diff_against(mock_api, live)

    assert report.missing_count == 0
    assert report.present_count == 250


# --- grouping ------------------------------------------------------------------------


def test_deletions_are_attributed_to_the_right_channel(mock_api, tmp_path):
    logged = [message(i, channel_id="100") for i in range(1000, 1010)]
    logged += [message(i, channel_id="200") for i in range(3000, 3010)]
    mock_api(paging_handler([m for m in logged if m["id"] != "3005"]))

    _, grouped = differ.load_logged(write_log(tmp_path / "log.jsonl", logged))
    reports = {cid: differ.diff_channel(cid, msgs) for cid, msgs in grouped.items()}

    assert reports["100"].missing_count == 0
    assert reports["200"].missing_count == 1


# --- loading logs --------------------------------------------------------------------


def test_valid_jsonl_loads_and_junk_is_skipped(tmp_path):
    path = write_log(tmp_path / "log.jsonl", LOGGED[:5])
    with path.open("a") as fh:
        fh.write("\n")
        fh.write("{not json}\n")

    count, channels = differ.load_logged(path)
    assert count == 5
    assert list(channels["100"]) == [1000, 1001, 1002, 1003, 1004]


def test_only_what_the_report_reads_is_kept_and_a_relogged_message_wins(tmp_path):
    relogged = dict(message(1000, content="later"), embeds=[{"title": "never read"}], attachments=[{"id": "7", "url": "u"}])
    path = write_log(tmp_path / "log.jsonl", [*LOGGED[:2], relogged])

    count, channels = differ.load_logged(path)
    assert count == 3, "every line is counted, as the report's logged total always has"
    assert channels["100"] == {
        1000: {"id": "1000", "content": "later", "author": {"username": "alice", "id": "999"}, "attachments": ({"url": "u"},)},
        1001: {"id": "1001", "content": "hello", "author": {"username": "alice", "id": "999"}, "attachments": ()},
    }


@pytest.mark.parametrize(
    ("magic", "name"),
    [(b"\x28\xb5\x2f\xfd", "zstd"), (b"\x37\x7a\xbc\xaf", "7-Zip"), (b"\x1f\x8b", "gzip")],
)
def test_compressed_logs_are_detected(tmp_path, magic, name):
    path = tmp_path / "log.jsonl"
    path.write_bytes(magic + b"\x00" * 40)
    assert logfile.detect_compression(path) == name

    with pytest.raises(SystemExit):
        differ.load_logged(path)


def test_empty_log_exits_rather_than_reporting_a_clean_bill(tmp_path):
    path = tmp_path / "log.jsonl"
    path.write_text("")
    with pytest.raises(SystemExit):
        differ.load_logged(path)


# --- the report ----------------------------------------------------------------------


def test_report_marks_unverified_channels_and_excludes_them_from_missing(mock_api):
    report = diff_against(mock_api, list(LOGGED), denied={"100"})
    text = "\n".join(differ.build_report([report], "some.jsonl", 250))

    assert "UNVERIFIED" in text
    assert "NOT counted as missing" in text


def test_report_renders_utc_timestamps_and_content(mock_api):
    live = [m for m in LOGGED if m["id"] != "1005"]
    report = diff_against(mock_api, live)
    text = "\n".join(differ.build_report([report], "some.jsonl", 250))

    assert "UTC" in text
    assert "SUMMARY" in text
    assert "hello" in text, "the deleted message's content should be shown"


def test_multiline_content_and_attachments_render(mock_api):
    msg = message(1191168914227200000, content="first line\nsecond line")
    msg["attachments"] = [{"url": "https://cdn.discordapp.com/a.png"}]
    rendered = differ.format_message(msg)

    assert "first line" in rendered
    assert "second line" in rendered
    assert "[attachment] https://cdn.discordapp.com/a.png" in rendered


def test_differ_uses_the_shared_snowflake_helper():
    """Both tools must agree on how an id becomes a timestamp."""
    stamp = differ.timestamp_from_snowflake("1191168914227200000")
    assert stamp == retriever.timestamp_from_snowflake("1191168914227200000")
