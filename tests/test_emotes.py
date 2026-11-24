"""Emotes and stickers: fetch each one once, and never store a worse version of it.

The ids and payload shapes here are real, lifted from the logs in this repo.
"""

import json
import os
import sys
import threading
import time
from compression import zstd

import httpx
import pytest

from discord_message_retriever import emotes, retriever

from .conftest import message

# Real ids from logs/, so the shapes under test are the shapes Discord actually sends.
STATIC_ID = "957722431030722620"  # <:flushedbread:...>
ANIMATED_ID = "613796798795874362"  # <a:widePeepoHappyRightHeart:...>
REACTION_ID = "866550832170270761"  # OMEGALUL
LOTTIE_ID = "749054660769218631"  # "Wave", format_type 3
PNG_STICKER_ID = "1463687676313211012"  # "examplesticker ", format_type 1
GIF_STICKER_ID = "1417580160856887406"  # "example cat", format_type 4

PNG = b"\x89PNG\r\n\x1a\n" + b"payload"
GIF = b"GIF89a" + b"payload"
WEBP = b"RIFF????WEBPVP8 " + b"payload"
LOTTIE = b'{"v":"5.6.2","fr":60,"ip":0,"op":120,"w":320,"h":320}'


def emote_url(asset_id, ext, query=""):
    return f"{emotes.EMOJI_CDN}/{asset_id}.{ext}{query}"


def settings():
    return emotes.EmoteSettings()


def fetch(job, outdir):
    """Run one job through the worker, as the pool would."""
    return emotes.download_asset(job, str(outdir), settings())


def run_pool(jobs, tmp_path, workers=None):
    """Drive a pool over `jobs` to completion and return it."""
    pool = emotes.EmotePool(tmp_path / "emotes", tmp_path / "stickers", settings(), workers=workers)
    try:
        pool.submit(jobs)
        pool.finish()
    finally:
        pool.close()
    return pool


# --- discovery: emotes in message content ---------------------------------------------


def test_inline_emote_is_found():
    jobs = emotes.collect_jobs(message(1, content=f"lol <:flushedbread:{STATIC_ID}> yeah"))

    assert jobs == [
        {
            "kind": "emote",
            "asset_id": STATIC_ID,
            "name": "flushedbread",
            "animated": False,
            "format_type": 0,
        }
    ]


def test_animated_inline_emote_is_marked_animated():
    jobs = emotes.collect_jobs(message(1, content=f"<a:widePeepoHappy:{ANIMATED_ID}>"))

    assert jobs[0]["animated"] is True


def test_the_same_emote_twice_in_one_message_is_one_job():
    content = f"<:a:{STATIC_ID}> " * 20
    assert len(emotes.collect_jobs(message(1, content=content))) == 1


def test_several_distinct_emotes_are_several_jobs():
    content = " ".join(f"<:e{n}:{1000000000000000000 + n}>" for n in range(9))

    assert len(emotes.collect_jobs(message(1, content=content))) == 9


@pytest.mark.parametrize(
    "content",
    [
        "<:name:123>",  # id far too short to be a snowflake
        f"<:na me:{STATIC_ID}>",  # space in the name
        f"<::{STATIC_ID}>",  # empty name
        "<:n:12345678901234567890123456>",  # 26 digits, past the bound
        f"<#{STATIC_ID}>",  # channel mention
        f"<@{STATIC_ID}>",  # user mention
        "<t:1700000000:R>",  # timestamp
        "plain text",
        "",
    ],
)
def test_lookalikes_are_not_emotes(content):
    assert emotes.collect_jobs(message(1, content=content)) == []


def test_a_message_with_no_content_key_is_fine():
    assert emotes.collect_jobs({"id": "1"}) == []


def test_a_pathological_content_string_does_not_hang():
    """The {1,64} and {15,25} bounds are what make this true, so pin them."""
    hostile = "<:" + "a" * 100_000 + ":1>"

    started = time.monotonic()
    emotes.collect_jobs(message(1, content=hostile))

    assert time.monotonic() - started < 1.0


# --- discovery: reactions --------------------------------------------------------------


def test_reaction_emoji_becomes_a_job():
    msg = message(1, content="")
    msg["reactions"] = [
        {"emoji": {"id": REACTION_ID, "name": "OMEGALUL"}, "count": 1},
    ]

    assert emotes.collect_jobs(msg) == [
        {
            "kind": "emote",
            "asset_id": REACTION_ID,
            "name": "OMEGALUL",
            "animated": False,
            "format_type": 0,
        }
    ]


def test_reaction_without_an_animated_key_is_static():
    """Discord sends `animated` only when true, so its absence is the static case."""
    msg = message(1, content="")
    msg["reactions"] = [{"emoji": {"id": REACTION_ID, "name": "perishfur"}, "count": 2}]

    assert emotes.collect_jobs(msg)[0]["animated"] is False


def test_animated_reaction_is_marked_animated():
    msg = message(1, content="")
    msg["reactions"] = [{"emoji": {"id": ANIMATED_ID, "name": "ohmyyyyyy", "animated": True}, "count": 2}]

    assert emotes.collect_jobs(msg)[0]["animated"] is True


def test_unicode_reaction_is_skipped():
    """id is explicitly null and name holds the character; there is nothing to fetch."""
    msg = message(1, content="")
    msg["reactions"] = [{"emoji": {"id": None, "name": "\U0001f1f3"}, "count": 1}]

    assert emotes.collect_jobs(msg) == []


def test_inline_animated_evidence_beats_a_static_reaction():
    """Absence of `animated` means "not stated", so it must never overwrite a yes."""
    msg = message(1, content=f"<a:dance:{ANIMATED_ID}>")
    msg["reactions"] = [{"emoji": {"id": ANIMATED_ID, "name": "dance"}, "count": 1}]

    jobs = emotes.collect_jobs(msg)

    assert len(jobs) == 1
    assert jobs[0]["animated"] is True


# --- discovery: stickers ---------------------------------------------------------------


def test_sticker_items_become_jobs():
    msg = message(1, content="")
    msg["sticker_items"] = [{"id": PNG_STICKER_ID, "name": "examplesticker ", "format_type": 1}]

    assert emotes.collect_jobs(msg) == [
        {
            "kind": "sticker",
            "asset_id": PNG_STICKER_ID,
            "name": "examplesticker ",
            "animated": False,
            "format_type": 1,
        }
    ]


def test_the_legacy_stickers_array_is_read_too():
    msg = message(1, content="")
    msg["stickers"] = [{"id": LOTTIE_ID, "name": "Snuggle", "format_type": 2, "tags": "x"}]

    assert len(emotes.collect_jobs(msg)) == 1


def test_a_sticker_in_both_arrays_is_one_job():
    """Real messages carry the same sticker in both; deduping by id is the whole point."""
    msg = message(1, content="")
    msg["stickers"] = [{"id": LOTTIE_ID, "name": "Cheer", "format_type": 3, "tags": "x"}]
    msg["sticker_items"] = [{"id": LOTTIE_ID, "name": "Cheer", "format_type": 3}]

    assert len(emotes.collect_jobs(msg)) == 1


def test_an_emote_and_a_sticker_are_separate_jobs():
    msg = message(1, content=f"<:a:{STATIC_ID}>")
    msg["sticker_items"] = [{"id": LOTTIE_ID, "name": "Wave", "format_type": 3}]

    assert {job["kind"] for job in emotes.collect_jobs(msg)} == {"emote", "sticker"}


# --- discovery: forwards, embeds, polls and components ----------------------------------


def test_a_forward_yields_the_emotes_and_stickers_in_its_snapshot():
    """A forward has empty content of its own; the real message is in `message_snapshots`."""
    msg = message(1, content="")
    msg["message_reference"] = {"type": 1, "channel_id": "200", "message_id": "300"}
    msg["message_snapshots"] = [
        {
            "message": {
                "type": 0,
                "content": f"<:flushedbread:{STATIC_ID}> <a:widePeepoHappy:{ANIMATED_ID}>",
                "sticker_items": [{"id": LOTTIE_ID, "name": "Wave", "format_type": 3}],
                "embeds": [],
                "attachments": [],
            }
        }
    ]

    assert emotes.collect_jobs(msg) == [
        {"kind": "emote", "asset_id": STATIC_ID, "name": "flushedbread", "animated": False, "format_type": 0},
        {"kind": "emote", "asset_id": ANIMATED_ID, "name": "widePeepoHappy", "animated": True, "format_type": 0},
        {"kind": "sticker", "asset_id": LOTTIE_ID, "name": "Wave", "animated": False, "format_type": 3},
    ]


def test_an_emote_in_a_bot_embed_is_found():
    msg = message(1, content="")
    msg["embeds"] = [
        {
            "type": "rich",
            "title": "Leaderboard",
            "description": f"<a:widePeepoHappy:{ANIMATED_ID}> 1st place",
            "fields": [{"name": "Prize", "value": f"<:flushedbread:{STATIC_ID}>"}],
        }
    ]

    assert [(job["asset_id"], job["animated"]) for job in emotes.collect_jobs(msg)] == [
        (ANIMATED_ID, True),
        (STATIC_ID, False),
    ]


def test_poll_answer_and_button_emoji_become_jobs():
    msg = message(1, content="")
    msg["poll"] = {
        "question": {"text": "Which?"},
        "answers": [
            {"answer_id": 1, "poll_media": {"text": "This", "emoji": {"id": REACTION_ID, "name": "OMEGALUL"}}},
            {"answer_id": 2, "poll_media": {"text": "That", "emoji": {"id": None, "name": "\U0001f1f3"}}},
        ],
    }
    button = {"type": 2, "label": "Join", "emoji": {"id": ANIMATED_ID, "name": "dance", "animated": True}}
    msg["components"] = [{"type": 1, "components": [button]}]

    assert [(job["asset_id"], job["animated"]) for job in emotes.collect_jobs(msg)] == [
        (REACTION_ID, False),
        (ANIMATED_ID, True),
    ]


@pytest.mark.parametrize("asset_id", ["../../../tmp/x", "12/34", "١٢٣"])
def test_an_id_that_is_not_a_plain_number_is_never_used(asset_id):
    """The id goes into a filename and a URL, so anything but ASCII digits is dropped."""
    msg = message(1, content="")
    msg["reactions"] = [{"emoji": {"id": asset_id, "name": "x"}, "count": 1}]
    msg["sticker_items"] = [{"id": asset_id, "name": "x", "format_type": 1}]

    assert emotes.collect_jobs(msg) == []


# --- URL candidate tables ---------------------------------------------------------------


def test_static_emote_asks_only_for_png():
    assert emotes.emote_candidates(STATIC_ID, False) == [(".png", f"{emotes.EMOJI_CDN}/{STATIC_ID}.png")]


def test_animated_emote_tries_webp_before_png():
    """PNG first would succeed and silently store one frame of an animation."""
    extensions = [ext for ext, _ in emotes.emote_candidates(ANIMATED_ID, True)]

    assert extensions == [".gif", ".webp", ".png"]


def test_the_animated_webp_asks_for_animation():
    _, url = emotes.emote_candidates(ANIMATED_ID, True)[1]

    assert url.endswith(".webp?animated=true"), "without this the CDN sends one frame"


@pytest.mark.parametrize("format_type", [1, 2])
def test_png_and_apng_stickers_share_one_url(format_type):
    assert emotes.sticker_candidates(PNG_STICKER_ID, format_type) == [(".png", f"{emotes.STICKER_CDN}/{PNG_STICKER_ID}.png")]


def test_lottie_sticker_is_json_from_the_cdn():
    assert emotes.sticker_candidates(LOTTIE_ID, 3) == [(".json", f"{emotes.STICKER_CDN}/{LOTTIE_ID}.json")]


def test_gif_sticker_prefers_the_media_host():
    """The CDN 404s GIF stickers, so asking it first wastes a round trip on every one."""
    urls = [url for _, url in emotes.sticker_candidates(GIF_STICKER_ID, 4)]

    assert urls[0].startswith(emotes.STICKER_MEDIA)
    assert urls[0].endswith("?size=320"), "the media host downscales without it"
    assert urls[-1].startswith(emotes.STICKER_CDN)


def test_an_unknown_sticker_format_has_no_candidates():
    assert emotes.sticker_candidates(LOTTIE_ID, 99) == []


# --- fetching: the fallback chain --------------------------------------------------------


def test_animated_emote_prefers_gif(stub_fetch, tmp_path):
    calls = stub_fetch({emote_url(ANIMATED_ID, "gif"): GIF})

    job, status, _, path = fetch(emotes.emote_job(ANIMATED_ID, "dance", True), tmp_path)

    assert status == emotes.STATUS_OK
    assert path.endswith(f"dance_{ANIMATED_ID}.gif")
    assert len(calls) == 1


def test_animated_emote_prefers_webp_over_png(stub_fetch, tmp_path):
    """The critical one: a served PNG would look fine and be a single frame."""
    png_url = emote_url(ANIMATED_ID, "png")
    calls = stub_fetch(
        {
            emote_url(ANIMATED_ID, "gif"): 415,
            emote_url(ANIMATED_ID, "webp", "?animated=true"): WEBP,
            png_url: PNG,  # present, and must not be reached
        }
    )

    _, status, _, path = fetch(emotes.emote_job(ANIMATED_ID, "dance", True), tmp_path)

    assert status == emotes.STATUS_OK
    assert path.endswith(".webp")
    assert png_url not in calls, "PNG was reached despite an animated WebP being available"


def test_animated_emote_falls_back_to_png_last(stub_fetch, tmp_path):
    stub_fetch(
        {
            emote_url(ANIMATED_ID, "gif"): 415,
            emote_url(ANIMATED_ID, "webp", "?animated=true"): 404,
            emote_url(ANIMATED_ID, "png"): PNG,
        }
    )

    _, status, _, path = fetch(emotes.emote_job(ANIMATED_ID, "d", True), tmp_path)

    assert status == emotes.STATUS_OK
    assert path.endswith(".png")


@pytest.mark.parametrize("code", [404, 415])
def test_both_absent_codes_move_to_the_next_candidate(stub_fetch, tmp_path, code):
    stub_fetch(
        {
            emote_url(ANIMATED_ID, "gif"): code,
            emote_url(ANIMATED_ID, "webp", "?animated=true"): WEBP,
        }
    )

    _, status, _, path = fetch(emotes.emote_job(ANIMATED_ID, "d", True), tmp_path)

    assert (status, path.endswith(".webp")) == (emotes.STATUS_OK, True)


def test_every_candidate_refused_is_unavailable_not_failed(stub_fetch, tmp_path):
    """A deleted emote answers the same forever, so it must not fail the run."""
    stub_fetch({})  # everything 404s

    _, status, _, path = fetch(emotes.emote_job(STATIC_ID, "gone", False), tmp_path)

    assert status == emotes.STATUS_UNAVAILABLE
    assert path is None
    assert not list(tmp_path.iterdir())


def test_a_transport_error_stops_the_chain(stub_fetch, tmp_path):
    """A 5xx says nothing about which formats exist; carrying on would store a WebP."""
    webp_url = emote_url(ANIMATED_ID, "webp", "?animated=true")
    calls = stub_fetch({emote_url(ANIMATED_ID, "gif"): httpx.ConnectError("boom"), webp_url: WEBP})

    _, status, detail, _ = fetch(emotes.emote_job(ANIMATED_ID, "d", True), tmp_path)

    assert status == emotes.STATUS_FAILED
    assert "ConnectError" in detail
    assert webp_url not in calls, "a transport error was mistaken for a missing format"


def test_an_apng_sticker_is_never_probed_as_lottie(stub_fetch, tmp_path):
    """An APNG also serves valid Lottie JSON, so probing would store the wrong thing."""
    json_url = f"{emotes.STICKER_CDN}/{PNG_STICKER_ID}.json"
    calls = stub_fetch({f"{emotes.STICKER_CDN}/{PNG_STICKER_ID}.png": PNG, json_url: LOTTIE})

    _, status, _, path = fetch(emotes.sticker_job(PNG_STICKER_ID, "Snuggle", 2), tmp_path)

    assert (status, calls) == (emotes.STATUS_OK, [f"{emotes.STICKER_CDN}/{PNG_STICKER_ID}.png"])
    assert path.endswith(".png")


def test_lottie_sticker_is_saved_as_raw_json(stub_fetch, tmp_path):
    stub_fetch({f"{emotes.STICKER_CDN}/{LOTTIE_ID}.json": LOTTIE})

    _, status, _, path = fetch(emotes.sticker_job(LOTTIE_ID, "Wave", 3), tmp_path)

    assert status == emotes.STATUS_OK
    assert path.endswith(f"Wave_{LOTTIE_ID}.json")
    # Byte-identical: nothing decodes or re-renders it.
    assert (tmp_path / f"Wave_{LOTTIE_ID}.json").read_bytes() == LOTTIE


def test_gif_sticker_falls_back_to_the_cdn(stub_fetch, tmp_path):
    cdn_url = f"{emotes.STICKER_CDN}/{GIF_STICKER_ID}.gif"
    calls = stub_fetch({cdn_url: GIF})

    _, status, _, path = fetch(emotes.sticker_job(GIF_STICKER_ID, "cat", 4), tmp_path)

    assert status == emotes.STATUS_OK
    assert path.endswith(".gif")
    assert calls[-1] == cdn_url and len(calls) == 3


def test_unknown_sticker_format_is_reported_not_guessed(stub_fetch, tmp_path):
    calls = stub_fetch({})

    _, status, detail, _ = fetch(emotes.sticker_job(LOTTIE_ID, "odd", 99), tmp_path)

    assert status == emotes.STATUS_UNKNOWN_FORMAT
    assert "99" in detail
    assert calls == [], "a URL was guessed for an unknown format"


# --- naming ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("pepeHm", "pepeHm"),
        ("Furry Snow Leopard Hmmm", "Furry Snow Leopard Hmmm"),
        ("splurge #mychannel", "splurge _mychannel"),
        ("a/b", "a_b"),
        ("a\\b", "a_b"),
        ("a?b", "a_b"),
        ("a:b", "a_b"),
        ("a<b", "a_b"),
        ("a>b", "a_b"),
        ("a|b", "a_b"),
        ("a*b", "a_b"),
        ('a"b', "a_b"),
        ("a\tb", "a_b"),
        ("a\nb", "a_b"),
        ("a\x00b", "a_b"),
        ("///", "___"),  # one for one, never squeezed
        ("trailing ", "trailing "),  # preserved, matching the reference
        ("Alright...", "Alright..."),
        ("ハローワールド", "ハローワールド"),
        ("café", "café"),
        ("", ""),
    ],
)
def test_sanitise_name(raw, expected):
    assert emotes.sanitise_name(raw) == expected


def test_a_long_name_is_never_truncated():
    name = "x" * 200

    assert len(emotes.sanitise_name(name)) == 200


def test_filename_matches_the_reference_shape():
    job = emotes.emote_job(STATIC_ID, "pepeHm", False)

    assert emotes.asset_filename(job, ".png") == f"pepeHm_{STATIC_ID}.png"


def test_an_unnamed_asset_still_gets_a_filename():
    assert emotes.asset_filename(emotes.emote_job(STATIC_ID, "", False), ".png") == (f"_{STATIC_ID}.png")


def test_names_that_sanitise_alike_still_get_two_files():
    """Why no collision handling is needed: the id already separates them."""
    first = emotes.asset_filename(emotes.emote_job("111111111111111111", "a/b", False), ".png")
    second = emotes.asset_filename(emotes.emote_job("222222222222222222", "a:b", False), ".png")

    assert first != second


# --- the skip check ----------------------------------------------------------------------


def test_an_existing_file_is_not_re_requested(stub_fetch, tmp_path):
    (tmp_path / "emotes").mkdir()
    (tmp_path / "emotes" / f"flushedbread_{STATIC_ID}.png").write_bytes(PNG)
    calls = stub_fetch({emote_url(STATIC_ID, "png"): PNG})

    pool = run_pool([emotes.emote_job(STATIC_ID, "flushedbread", False)], tmp_path)

    assert pool.counts[emotes.STATUS_EXISTS] == 1
    assert calls == []


def test_a_webp_from_last_run_stops_the_gif_being_re_requested(stub_fetch, tmp_path):
    """Keying on the id is what makes this work without knowing which formats were tried."""
    (tmp_path / "emotes").mkdir()
    (tmp_path / "emotes" / f"dance_{ANIMATED_ID}.webp").write_bytes(WEBP)
    calls = stub_fetch({emote_url(ANIMATED_ID, "gif"): GIF})

    pool = run_pool([emotes.emote_job(ANIMATED_ID, "dance", True)], tmp_path)

    assert pool.counts[emotes.STATUS_EXISTS] == 1
    assert calls == []


def test_the_skip_check_keys_on_the_id_not_the_name(stub_fetch, tmp_path):
    """A renamed emote must not download a second time under its new name."""
    (tmp_path / "emotes").mkdir()
    (tmp_path / "emotes" / f"oldname_{STATIC_ID}.png").write_bytes(PNG)
    calls = stub_fetch({emote_url(STATIC_ID, "png"): PNG})

    pool = run_pool([emotes.emote_job(STATIC_ID, "newname", False)], tmp_path)

    assert pool.counts[emotes.STATUS_EXISTS] == 1
    assert calls == []
    assert not (tmp_path / "emotes" / f"newname_{STATIC_ID}.png").exists()


def test_an_emote_named_with_an_underscore_still_resolves(stub_fetch, tmp_path):
    """rpartition, not partition: only the last segment is the id."""
    (tmp_path / "emotes").mkdir()
    (tmp_path / "emotes" / f"foo_123_{STATIC_ID}.png").write_bytes(PNG)
    calls = stub_fetch({emote_url(STATIC_ID, "png"): PNG})

    pool = run_pool([emotes.emote_job(STATIC_ID, "foo_123", False)], tmp_path)

    assert (pool.counts[emotes.STATUS_EXISTS], calls) == (1, [])


def test_a_second_run_downloads_nothing(stub_fetch, tmp_path):
    jobs = [
        emotes.emote_job(STATIC_ID, "a", False),
        emotes.sticker_job(LOTTIE_ID, "Wave", 3),
    ]
    payloads = {
        emote_url(STATIC_ID, "png"): PNG,
        f"{emotes.STICKER_CDN}/{LOTTIE_ID}.json": LOTTIE,
    }
    calls = stub_fetch(payloads)

    first = run_pool(jobs, tmp_path)
    calls.clear()
    second = run_pool(jobs, tmp_path)

    assert first.counts[emotes.STATUS_OK] == 2
    assert second.counts[emotes.STATUS_EXISTS] == 2
    assert calls == []


def test_staging_files_and_dotfiles_are_not_stored_assets(stub_fetch, tmp_path):
    (tmp_path / "emotes").mkdir()
    (tmp_path / "emotes" / f"a_{STATIC_ID}.png.4242.part").write_bytes(b"torso")
    (tmp_path / "emotes" / ".DS_Store").write_bytes(b"junk")
    calls = stub_fetch({emote_url(STATIC_ID, "png"): PNG})

    pool = run_pool([emotes.emote_job(STATIC_ID, "a", False)], tmp_path)

    assert pool.counts[emotes.STATUS_OK] == 1, "a .part was mistaken for a finished file"
    assert len(calls) == 1


def test_the_directory_scan_clears_staging_files_a_killed_run_left(stub_fetch, tmp_path):
    """A hard kill mid-write skips the finally; the next run's scan cleans up after it."""
    (tmp_path / "emotes").mkdir()
    abandoned = tmp_path / "emotes" / f"a_{STATIC_ID}.png.4242.part"
    abandoned.write_bytes(b"torso")
    over_an_hour_ago = time.time() - emotes.STALE_PARTIAL_AGE - 60
    os.utime(abandoned, (over_an_hour_ago, over_an_hour_ago))
    live = tmp_path / "emotes" / f"b_{ANIMATED_ID}.gif.4343.part"
    live.write_bytes(b"a concurrent run, mid-write")
    stub_fetch({emote_url(STATIC_ID, "png"): PNG})

    run_pool([emotes.emote_job(STATIC_ID, "a", False)], tmp_path)

    assert not abandoned.exists()
    assert live.exists(), "a staging file young enough to be live is not ours to remove"


def test_an_absent_directory_holds_nothing():
    assert emotes.AssetDirectory("/nonexistent/nowhere").holds("123") is None


def test_a_write_that_fails_leaves_neither_a_partial_nor_a_final_name(tmp_path, monkeypatch):
    """The staging file is the whole point: a final name must never hold a torso."""
    destination = tmp_path / f"a_{STATIC_ID}.png"

    def exploding_replace(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr(os, "replace", exploding_replace)

    with pytest.raises(OSError):
        emotes._write_bytes(PNG, str(destination))

    assert not destination.exists(), "a failed write claimed the final name"
    assert not list(tmp_path.glob("*.part")), "the staging file was left behind"


def test_the_bytes_go_to_a_staging_file_before_the_final_name(tmp_path, monkeypatch):
    """Proves the destination is never opened directly, only renamed into place."""
    destination = tmp_path / f"a_{STATIC_ID}.png"
    seen = {}

    real_replace = os.replace

    def watching_replace(src, dst):
        seen["src"] = str(src)
        seen["existed_before_rename"] = os.path.exists(dst)
        return real_replace(src, dst)

    monkeypatch.setattr(os, "replace", watching_replace)
    emotes._write_bytes(PNG, str(destination))

    assert seen["src"].endswith(".part")
    assert seen["existed_before_rename"] is False
    assert destination.read_bytes() == PNG


# --- in-process dedup --------------------------------------------------------------------


def test_the_same_emote_across_many_messages_is_fetched_once(stub_fetch, tmp_path):
    calls = stub_fetch({emote_url(STATIC_ID, "png"): PNG})
    job = emotes.emote_job(STATIC_ID, "a", False)

    pool = emotes.EmotePool(tmp_path / "emotes", tmp_path / "stickers", settings())
    try:
        for _ in range(500):
            pool.submit([dict(job)])
        pool.finish()
    finally:
        pool.close()

    assert len(calls) == 1
    assert (pool.submitted, pool.repeats) == (1, 499)
    assert pool.counts[emotes.STATUS_OK] == 1


def test_the_directory_is_scanned_at_most_once(stub_fetch, tmp_path, monkeypatch):
    """The no-filesystem-spam guarantee: one scandir per directory for the whole run."""
    calls = stub_fetch({})
    scans = []
    real_scandir = os.scandir
    monkeypatch.setattr(os, "scandir", lambda path: (scans.append(str(path)), real_scandir(path))[1])

    pool = emotes.EmotePool(tmp_path / "emotes", tmp_path / "stickers", settings())
    (tmp_path / "emotes").mkdir()
    (tmp_path / "stickers").mkdir()
    try:
        for n in range(300):
            pool.submit(
                [
                    emotes.emote_job(f"{1000000000000000000 + n}", "e", False),
                    emotes.sticker_job(f"{2000000000000000000 + n}", "s", 1),
                ]
            )
        pool.finish()
    finally:
        pool.close()

    assert len(scans) == 2, f"expected one scan per directory, saw {scans}"
    assert len(calls) == 600, "every distinct id should still be fetched"


def test_a_repeat_is_not_tallied(stub_fetch, tmp_path):
    """Counting occurrences would bury the real numbers under a six-figure skip count."""
    stub_fetch({emote_url(STATIC_ID, "png"): PNG})
    job = emotes.emote_job(STATIC_ID, "a", False)

    pool = emotes.EmotePool(tmp_path / "emotes", tmp_path / "stickers", settings())
    try:
        for _ in range(50):
            pool.submit([dict(job)])
        pool.finish()
    finally:
        pool.close()

    assert sum(pool.counts.values()) == 1


def test_an_emote_and_a_sticker_sharing_an_id_are_both_fetched(stub_fetch, tmp_path):
    """The seen map keys on (kind, id), not id alone."""
    calls = stub_fetch(
        {
            emote_url(LOTTIE_ID, "png"): PNG,
            f"{emotes.STICKER_CDN}/{LOTTIE_ID}.png": PNG,
        }
    )

    pool = run_pool(
        [emotes.emote_job(LOTTIE_ID, "a", False), emotes.sticker_job(LOTTIE_ID, "b", 1)],
        tmp_path,
    )

    assert pool.counts[emotes.STATUS_OK] == 2
    assert len(calls) == 2


def test_merge_jobs_keeps_animated_evidence():
    merged = emotes.merge_jobs(
        [
            emotes.emote_job(ANIMATED_ID, "d", True),
            emotes.emote_job(ANIMATED_ID, "d", False),
        ]
    )

    assert list(merged.values())[0]["animated"] is True


# --- pool mechanics ----------------------------------------------------------------------


def test_nothing_is_created_when_nothing_is_submitted(tmp_path):
    pool = emotes.EmotePool(tmp_path / "emotes", tmp_path / "stickers", settings())
    pool.close()

    assert not (tmp_path / "emotes").exists()
    assert not (tmp_path / "stickers").exists()


def test_concurrent_downloads_never_exceed_the_worker_count(monkeypatch, tmp_path):
    state = {"now": 0, "high": 0}
    lock = threading.Lock()

    def tracking(job, outdir, settings_, client=None):
        with lock:
            state["now"] += 1
            state["high"] = max(state["high"], state["now"])
        time.sleep(0.02)
        with lock:
            state["now"] -= 1
        return job, emotes.STATUS_OK, "", "x"

    monkeypatch.setattr(emotes, "download_asset", tracking)
    jobs = [emotes.emote_job(f"{1000000000000000000 + n}", "e", False) for n in range(12)]

    run_pool(jobs, tmp_path, workers=2)

    assert state["high"] <= 2


def test_a_failure_is_recorded_not_raised(stub_fetch, tmp_path):
    stub_fetch({emote_url(STATIC_ID, "png"): httpx.ConnectError("boom")})

    pool = run_pool([emotes.emote_job(STATIC_ID, "a", False)], tmp_path)

    assert pool.counts[emotes.STATUS_FAILED] == 1
    recorded = [json.loads(line) for line in (tmp_path / "emotes.failed.jsonl").read_text().splitlines() if line.strip()]
    assert recorded[0]["asset_id"] == STATIC_ID
    assert "error" in recorded[0]


def test_failures_are_filed_per_kind(stub_fetch, tmp_path):
    stub_fetch(
        {
            emote_url(STATIC_ID, "png"): httpx.ConnectError("boom"),
            f"{emotes.STICKER_CDN}/{PNG_STICKER_ID}.png": httpx.ConnectError("boom"),
        }
    )

    run_pool(
        [
            emotes.emote_job(STATIC_ID, "a", False),
            emotes.sticker_job(PNG_STICKER_ID, "b", 1),
        ],
        tmp_path,
    )

    assert (tmp_path / "emotes.failed.jsonl").exists()
    assert (tmp_path / "stickers.failed.jsonl").exists()


def test_no_rescue_file_is_ever_written(stub_fetch, tmp_path):
    """These URLs never expire, so the rescue machinery must stay absent."""
    stub_fetch({emote_url(STATIC_ID, "png"): PNG})

    run_pool([emotes.emote_job(STATIC_ID, "a", False)], tmp_path)

    assert list(tmp_path.rglob("*.rescue.jsonl")) == []


# --- summarise ---------------------------------------------------------------------------


def test_every_status_appears_in_the_summary():
    """attachments.summarise silently drops unlisted statuses; make that impossible here."""
    statuses = [value for name, value in vars(emotes).items() if name.startswith("STATUS_") and isinstance(value, str)]
    rendered = emotes.summarise({status: 1 for status in statuses})

    assert statuses, "no STATUS_ constants found, so this test proves nothing"
    for status in statuses:
        assert status in rendered, f"{status} is missing from summarise()'s order list"


def test_summarise_of_an_empty_counter():
    assert emotes.summarise({}) == "nothing to do"


# --- the real _fetch, against a mock transport --------------------------------------------


def transport(handler):
    return httpx.Client(transport=httpx.MockTransport(handler), follow_redirects=True)


@pytest.mark.parametrize("code", [404, 415])
def test_fetch_reads_absent_formats_as_an_answer(code):
    with transport(lambda request: httpx.Response(code)) as client:
        assert emotes._fetch("https://x/y.png", 1000, client) == (None, code)


def test_fetch_returns_the_body():
    with transport(lambda request: httpx.Response(200, content=PNG)) as client:
        assert emotes._fetch("https://x/y.png", 1000, client) == (PNG, None)


def test_fetch_raises_on_a_server_error():
    with transport(lambda request: httpx.Response(500)) as client, pytest.raises(httpx.HTTPStatusError):
        emotes._fetch("https://x/y.png", 1000, client)


def test_fetch_refuses_to_buffer_past_the_cap():
    with transport(lambda request: httpx.Response(200, content=b"x" * 5000)) as client, pytest.raises(ValueError, match="larger than"):
        emotes._fetch("https://x/y.png", 100, client)


# --- the standalone tool -------------------------------------------------------------------


def write_log(tmp_path):
    """A log carrying one emote, one animated emote, one reaction and one sticker."""
    first = message(1, content=f"hey <:flushedbread:{STATIC_ID}> <a:dance:{ANIMATED_ID}>")
    second = message(2, content="")
    second["reactions"] = [{"emoji": {"id": REACTION_ID, "name": "OMEGALUL"}, "count": 1}]
    second["sticker_items"] = [{"id": LOTTIE_ID, "name": "Wave", "format_type": 3}]
    # The same emotes again, to prove the scan collapses them.
    third = message(3, content=f"<:flushedbread:{STATIC_ID}>")

    path = tmp_path / "log.jsonl"
    path.write_text("".join(f"{json.dumps(m)}\n" for m in (first, second, third)))
    return path


def all_payloads():
    return {
        emote_url(STATIC_ID, "png"): PNG,
        emote_url(ANIMATED_ID, "gif"): GIF,
        emote_url(REACTION_ID, "png"): PNG,
        f"{emotes.STICKER_CDN}/{LOTTIE_ID}.json": LOTTIE,
    }


def run_cli(monkeypatch, argv):
    monkeypatch.setattr(sys, "argv", argv)
    try:
        emotes.main()
    except SystemExit as exc:
        return exc.code or 0
    return 0


def test_scan_log_collapses_repeats(tmp_path):
    jobs = emotes.scan_log_for_assets(str(write_log(tmp_path)))

    assert len(jobs) == 4
    animated = {job["asset_id"]: job["animated"] for job in jobs}
    assert animated[ANIMATED_ID] is True
    assert animated[STATIC_ID] is False


def test_standalone_downloads_from_a_log(stub_fetch, tmp_path, monkeypatch):
    calls = stub_fetch(all_payloads())
    log = write_log(tmp_path)

    code = run_cli(
        monkeypatch,
        [
            "discord-emote-download",
            str(log),
            "--emote-dir",
            str(tmp_path / "emotes"),
            "--sticker-dir",
            str(tmp_path / "stickers"),
        ],
    )

    assert code == 0
    assert (tmp_path / "emotes" / f"flushedbread_{STATIC_ID}.png").exists()
    assert (tmp_path / "emotes" / f"dance_{ANIMATED_ID}.gif").exists()
    assert (tmp_path / "emotes" / f"OMEGALUL_{REACTION_ID}.png").exists()
    assert (tmp_path / "stickers" / f"Wave_{LOTTIE_ID}.json").exists()
    assert len(calls) == 4, "each distinct asset should be fetched exactly once"


def test_standalone_is_idempotent(stub_fetch, tmp_path, monkeypatch):
    calls = stub_fetch(all_payloads())
    log = write_log(tmp_path)
    argv = [
        "discord-emote-download",
        str(log),
        "--emote-dir",
        str(tmp_path / "emotes"),
        "--sticker-dir",
        str(tmp_path / "stickers"),
    ]

    run_cli(monkeypatch, argv)
    calls.clear()
    assert run_cli(monkeypatch, argv) == 0

    assert calls == []


def test_standalone_needs_no_token(stub_fetch, tmp_path, monkeypatch):
    """The CDN is unauthenticated, so this must work with no DISCORD_TOKEN set at all."""
    monkeypatch.delenv("DISCORD_TOKEN", raising=False)
    stub_fetch(all_payloads())

    code = run_cli(
        monkeypatch,
        [
            "discord-emote-download",
            str(write_log(tmp_path)),
            "--emote-dir",
            str(tmp_path / "emotes"),
            "--sticker-dir",
            str(tmp_path / "stickers"),
        ],
    )

    assert code == 0


def test_standalone_exits_one_when_a_download_fails(stub_fetch, tmp_path, monkeypatch):
    payloads = all_payloads()
    payloads[emote_url(STATIC_ID, "png")] = httpx.ConnectError("boom")
    stub_fetch(payloads)

    code = run_cli(
        monkeypatch,
        [
            "discord-emote-download",
            str(write_log(tmp_path)),
            "--emote-dir",
            str(tmp_path / "emotes"),
            "--sticker-dir",
            str(tmp_path / "stickers"),
        ],
    )

    assert code == 1


def test_standalone_rejects_an_archive_it_cannot_stream(tmp_path, monkeypatch):
    archive = tmp_path / "log.jsonl.7z"
    archive.write_bytes(b"\x37\x7a\xbc\xaf\x27\x1c" + b"whatever")

    assert run_cli(monkeypatch, ["discord-emote-download", str(archive)]) == 1


def test_standalone_reads_a_zstd_log(stub_fetch, tmp_path, monkeypatch):
    stub_fetch(all_payloads())
    plain = write_log(tmp_path)
    compressed = tmp_path / "log.jsonl.zst"
    compressed.write_bytes(zstd.compress(plain.read_bytes()))
    plain.unlink()

    code = run_cli(
        monkeypatch,
        [
            "discord-emote-download",
            str(compressed),
            "--emote-dir",
            str(tmp_path / "emotes"),
            "--sticker-dir",
            str(tmp_path / "stickers"),
        ],
    )

    assert code == 0
    assert os.listdir(tmp_path / "emotes"), "the emotes in the zstd log must be collected"


# --- end to end through the retriever -------------------------------------------------------


@pytest.fixture
def retriever_api(mock_api, monkeypatch):
    """A fake Discord serving one channel of messages, wired into the retriever."""

    def install(messages):
        from .conftest import paging_handler

        client = mock_api(paging_handler(messages))
        monkeypatch.setattr(retriever, "build_client", lambda token: client)
        monkeypatch.setenv("DISCORD_TOKEN", "x")
        return client

    return install


def run_retriever(monkeypatch, argv):
    monkeypatch.setattr(sys, "argv", argv)
    try:
        retriever.main()
    except SystemExit as exc:
        return exc.code or 0
    return 0


def test_retriever_downloads_emotes_during_the_walk(retriever_api, stub_fetch, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    retriever_api([message(500, content=f"<:flushedbread:{STATIC_ID}>")])
    calls = stub_fetch({emote_url(STATIC_ID, "png"): PNG})

    code = run_retriever(
        monkeypatch,
        ["discord-message-retriever", "100", "json", "channel", "--download-emotes"],
    )

    assert code == 0
    assert (tmp_path / "emotes" / f"flushedbread_{STATIC_ID}.png").exists()
    assert len(calls) == 1


def test_retriever_downloads_emotes_with_no_flag_at_all(retriever_api, stub_fetch, tmp_path, monkeypatch):
    """The default. A first retrieval collects emotes without being asked to.

    An archive whose messages are `<:name:id>` markup with no images is not an archive,
    and the cost of avoiding that is a few KB per distinct emote, once, ever.
    """
    monkeypatch.chdir(tmp_path)
    retriever_api([message(500, content=f"<:flushedbread:{STATIC_ID}>")])
    calls = stub_fetch({emote_url(STATIC_ID, "png"): PNG})

    code = run_retriever(monkeypatch, ["discord-message-retriever", "100", "json", "channel"])

    assert code == 0
    assert (tmp_path / "emotes" / f"flushedbread_{STATIC_ID}.png").exists()
    assert len(calls) == 1


def test_retriever_opting_out_collects_nothing(retriever_api, stub_fetch, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    retriever_api([message(500, content=f"<:flushedbread:{STATIC_ID}>")])
    calls = stub_fetch({emote_url(STATIC_ID, "png"): PNG})

    run_retriever(monkeypatch, ["discord-message-retriever", "100", "json", "channel", "--no-download-emotes"])

    assert calls == []
    assert not (tmp_path / "emotes").exists()


def test_a_run_with_no_emotes_in_it_leaves_no_directories(retriever_api, stub_fetch, tmp_path, monkeypatch):
    """What makes the default free: the pool costs nothing until it is given work.

    No emote in any message means no client, no threads and no `emotes/` sitting empty in
    the working directory of someone who never wanted it.
    """
    monkeypatch.chdir(tmp_path)
    retriever_api([message(500, content="plain text, no emotes here")])
    calls = stub_fetch({})

    code = run_retriever(monkeypatch, ["discord-message-retriever", "100", "json", "channel"])

    assert code == 0
    assert calls == []
    assert not (tmp_path / "emotes").exists()
    assert not (tmp_path / "stickers").exists()


def test_retriever_skips_an_emote_an_earlier_run_already_stored(retriever_api, stub_fetch, tmp_path, monkeypatch):
    """The second run of a growing archive is the common case, and it must cost nothing.

    Matched on the id alone, so the stored file's name being nothing like the emote's
    current one - it was renamed upstream - still counts as having it.
    """
    monkeypatch.chdir(tmp_path)
    (tmp_path / "emotes").mkdir()
    (tmp_path / "emotes" / f"someoldname_{STATIC_ID}.png").write_bytes(PNG)
    retriever_api([message(500, content=f"<:flushedbread:{STATIC_ID}>")])
    calls = stub_fetch({emote_url(STATIC_ID, "png"): PNG})

    code = run_retriever(monkeypatch, ["discord-message-retriever", "100", "json", "channel"])

    assert code == 0
    assert calls == [], "an emote already on disk was fetched again"
    assert not (tmp_path / "emotes" / f"flushedbread_{STATIC_ID}.png").exists()
