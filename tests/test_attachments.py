"""Attachment capture: classification, the download stage, the compress stage, and the CLIs.

Nothing here touches the network. Downloads are stubbed at `_download`, and the one test
that exercises ffmpeg for real hands it a locally generated clip - ffmpeg treats a path
and a URL the same way, so that covers the video path end to end.

The two stages are tested both separately (download_attachment spools, compress_spooled
encodes) and together, because the seam between them - the spool directory - is exactly
where an interrupt is allowed to land.
"""

import contextlib
import dataclasses
import io
import json
import os
import pathlib
import shutil
import signal
import subprocess
import sys
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
from PIL import Image

from discord_message_retriever import attachments, bounded, retriever

from .conftest import blob_for, digest_for, exit_code, make_image_bytes, paging_handler, read_log_text, refs_in, spool_for

needs_sigkill = pytest.mark.skipif(not hasattr(signal, "SIGKILL"), reason="needs SIGKILL (Unix only)")

# Any large photo will do. BENCHMARK_IMAGE points it somewhere else; the repo-root default
# is only a convenience, is gitignored, and the benchmark skips when it is not there.
# Made absolute here, at import: every test then runs in a directory of its own.
BENCHMARK_IMAGE = os.path.abspath(
    os.environ.get("BENCHMARK_IMAGE") or os.path.join(os.path.dirname(os.path.dirname(__file__)), "IMG_2668.jpg")
)


def make_animated_gif_bytes(frames=3, size=(32, 32)):
    """An animated GIF whose frames differ, so picking frame 0 is observable."""
    images = [Image.new("P", size, index) for index in range(frames)]
    buffer = io.BytesIO()
    images[0].save(buffer, format="GIF", save_all=True, append_images=images[1:], duration=100)
    return buffer.getvalue()


def job(kind="image", message_id="111", attachment_id="222", filename="a.png", size=100):
    return {
        "message_id": message_id,
        "attachment_id": attachment_id,
        "channel_id": "1",
        "url": f"https://cdn.discordapp.com/attachments/1/{attachment_id}/{filename}",
        "filename": filename,
        "size": size,
        "kind": kind,
    }


def fetch_and_settle(single, outdir, settings, payload=None):
    """Run one job through both stages, returning the (status, detail) that settles it.

    The seam the two-stage design introduces, folded back into the one-call shape most of
    these tests want: download (spooling if visual), then compress the spooled entry.
    The spool name is the content digest, so it is discovered rather than constructed -
    which is also the honest way to do it, since the caller of the real code never knows
    the digest either.
    """
    _, status, detail, _ = attachments.download_attachment(single, str(outdir), settings)
    if status != attachments.STATUS_DOWNLOADED:
        return status, detail
    spool = attachments.spooled_files(str(outdir))[0]
    _, status, detail = attachments.compress_spooled(spool, str(outdir), settings)
    return status, detail


class _FlakyResponse:
    """A canned httpx response: streams `body`, or raises for an error status first."""

    def __init__(self, body=b"", status_code=200, headers=None):
        self._body = body
        self.status_code = status_code
        self.headers = headers or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise httpx.HTTPStatusError(str(self.status_code), request=None, response=None)

    def iter_bytes(self, chunk_size):
        yield self._body


class _FlakyStream:
    def __init__(self, outcomes):
        self._outcomes = outcomes

    def __enter__(self):
        outcome = self._outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    def __exit__(self, *exc_info):
        return False


class _FlakyClient:
    def __init__(self, outcomes):
        self._outcomes = outcomes

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False

    def stream(self, method, url):
        return _FlakyStream(self._outcomes)


def install_flaky_transport(monkeypatch, outcomes):
    """Make `_download`'s own httpx.Client hand back canned outcomes, one per attempt.

    _download builds a fresh client per attempt (real httpx has no notion of "retry a
    stream"), so this stands in for that: one entry of `outcomes` - a _FlakyResponse or an
    exception instance to raise as the connection attempt itself - is consumed per call.
    Also stubs out the sleep between attempts so the retry tests run instantly, and
    returns the list of waits it was asked for.
    """
    sleeps = []
    monkeypatch.setattr(attachments.time, "sleep", sleeps.append)
    monkeypatch.setattr(attachments.httpx, "Client", lambda **kwargs: _FlakyClient(outcomes))
    return sleeps


@pytest.fixture
def settings():
    # speed 10 keeps the encoder honest but fast; the defaults are exercised by the
    # benchmark, not by every unit test.
    return attachments.AttachmentSettings(quality=40, speed=10, workers=2, max_threads=1)


# --- classification -------------------------------------------------------------------


@pytest.mark.parametrize(
    ("content_type", "filename", "expected"),
    [
        ("image/jpeg", "photo.jpg", "image"),
        ("image/gif", "spin.gif", "image"),
        ("video/mp4", "clip.mp4", "video"),
        ("video/quicktime", "clip.mov", "video"),
        ("audio/mpeg3", "song.mp3", "other"),
        ("application/zip", "bundle.zip", "other"),
        # Discord leaves these null on older uploads; the extension has to decide. In the
        # sample log 15 of 16 such attachments were video, so getting this wrong would
        # mean downloading them in full.
        (None, "pigeon1.mov", "video"),
        (None, "video0_14.png", "image"),
        (None, "clip.mp4", "video"),
        (None, "mystery", "other"),
        # A generic content type is no more informative than a null one.
        ("application/octet-stream", "photo.png", "image"),
        ("image/png; charset=binary", "photo.png", "image"),
        ("IMAGE/PNG", "photo.PNG", "image"),
    ],
)
def test_classify(content_type, filename, expected):
    assert attachments.classify({"content_type": content_type, "filename": filename}) == expected


# --- job collection and naming --------------------------------------------------------


def test_distinct_content_gets_distinct_blobs(tmp_path, settings, stub_download, threaded_pool):
    """The real 9-attachment case: nine different images must not collapse into one blob."""
    message = {
        "id": "555",
        "attachments": [{"id": str(900 + n), "url": f"https://cdn/{n}", "filename": f"p{n}.png", "size": 10} for n in range(9)],
    }
    jobs = attachments.collect_jobs(message)
    assert len(jobs) == 9
    # Nine distinct images, so nine distinct digests.
    stub_download({single["url"]: make_image_bytes(size=(8, 8 + n)) for n, single in enumerate(jobs)})

    outdir = str(tmp_path / "att")
    counts = attachments.run_attachment_phase(jobs, outdir, settings)

    assert counts[attachments.STATUS_OK] == 9
    stored = list((tmp_path / "att" / attachments.BLOB_DIR).rglob("*.avif"))
    assert len(stored) == 9
    # And all nine are recorded, each against its own attachment id.
    refs = refs_in(outdir)
    assert {r["attachment_id"] for r in refs} == {str(900 + n) for n in range(9)}
    assert len({r["sha256"] for r in refs}) == 9


def test_collect_jobs_skips_attachments_missing_url_or_id():
    message = {
        "id": "1",
        "attachments": [
            {"id": "2", "filename": "no-url.png"},
            {"url": "https://cdn/x", "filename": "no-id.png"},
            {"id": "3", "url": "https://cdn/y", "filename": "fine.png", "size": 5},
        ],
    }
    assert [single["attachment_id"] for single in attachments.collect_jobs(message)] == ["3"]


def test_collect_jobs_handles_message_without_attachments():
    assert attachments.collect_jobs({"id": "1"}) == []
    assert attachments.collect_jobs({"id": "1", "attachments": None}) == []


def test_collect_jobs_records_the_channel_id():
    message = {"id": "1", "channel_id": "50", "attachments": [{"id": "2", "url": "https://cdn/x", "filename": "a.png"}]}
    assert attachments.collect_jobs(message)[0]["channel_id"] == "50"


def forward(attachment):
    """A forwarded message as Discord documents it: nothing at the top level, the original in a snapshot."""
    return {
        "id": "900",
        "channel_id": "50",
        "message_reference": {"type": 1, "channel_id": "40", "message_id": "800"},
        "attachments": [],
        "message_snapshots": [{"message": {"content": "", "attachments": [attachment]}}],
    }


def test_collect_jobs_includes_forwarded_attachments():
    attachment = {"id": "2", "url": "https://cdn/x", "filename": "a.png", "content_type": "image/png", "size": 5}

    (single,) = attachments.collect_jobs(forward(attachment))

    assert (single["attachment_id"], single["url"], single["kind"]) == ("2", "https://cdn/x", "image")
    # Filed under the forwarding message, which is the one a refetch has to ask for.
    assert (single["message_id"], single["channel_id"]) == ("900", "50")


# --- refreshing a stale signed URL ------------------------------------------------------


def test_refresh_job_url_swaps_in_the_freshly_signed_url():
    single = job(attachment_id="77")
    before = dict(single)
    fresh_message = {"attachments": [{"id": "77", "url": "https://cdn.discordapp.com/attachments/1/77/a.png?ex=fresh"}]}

    def fetch_message(channel_id, message_id):
        assert channel_id == "1"
        assert message_id == single["message_id"]
        return fresh_message

    refreshed = attachments.refresh_job_url(single, fetch_message)

    assert refreshed["url"] == "https://cdn.discordapp.com/attachments/1/77/a.png?ex=fresh"
    assert refreshed["channel_id"] == "1"
    assert single == before, "the original job must be untouched"


def test_refresh_job_url_finds_a_forwarded_attachment():
    single = {**job(attachment_id="77"), "channel_id": "50"}
    fresh = forward({"id": "77", "url": "https://cdn/fresh"})

    assert attachments.refresh_job_url(single, lambda channel_id, message_id: fresh)["url"] == "https://cdn/fresh"


@pytest.mark.parametrize(
    "fetch_message",
    [
        lambda channel_id, message_id: None,  # message deleted, or channel unreadable
        lambda channel_id, message_id: {"attachments": []},  # attachment gone from the message
        lambda channel_id, message_id: {"attachments": [{"id": "77", "url": ""}]},  # no url on it
    ],
)
def test_refresh_job_url_gives_up_when_the_attachment_cannot_be_recovered(fetch_message):
    assert attachments.refresh_job_url(job(attachment_id="77"), fetch_message) is None


def test_refresh_job_url_without_a_channel_id_gives_up():
    single = {**job(), "channel_id": ""}
    assert attachments.refresh_job_url(single, lambda c, m: pytest.fail("must not be called")) is None


def test_verbatim_keeps_original_extension(tmp_path, settings, stub_download):
    """A non-image blob is named by its digest but keeps a suffix saying what it is."""
    payload = b"ID3\x04\x00not really an mp3"
    single = job(kind="other", filename="song.MP3", size=len(payload))
    stub_download({single["url"]: payload})
    outdir = tmp_path / "att"

    attachments.download_attachment(single, str(outdir), settings)

    assert blob_for(payload, outdir, ".mp3").read_bytes() == payload


@pytest.mark.parametrize("filename", ["noext", "weird.tar.gz~", "a.", "x.verylongextension"])
def test_verbatim_extension_falls_back_to_bin(filename):
    assert attachments.verbatim_extension(filename) == ".bin"


def test_the_same_image_from_two_guilds_becomes_one_blob(tmp_path, settings, stub_download, threaded_pool):
    """The headline property: identical bytes are stored once, no matter who posted them.

    This inverts what the id-keyed layout guaranteed. Two attachments from two guilds used
    to be two files by construction; now identical content is deliberately one blob with
    two references, which is the entire point of hashing them.
    """
    shared = make_image_bytes()
    guild_a = {"id": "1", "attachments": [{"id": "10", "url": "https://c/a", "filename": "x.png"}]}
    guild_b = {"id": "2", "attachments": [{"id": "20", "url": "https://c/b", "filename": "y.png"}]}
    jobs = [s for m in (guild_a, guild_b) for s in attachments.collect_jobs(m)]
    stub_download({"https://c/a": shared, "https://c/b": shared})

    outdir = str(tmp_path / "att")
    counts = attachments.run_attachment_phase(jobs, outdir, settings)

    assert len(list((tmp_path / "att" / attachments.BLOB_DIR).rglob("*.avif"))) == 1
    assert counts[attachments.STATUS_DEDUPED] == 1, "the second one costs no encode"
    # Both are still recorded: one blob, two references to it.
    refs = refs_in(outdir)
    assert {r["attachment_id"] for r in refs} == {"10", "20"}
    assert len({r["sha256"] for r in refs}) == 1


def test_different_content_under_one_filename_stays_two_blobs(tmp_path, settings, stub_download, threaded_pool):
    """The companion to the above: dedup must key on the bytes, never on the name."""
    guild_a = {"id": "1", "attachments": [{"id": "10", "url": "https://c/a", "filename": "x.png"}]}
    guild_b = {"id": "2", "attachments": [{"id": "20", "url": "https://c/b", "filename": "x.png"}]}
    jobs = [s for m in (guild_a, guild_b) for s in attachments.collect_jobs(m)]
    stub_download({"https://c/a": make_image_bytes(size=(8, 8)), "https://c/b": make_image_bytes()})

    outdir = str(tmp_path / "att")
    attachments.run_attachment_phase(jobs, outdir, settings)

    assert len(list((tmp_path / "att" / attachments.BLOB_DIR).rglob("*.avif"))) == 2


def test_the_same_bytes_under_different_extensions_dedup(tmp_path, settings, stub_download):
    """Dedup must survive `a.jpg` vs `a.jpeg`, which a filename-derived key would not.

    Both spool entries have to land on one name, or the duplicate is encoded and stored
    twice - a silent failure, since nothing looks wrong afterwards.
    """
    payload = make_image_bytes(fmt="JPEG")
    first = job(attachment_id="1", filename="a.jpg", size=len(payload))
    second = job(attachment_id="2", filename="a.jpeg", size=len(payload))
    stub_download({first["url"]: payload, second["url"]: payload})
    outdir = str(tmp_path / "att")

    _, first_status, _, _ = attachments.download_attachment(first, outdir, settings)
    _, second_status, _, _ = attachments.download_attachment(second, outdir, settings)

    assert first_status == attachments.STATUS_DOWNLOADED
    assert second_status == attachments.STATUS_DEDUPED
    assert len(attachments.spooled_files(outdir)) == 1


def test_spooled_files_skips_staging_and_dotfiles(tmp_path):
    outdir = tmp_path / "att"
    spool = tmp_path / "att_to_be_compressed"
    spool.mkdir()
    (spool / ("a" * 64)).write_bytes(b"real work")
    (spool / f"{'b' * 64}.12345.7.abc.part").write_bytes(b"a torso")
    (spool / ".DS_Store").write_bytes(b"macOS litter")

    files = attachments.spooled_files(str(outdir))
    assert [os.path.basename(path) for path in files] == ["a" * 64]


# --- the download stage ---------------------------------------------------------------


def test_image_download_spools_the_original_bytes(tmp_path, settings, stub_download):
    """Stage one only moves bytes; not a single pixel is decoded while URLs are live."""
    payload = make_image_bytes()
    single = job(filename="pic.png")
    stub_download({single["url"]: payload})
    outdir = tmp_path / "att"

    _, status, detail, record = attachments.download_attachment(single, str(outdir), settings)

    assert (status, detail) == (attachments.STATUS_DOWNLOADED, "")
    assert spool_for(payload, outdir).read_bytes() == payload
    assert not outdir.exists(), "nothing lands in the store yet"
    # The record is what makes the bytes findable again; the digest is of the SOURCE.
    assert record["sha256"] == digest_for(payload)
    assert record["source_ext"] == ".png"
    assert record["bytes"] == len(payload)


def test_the_record_is_not_the_job_dict(tmp_path, settings, stub_download):
    """The job must come back unmutated, or abandon() can lose the rescue file.

    write_rescue_file serialises the very dict the pool still holds, on another thread; a
    dict that gains a key mid-serialisation raises, and the escape would cost us the URLs
    the rescue file exists to save.
    """
    payload = make_image_bytes()
    single = job(filename="pic.png")
    before = dict(single)
    stub_download({single["url"]: payload})

    returned, _, _, record = attachments.download_attachment(single, str(tmp_path / "att"), settings)

    assert returned == before, "the job dict must be untouched"
    assert "sha256" not in returned
    assert record is not single


def test_verbatim_file_is_saved_byte_identical(tmp_path, settings, stub_download):
    """Non-visual files skip the spool entirely: there is nothing to compress."""
    payload = b"ID3\x04\x00not really an mp3"
    single = job(kind="other", filename="song.mp3", size=len(payload))
    stub_download({single["url"]: payload})
    outdir = tmp_path / "att"

    _, status, _, _ = attachments.download_attachment(single, str(outdir), settings)
    assert status == attachments.STATUS_OK
    assert blob_for(payload, outdir, ".mp3").read_bytes() == payload
    assert not (tmp_path / "att_to_be_compressed").exists()


def test_oversized_attachment_is_skipped_before_any_transfer(tmp_path, stub_download):
    """Discord reports size up front, so nothing should move over the wire."""
    calls = stub_download({})
    single = job(kind="other", filename="huge.zip", size=99_000_000)
    tight = attachments.AttachmentSettings(max_bytes=1_000_000)

    _, status, detail, record = attachments.download_attachment(single, str(tmp_path), tight)
    assert status == attachments.STATUS_TOO_LARGE
    assert "99000000" in detail
    assert calls == []
    # No record: raising --attachment-max-bytes and re-running must still fetch this.
    assert record is None


def test_attachment_that_lies_about_its_size_is_caught_while_streaming(tmp_path, stub_download):
    single = job(kind="other", filename="liar.zip", size=10)
    stub_download({single["url"]: b"x" * 5000})
    tight = attachments.AttachmentSettings(max_bytes=1000)

    _, status, detail, _ = attachments.download_attachment(single, str(tmp_path), tight)
    assert status == attachments.STATUS_TOO_LARGE
    assert "streaming" in detail


def test_an_already_stored_blob_is_not_re_encoded(tmp_path, settings, stub_download):
    """The worker cannot know a duplicate without fetching it, but stops right after.

    No pre-download key exists - Discord's CDN offers no validator - so the URL is spent
    a second time. What is saved is the encode and the write, which is where the cost is.
    """
    payload = make_image_bytes()
    outdir = tmp_path / "att"
    first = job(attachment_id="1")
    second = job(attachment_id="2")
    calls = stub_download({first["url"]: payload, second["url"]: payload})

    fetch_and_settle(first, outdir, settings)
    _, status, _, record = attachments.download_attachment(second, str(outdir), settings)

    assert status == attachments.STATUS_DEDUPED
    assert len(calls) == 2, "the duplicate is still transferred; there is no way to know first"
    assert len(list((outdir / attachments.BLOB_DIR).rglob("*.avif"))) == 1
    # It must still be recorded, or a crash that lost the first record orphans the blob.
    assert record["sha256"] == digest_for(payload)


def test_a_spooled_duplicate_is_not_spooled_twice(tmp_path, settings, stub_download):
    """Bytes already awaiting compression are not written or queued again."""
    payload = make_image_bytes()
    single = job(filename="pic.png")
    stub_download({single["url"]: payload})
    outdir = tmp_path / "att"
    spool = tmp_path / "att_to_be_compressed"
    spool.mkdir()
    (spool / digest_for(payload)).write_bytes(payload)

    _, status, _, record = attachments.download_attachment(single, str(outdir), settings)

    assert status == attachments.STATUS_DEDUPED
    assert len(attachments.spooled_files(str(outdir))) == 1
    assert record is not None


def test_download_failure_is_reported_not_raised(tmp_path, settings, stub_download):
    single = job()
    stub_download({single["url"]: RuntimeError("HTTP 403")})

    _, status, detail, record = attachments.download_attachment(single, str(tmp_path), settings)
    assert status == attachments.STATUS_FAILED
    assert "403" in detail
    assert record is None


# --- _download's own retry, below the job level -----------------------------------------


def test_download_retries_a_transport_error_then_succeeds(monkeypatch):
    """A DNS hiccup or a reset connection - attachments.failed.jsonl's actual contents -
    should cost a moment's wait, not the attachment."""
    install_flaky_transport(
        monkeypatch,
        [httpx.ConnectError("Connection reset by peer"), httpx.ConnectError("nodename nor servname"), _FlakyResponse(b"the bytes")],
    )
    assert attachments._download("https://cdn.discordapp.com/x", max_bytes=1000) == b"the bytes"


def test_download_gives_up_after_max_attempts(monkeypatch):
    install_flaky_transport(monkeypatch, [httpx.ConnectError("1"), httpx.ConnectError("2"), httpx.ConnectError("3")])
    with pytest.raises(httpx.ConnectError):
        attachments._download("https://cdn.discordapp.com/x", max_bytes=1000)


def test_download_does_not_retry_an_http_error_status(monkeypatch):
    """A dead or invalid signed URL needs a fresh URL, not another attempt at the same one.

    Only one outcome is supplied; if _download retried anyway, the second attempt would
    raise IndexError from the exhausted list rather than the expected HTTPStatusError.
    """
    install_flaky_transport(monkeypatch, [_FlakyResponse(status_code=403)])
    with pytest.raises(httpx.HTTPStatusError):
        attachments._download("https://cdn.discordapp.com/x", max_bytes=1000)


def test_download_retries_a_cdn_429_or_5xx_then_succeeds(monkeypatch):
    """A Cloudflare 502 or a rate limit says nothing against the URL, which is still good."""
    sleeps = install_flaky_transport(
        monkeypatch,
        [_FlakyResponse(status_code=502), _FlakyResponse(status_code=429, headers={"retry-after": "7"}), _FlakyResponse(b"the bytes")],
    )
    assert attachments._download("https://cdn.discordapp.com/x", max_bytes=1000) == b"the bytes"
    # Backoff when the CDN names no wait, its own number when it does.
    assert sleeps == [attachments.DOWNLOAD_RETRY_BASE, 7.0]


def test_download_gives_up_on_a_5xx_after_its_retries(monkeypatch):
    outcomes = [_FlakyResponse(status_code=503) for _ in range(attachments.DOWNLOAD_STATUS_RETRIES + 1)]
    sleeps = install_flaky_transport(monkeypatch, outcomes)
    with pytest.raises(httpx.HTTPStatusError):
        attachments._download("https://cdn.discordapp.com/x", max_bytes=1000)
    assert outcomes == [], "every retry was spent"
    assert len(sleeps) == attachments.DOWNLOAD_STATUS_RETRIES
    assert sum(sleeps) < bounded.BASE_SECONDS, "or the deadline would cut the last retries off"


def test_download_does_not_wait_out_a_retry_after_past_its_deadline(monkeypatch):
    sleeps = install_flaky_transport(monkeypatch, [_FlakyResponse(status_code=429, headers={"retry-after": "3600"})])
    with pytest.raises(httpx.HTTPStatusError):
        attachments._download("https://cdn.discordapp.com/x", max_bytes=1000)
    assert sleeps == []


def test_video_is_skipped_without_ffmpeg(tmp_path, stub_download):
    calls = stub_download({})
    single = job(kind="video", filename="clip.mp4", size=300_000_000)
    no_ffmpeg = attachments.AttachmentSettings(have_ffmpeg=False)

    _, status, detail, record = attachments.download_attachment(single, str(tmp_path), no_ffmpeg)
    assert status == attachments.STATUS_NO_FFMPEG
    assert "ffmpeg" in detail
    # The size cap must not apply to video: it is never downloaded in the first place.
    assert calls == []
    # No record: installing ffmpeg and re-running must still fetch this.
    assert record is None


def test_ffmpeg_available_reflects_path(monkeypatch):
    monkeypatch.setattr(shutil, "which", lambda name: None)
    assert attachments.ffmpeg_available() is False
    monkeypatch.setattr(shutil, "which", lambda name: "/usr/bin/ffmpeg")
    assert attachments.ffmpeg_available() is True


# --- the compress stage ---------------------------------------------------------------


@pytest.mark.parametrize("mode", ["RGB", "RGBA", "L"])
def test_image_round_trips_to_avif(mode, tmp_path, settings, stub_download):
    payload = make_image_bytes(mode)
    single = job(filename=f"{mode}.png")
    stub_download({single["url"]: payload})
    outdir = tmp_path / "att"

    status, detail = fetch_and_settle(single, outdir, settings)
    assert (status, detail) == (attachments.STATUS_OK, "")

    with Image.open(blob_for(payload, outdir)) as out:
        assert out.size == (64, 48)
        # Alpha has to survive the trip: 262 of the 419 MB of PNGs in the sample log.
        assert ("A" in out.mode) == (mode == "RGBA")
    # The spool entry is spent the moment its bytes exist under a final name.
    assert not spool_for(payload, outdir).exists()


def test_palette_image_with_transparency_keeps_alpha(tmp_path, settings, stub_download):
    buffer = io.BytesIO()
    palette = Image.new("P", (16, 16), 1)
    # Some pixels must actually use the transparent index - an alpha channel that is
    # opaque everywhere is legitimately dropped by the encoder.
    for x in range(8):
        for y in range(8):
            palette.putpixel((x, y), 0)
    palette.save(buffer, format="PNG", transparency=0)

    single = job(filename="p.png")
    stub_download({single["url"]: buffer.getvalue()})
    fetch_and_settle(single, tmp_path / "att", settings)

    with Image.open(blob_for(buffer.getvalue(), tmp_path / "att")) as out:
        assert "A" in out.mode


@pytest.mark.parametrize(("mode", "key"), [("RGB", (255, 0, 255)), ("L", 255)])
def test_colour_key_transparency_becomes_alpha(mode, key, tmp_path, settings, stub_download):
    """A tRNS chunk on an RGB or grey PNG names one colour as transparent, with no alpha channel."""
    buffer = io.BytesIO()
    image = Image.new(mode, (16, 16), key)
    image.paste(0, (8, 0, 16, 16))
    image.save(buffer, format="PNG", transparency=key)

    single = job(filename="keyed.png")
    stub_download({single["url"]: buffer.getvalue()})
    fetch_and_settle(single, tmp_path / "att", settings)

    with Image.open(blob_for(buffer.getvalue(), tmp_path / "att")) as out:
        alpha = out.convert("RGBA").getchannel("A")
        assert (alpha.getpixel((2, 8)), alpha.getpixel((13, 8))) == (0, 255)


def test_sixteen_bit_grey_is_scaled_not_clipped(tmp_path, settings, stub_download):
    buffer = io.BytesIO()
    # Dark in 16 bits, but far above 255: clipping instead of scaling turns it white.
    Image.new("I;16", (16, 16), 0x2020).save(buffer, format="PNG")

    single = job(filename="depth.png")
    stub_download({single["url"]: buffer.getvalue()})
    status, _ = fetch_and_settle(single, tmp_path / "att", settings)
    assert status == attachments.STATUS_OK

    with Image.open(blob_for(buffer.getvalue(), tmp_path / "att")) as out:
        assert out.convert("L").getpixel((8, 8)) == pytest.approx(0x20, abs=4)


@pytest.mark.parametrize("mode", ["I", "F"])
def test_a_32_bit_image_is_kept_rather_than_clipped(mode, tmp_path, stub_download):
    """Its values have no fixed range to scale from, so the only safe output is the input."""
    buffer = io.BytesIO()
    Image.new(mode, (16, 16), 1000).save(buffer, format="TIFF")
    payload = buffer.getvalue()

    single = job(filename="scan.tiff")
    stub_download({single["url"]: payload})
    no_ffmpeg = attachments.AttachmentSettings(speed=10, have_ffmpeg=False)
    status, _ = fetch_and_settle(single, tmp_path / "att", no_ffmpeg)

    assert status == attachments.STATUS_ORIGINAL
    assert blob_for(payload, tmp_path / "att", attachments.sniff_extension(payload)).read_bytes() == payload


def test_exif_orientation_is_applied_to_the_pixels(tmp_path, settings, stub_download):
    """The tag is dropped with the rest of the EXIF, so the rotation it asks for must be done."""
    buffer = io.BytesIO()
    image = Image.new("RGB", (64, 32), "black")
    image.paste("white", (0, 0, 32, 32))
    exif = image.getexif()
    exif[0x0112] = 6  # Orientation: rotate 90 degrees clockwise to display
    image.save(buffer, format="JPEG", exif=exif)

    single = job(filename="portrait.jpg")
    stub_download({single["url"]: buffer.getvalue()})
    fetch_and_settle(single, tmp_path / "att", settings)

    with Image.open(blob_for(buffer.getvalue(), tmp_path / "att")) as out:
        assert out.size == (32, 64)
        # Clockwise, not merely turned: the stored left half ends up on top.
        grey = out.convert("L")
        assert grey.getpixel((16, 8)) > 200 > 50 > grey.getpixel((16, 56))
        assert not dict(out.getexif())


def test_animated_gif_becomes_a_single_frame(tmp_path, settings, stub_download):
    payload = make_animated_gif_bytes()
    single = job(filename="spin.gif")
    stub_download({single["url"]: payload})

    status, _ = fetch_and_settle(single, tmp_path / "att", settings)
    assert status == attachments.STATUS_OK

    with Image.open(blob_for(payload, tmp_path / "att")) as out:
        assert getattr(out, "n_frames", 1) == 1


def test_exif_is_not_carried_into_the_output(tmp_path, settings, stub_download):
    """Phone uploads carry GPS; an archive of a chat log should not."""
    buffer = io.BytesIO()
    image = Image.new("RGB", (32, 32), (10, 20, 30))
    exif = image.getexif()
    exif[0x9003] = "2024:01:01 00:00:00"
    image.save(buffer, format="JPEG", exif=exif)

    single = job(filename="photo.jpg")
    stub_download({single["url"]: buffer.getvalue()})
    fetch_and_settle(single, tmp_path / "att", settings)

    with Image.open(blob_for(buffer.getvalue(), tmp_path / "att")) as out:
        assert not dict(out.getexif())


def test_unconvertible_image_is_kept_as_its_original(tmp_path, stub_download):
    """Fail safe: a conversion we cannot do must never cost us the attachment.

    The bytes are already downloaded and the CDN link dies within a day, so throwing them
    away because the encoder disliked them would lose the file permanently.
    """
    payload = b"this is not an image"
    single = job(filename="broken.png")
    stub_download({single["url"]: payload})
    no_ffmpeg = attachments.AttachmentSettings(speed=10, have_ffmpeg=False)
    outdir = tmp_path / "att"

    status, detail = fetch_and_settle(single, outdir, no_ffmpeg)

    assert status == attachments.STATUS_ORIGINAL
    assert detail, "the reason it would not convert must be reported"
    # No half-written AVIF, the original preserved byte for byte, the spool entry spent.
    assert not blob_for(payload, outdir).exists()
    # .bin, not .png: bytes neither Pillow nor ffmpeg can identify are exactly that.
    assert blob_for(payload, outdir, ".bin").read_bytes() == payload
    assert not spool_for(payload, outdir).exists()


def test_a_kept_original_is_not_re_encoded_on_the_next_run(tmp_path, stub_download):
    """Otherwise every re-run would redo a conversion that is never going to work.

    The check has to consider both candidate blob names: only the kept-original exists, so
    looking for the AVIF alone would re-encode - and fail - forever.
    """
    payload = b"this is not an image"
    single = job(filename="broken.png")
    stub_download({single["url"]: payload})
    no_ffmpeg = attachments.AttachmentSettings(speed=10, have_ffmpeg=False)
    outdir = tmp_path / "att"

    fetch_and_settle(single, outdir, no_ffmpeg)
    _, status, _, _ = attachments.download_attachment(single, str(outdir), no_ffmpeg)

    assert status == attachments.STATUS_DEDUPED, "recognised without a second encode"


def test_compress_cleans_a_spool_entry_whose_blob_already_exists(tmp_path, settings):
    """An interrupt between storing and deleting must cost a re-check, not a re-encode."""
    payload = make_image_bytes()
    outdir = tmp_path / "att"
    finished = blob_for(payload, outdir)
    finished.parent.mkdir(parents=True)
    finished.write_bytes(b"finished earlier")
    spool = spool_for(payload, outdir)
    spool.parent.mkdir(parents=True)
    spool.write_bytes(payload)

    _, status, _ = attachments.compress_spooled(str(spool), str(outdir), settings)

    assert status == attachments.STATUS_EXISTS
    assert finished.read_bytes() == b"finished earlier"
    assert not spool.exists()


def test_a_compression_failure_leaves_the_spool_entry_for_retry(tmp_path, settings, threaded_pool):
    """The compress stage is resumable because failure never consumes the input."""
    payload = make_image_bytes()
    outdir = tmp_path / "att"
    spool = spool_for(payload, outdir)
    spool.parent.mkdir(parents=True)
    spool.write_bytes(payload)

    with pytest.MonkeyPatch.context() as broken:

        def blow_up(raw, destination, settings_, staging=None):
            raise OSError("disk on fire")

        broken.setattr(attachments, "_encode_or_reason", blow_up)
        counts = attachments.run_compress_phase(str(outdir), settings)

    assert counts[attachments.STATUS_FAILED] == 1
    assert spool.exists(), "a failed encode must not consume its input"

    # With the failure gone, a plain re-run converges: encoded, spool emptied and removed.
    counts = attachments.run_compress_phase(str(outdir), settings)
    assert counts[attachments.STATUS_OK] == 1
    assert blob_for(payload, outdir).exists()
    assert not spool.parent.exists()


def test_failed_encode_leaves_no_partial_files(tmp_path):
    """Resume is "does the file exist", so a failure must leave nothing at any name."""
    no_ffmpeg = attachments.AttachmentSettings(have_ffmpeg=False)
    reason = attachments._encode_or_reason(b"not an image", str(tmp_path / "out.avif"), no_ffmpeg)
    assert reason
    assert list(tmp_path.iterdir()) == []


def test_successful_writes_leave_no_part_files(tmp_path, settings, stub_download):
    """The staging file must be gone once the real name exists, in both directories."""
    payload = make_image_bytes()
    single = job()
    stub_download({single["url"]: payload})
    outdir = tmp_path / "att"

    status, _ = fetch_and_settle(single, outdir, settings)

    assert status == attachments.STATUS_OK
    assert [p.name for p in (outdir / attachments.BLOB_DIR).rglob("*") if p.is_file()] == [blob_for(payload, outdir).name]
    assert list((tmp_path / "att_to_be_compressed").iterdir()) == []


# --- staging files: where they live and what clears them ------------------------------


def _stage_and_hang(staging):
    """A compress worker caught mid-encode: its staging file is open and never finishes."""
    partial = attachments._unique_partial(os.path.join(staging, "blob.avif"), staging)
    with open(partial, "wb") as handle:
        handle.write(b"half an encode")
        handle.flush()
        time.sleep(120)


def _distinct_images(count):
    """`count` small PNGs with different bytes, so each gets its own spool entry."""
    return [make_image_bytes(size=(32 + i, 32)) for i in range(count)]


def _spool(payloads, outdir):
    spool = pathlib.Path(attachments.spool_dir(str(outdir)))
    spool.mkdir(parents=True)
    for payload in payloads:
        spool_for(payload, outdir).write_bytes(payload)


def _compressed(counts):
    """How many spool entries ended up encoded.

    Either status means the AVIF is in the store. A worker that outlives its pool by a
    moment can finish an encode whose result never gets back, so the retry finds the job
    already done and reports it as existing rather than as its own work.
    """
    return counts[attachments.STATUS_OK] + counts[attachments.STATUS_EXISTS]


def _killed_on_the_marked_image(args):
    """A compress worker the OOM killer takes, every time it tries to encode one image."""
    spool_file, outdir, _settings, crashed = (*args, None)[:4]
    if crashed is None and os.path.basename(spool_file) == pathlib.Path(f"{outdir}.poison").read_text():
        os.kill(os.getpid(), signal.SIGKILL)
    return attachments.compress_spooled(*args)


def _killed_once(args):
    """A compress worker killed the first time it meets one image, and fine after that."""
    spool_file, outdir = args[:2]
    marker = pathlib.Path(f"{outdir}.died")
    if os.path.basename(spool_file) == pathlib.Path(f"{outdir}.poison").read_text() and not marker.exists():
        marker.write_text("once")
        os.kill(os.getpid(), signal.SIGKILL)
    return attachments.compress_spooled(*args)


@needs_sigkill
def test_an_image_that_kills_its_worker_is_kept_and_the_rest_are_compressed(tmp_path, settings, monkeypatch):
    """A killed worker breaks the whole pool, and every job in flight fails with it.

    That used to end the compress phase with a traceback, and an image that did it every
    time meant the spool could never be emptied. Real processes, because the failure is
    one: nothing short of a dead worker raises BrokenProcessPool.
    """
    payloads = _distinct_images(7)
    poison = payloads[3]
    outdir = tmp_path / "att"
    _spool(payloads, outdir)
    pathlib.Path(f"{outdir}.poison").write_text(digest_for(poison))
    monkeypatch.setattr(attachments, "_compress_worker", _killed_on_the_marked_image)

    counts = attachments.run_compress_phase(str(outdir), settings)

    assert (_compressed(counts), counts[attachments.STATUS_ORIGINAL], sum(counts.values())) == (6, 1, 7)
    assert blob_for(poison, outdir, ".png").read_bytes() == poison, "the culprit is kept exactly as it arrived"
    assert all(blob_for(payload, outdir).exists() for payload in payloads if payload is not poison)
    assert attachments.spooled_files(str(outdir)) == [], "and the spool still empties"


@needs_sigkill
def test_an_image_whose_worker_died_only_once_is_compressed_on_the_retry(tmp_path, settings, monkeypatch):
    """A worker killed for being crowded out of memory says nothing against its image:
    run alone, with the machine to itself, the same image goes through."""
    payloads = _distinct_images(5)
    outdir = tmp_path / "att"
    _spool(payloads, outdir)
    pathlib.Path(f"{outdir}.poison").write_text(digest_for(payloads[2]))
    monkeypatch.setattr(attachments, "_compress_worker", _killed_once)

    counts = attachments.run_compress_phase(str(outdir), settings)

    assert (_compressed(counts), sum(counts.values())) == (5, 5)
    assert all(blob_for(payload, outdir).exists() for payload in payloads)
    assert attachments.spooled_files(str(outdir)) == []


def test_blobs_are_staged_in_one_directory_not_beside_their_shard(tmp_path, settings, monkeypatch):
    """An abandoned staging file must be findable without walking all 256 shards."""
    payload = make_image_bytes()
    outdir = tmp_path / "att"
    spool = spool_for(payload, outdir)
    spool.parent.mkdir(parents=True)
    spool.write_bytes(payload)
    staged = []
    real_commit = attachments._commit
    monkeypatch.setattr(attachments, "_commit", lambda partial, dest: (staged.append(partial), real_commit(partial, dest))[1])

    _, status, _ = attachments.compress_spooled(str(spool), str(outdir), settings)

    assert status == attachments.STATUS_OK
    assert [pathlib.Path(partial).parent for partial in staged] == [outdir / attachments.STAGING_DIR]
    assert blob_for(payload, outdir).exists()
    assert list((outdir / attachments.STAGING_DIR).iterdir()) == []


def test_a_staging_name_records_the_pid_that_wrote_it(tmp_path):
    """The contract _discard_partials_of relies on, for blob and spool names alike."""
    for destination in (tmp_path / f"{'a' * 64}.avif", tmp_path / ("b" * 64)):
        partial = attachments._unique_partial(str(destination), str(tmp_path / "staging"))
        assert attachments._partial_owner(os.path.basename(partial)) == os.getpid()
    assert attachments._partial_owner(f"{'a' * 64}.avif") is None
    assert attachments._partial_owner("notes.txt") is None


def _abandon(path):
    """Write a staging file old enough that no live writer could still own it."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"a torso")
    over_an_hour_ago = time.time() - attachments.STALE_PARTIAL_AGE - 60
    os.utime(path, (over_an_hour_ago, over_an_hour_ago))


def test_the_compress_stage_sweeps_what_a_killed_run_left(tmp_path, settings):
    outdir = tmp_path / "att"
    abandoned = [
        outdir / attachments.STAGING_DIR / f"{'a' * 64}.avif.1.2.abcd1234.part",
        pathlib.Path(attachments.spool_dir(str(outdir))) / f"{'b' * 64}.1.2.abcd1234.part",
    ]
    for path in abandoned:
        _abandon(path)
    live = outdir / attachments.STAGING_DIR / f"{'c' * 64}.avif.3.4.abcd1234.part"
    live.write_bytes(b"a concurrent run, mid-encode")

    attachments.run_compress_phase(str(outdir), settings)

    assert not any(path.exists() for path in abandoned)
    assert live.exists(), "a staging file young enough to be live is not ours to remove"


def test_the_download_stage_sweeps_what_a_killed_run_left(tmp_path, settings, stub_download):
    """Downloads stage too, and a run that only ever defers compression must still clean up."""
    outdir = tmp_path / "att"
    abandoned = outdir / attachments.STAGING_DIR / f"{'a' * 64}.mp3.1.2.abcd1234.part"
    _abandon(abandoned)
    stub_download({job()["url"]: make_image_bytes()})

    pool = attachments.DownloadPool(str(outdir), settings)
    try:
        pool.submit([job()])
        pool.finish()
    finally:
        pool.close()

    assert not abandoned.exists()


def test_an_interrupt_removes_what_its_killed_workers_were_writing(tmp_path):
    """Ctrl-C mid-encode must leave nothing behind, not even for the hour the sweep waits.

    Real processes, because this is about real ones: the workers are killed, and on Windows
    a file a dying process still holds open cannot be deleted until it has been reaped.
    """
    from concurrent.futures import ProcessPoolExecutor

    staging = tmp_path / attachments.STAGING_DIR
    staging.mkdir()
    # A concurrent run's: young, alive, and written by a process this one did not kill.
    theirs = staging / f"{'c' * 64}.avif.{os.getpid()}.1.abcd1234.part"
    theirs.write_bytes(b"someone else's encode")

    pool = ProcessPoolExecutor(max_workers=1, initializer=attachments._init_worker)
    pool.submit(_stage_and_hang, str(staging))
    deadline = time.monotonic() + 60
    while len(list(staging.iterdir())) < 2:
        assert time.monotonic() < deadline, "the worker never started writing"
        time.sleep(0.05)

    attachments._discard_partials_of(attachments._stop_pool_now(pool), str(staging))

    assert [path.name for path in staging.iterdir()] == [theirs.name]


def test_compress_progress_counts_each_file_as_it_finishes(tmp_path, settings, threaded_pool, monkeypatch):
    """A slow encode must not hold back the results of the quick ones behind it.

    The slow one is handed out first and refuses to finish until every other result has
    reached the bar. Reported in submission order, that can never happen.
    """
    outdir = tmp_path / "att"
    for n in range(4):
        payload = make_image_bytes(size=(8 + n, 8))
        spool = spool_for(payload, outdir)
        spool.parent.mkdir(parents=True, exist_ok=True)
        spool.write_bytes(payload)
    slow = os.path.basename(attachments.spooled_files(str(outdir))[0])
    ticks = []
    rest_reported = threading.Event()

    @contextlib.contextmanager
    def watching_bar(total, title):
        def tick():
            ticks.append(title)
            if len(ticks) == total - 1:
                rest_reported.set()

        yield tick

    real_encode = attachments._encode_or_reason
    held = {}

    def slow_first(raw, destination, settings_, staging=None):
        if digest_for(raw) == slow:
            held["until_the_rest_were_reported"] = rest_reported.wait(timeout=5)
        return real_encode(raw, destination, settings_, staging)

    monkeypatch.setattr(attachments, "alive_bar", watching_bar)
    monkeypatch.setattr(attachments, "_encode_or_reason", slow_first)

    counts = attachments.run_compress_phase(str(outdir), dataclasses.replace(settings, workers=4))

    assert counts[attachments.STATUS_OK] == 4
    assert held["until_the_rest_were_reported"], "finished results waited behind a slower one"


def test_a_spool_entry_another_run_settled_is_not_a_failure(tmp_path, settings):
    """Two runs sharing a spool can both list an entry, and only one can settle it."""
    outdir = tmp_path / "att"
    settled_elsewhere = pathlib.Path(attachments.spool_dir(str(outdir))) / ("d" * 64)

    _, status, _ = attachments.compress_spooled(str(settled_elsewhere), str(outdir), settings)

    assert status == attachments.STATUS_EXISTS


# --- video, for real ------------------------------------------------------------------


@pytest.fixture
def sample_video(tmp_path):
    """A two-second clip. ffmpeg reads a path exactly as it reads a URL."""
    if not attachments.ffmpeg_available():
        pytest.skip("ffmpeg not installed")
    path = tmp_path / "clip.mp4"
    subprocess.run(
        ["ffmpeg", "-loglevel", "error", "-f", "lavfi", "-i",
         "testsrc=size=320x240:rate=10:duration=2", "-pix_fmt", "yuv420p", str(path)],
        check=True, capture_output=True,
    )  # fmt: skip
    return path


def test_video_yields_a_single_avif_frame(tmp_path, settings, sample_video):
    outdir = tmp_path / "out"
    outdir.mkdir()
    single = job(kind="video", filename="clip.mp4", size=300_000_000)
    single["url"] = str(sample_video)

    status, detail = fetch_and_settle(single, outdir, settings)
    assert (status, detail) == (attachments.STATUS_OK, "")

    # The digest is of ffmpeg's extracted frame, which we cannot predict, so the blob is
    # discovered rather than named. (That also makes video keys ffmpeg-version-dependent.)
    stored = list((outdir / attachments.BLOB_DIR).rglob("*.avif"))
    assert len(stored) == 1
    with Image.open(stored[0]) as out:
        assert out.size == (320, 240)
    # The point of the exercise: the thumbnail is a fraction of the source.
    assert stored[0].stat().st_size < sample_video.stat().st_size


def test_broken_video_fails_without_killing_the_run(tmp_path, settings):
    if not attachments.ffmpeg_available():
        pytest.skip("ffmpeg not installed")
    broken = tmp_path / "broken.mp4"
    broken.write_bytes(b"not a video")
    single = job(kind="video", filename="broken.mp4")
    single["url"] = str(broken)

    _, status, detail, _ = attachments.download_attachment(single, str(tmp_path), settings)
    assert status == attachments.STATUS_FAILED
    assert detail


# --- the download pool ----------------------------------------------------------------


def test_concurrent_downloads_never_exceed_the_worker_count(tmp_path, monkeypatch, settings):
    """However many are queued, only `workers` sockets are ever open at once."""
    lock = threading.Lock()
    state = {"active": 0, "high": 0}

    def tracking_download(job_, outdir, settings_):
        with lock:
            state["active"] += 1
            state["high"] = max(state["high"], state["active"])
        time.sleep(0.01)
        with lock:
            state["active"] -= 1
        return job_, attachments.STATUS_OK, "", None

    monkeypatch.setattr(attachments, "download_attachment", tracking_download)
    pool = attachments.DownloadPool(str(tmp_path / "att"), settings, workers=2)
    try:
        pool.submit([job(attachment_id=str(n)) for n in range(12)])
        pool.finish()
    finally:
        pool.close()

    assert state["high"] <= 2
    assert pool.counts[attachments.STATUS_OK] == 12


def test_abandon_rescues_pending_downloads_without_failing_them(tmp_path, monkeypatch, settings):
    """Cancelled and in-flight jobs go to the rescue file; none of them count as failed.

    The distinction drives the exit code: "tried and failed" is a retry-soon error,
    "never ran" is a rescue - their URLs were never spent.
    """
    release = threading.Event()
    started = threading.Event()

    def blocked_download(job_, outdir, settings_):
        started.set()
        release.wait(timeout=10)
        return job_, attachments.STATUS_OK, "", None

    monkeypatch.setattr(attachments, "download_attachment", blocked_download)
    monkeypatch.setattr(attachments, "DOWNLOAD_ABANDON_GRACE", 0.05)
    outdir = str(tmp_path / "att")
    # One worker: the first job runs and blocks, the rest queue behind it.
    pool = attachments.DownloadPool(outdir, settings, workers=1)
    try:
        pool.submit([job(attachment_id=str(n)) for n in range(3)])
        assert started.wait(timeout=5)
        rescue = pool.abandon()
    finally:
        release.set()
        pool.close()

    assert rescue == f"{outdir}.rescue.jsonl"
    saved = attachments.load_jobs(rescue)
    assert {j["attachment_id"] for j in saved} == {"0", "1", "2"}
    assert pool.counts[attachments.STATUS_FAILED] == 0


def test_interrupt_mid_submit_saves_the_jobs_never_handed_over(tmp_path, monkeypatch, settings):
    """A Ctrl-C partway through handing a message's jobs over must not drop the rest."""
    monkeypatch.setattr(
        attachments,
        "download_attachment",
        lambda job_, outdir, settings_: (job_, attachments.STATUS_OK, "", None),
    )
    pool = attachments.DownloadPool(str(tmp_path / "att"), settings)
    pool._ensure_pool()
    real_submit, calls = pool._pool.submit, []

    def interrupted_submit(*args):
        calls.append(args)
        if len(calls) >= 2:
            raise KeyboardInterrupt
        return real_submit(*args)

    pool._pool.submit = interrupted_submit
    jobs = [job(attachment_id=str(n)) for n in range(3)]
    try:
        with pytest.raises(KeyboardInterrupt):
            pool.submit(jobs)
        unresolved = pool.unresolved_jobs()
        assert jobs[1] in unresolved
        assert jobs[2] in unresolved
    finally:
        pool.close()


# --- refreshing a failed job's URL, from inside the pool -------------------------------


def test_pool_refreshes_a_failed_job_and_retries_it(tmp_path, monkeypatch, settings):
    """A dead signed URL: the pool asks Discord for a fresh one and tries again with it."""
    calls = []

    def fake_download(job_, outdir, settings_):
        calls.append(job_["url"])
        if job_["url"].endswith("/stale"):
            return job_, attachments.STATUS_FAILED, "expired signature", None
        return job_, attachments.STATUS_OK, "", None

    def fetch_message(channel_id, message_id):
        assert channel_id == "1"
        return {"attachments": [{"id": "77", "url": "https://cdn.discordapp.com/attachments/1/77/fresh"}]}

    monkeypatch.setattr(attachments, "download_attachment", fake_download)
    pool = attachments.DownloadPool(str(tmp_path / "att"), settings, fetch_message=fetch_message)
    try:
        pool.submit([job(attachment_id="77", filename="stale")])
        pool.finish()
    finally:
        pool.close()

    assert calls == [
        "https://cdn.discordapp.com/attachments/1/77/stale",
        "https://cdn.discordapp.com/attachments/1/77/fresh",
    ]
    # Settled as one ok attachment, not as a failure followed by a separate success.
    assert pool.counts == {attachments.STATUS_OK: 1}
    assert pool.submitted == 2, "the retry is a real second submission, for slot accounting"


def test_pool_only_refreshes_a_job_once(tmp_path, monkeypatch, settings):
    """A URL that fails again after being refreshed is a real failure, not an infinite loop."""
    calls = []
    fetch_calls = []

    def always_fails(job_, outdir, settings_):
        calls.append(job_["url"])
        return job_, attachments.STATUS_FAILED, "still no good", None

    def fetch_message(channel_id, message_id):
        fetch_calls.append(message_id)
        return {"attachments": [{"id": "77", "url": "https://cdn.discordapp.com/attachments/1/77/fresh"}]}

    monkeypatch.setattr(attachments, "download_attachment", always_fails)
    pool = attachments.DownloadPool(str(tmp_path / "att"), settings, fetch_message=fetch_message)
    try:
        pool.submit([job(attachment_id="77", filename="stale")])
        pool.finish()
    finally:
        pool.close()

    assert len(calls) == 2, "one original attempt plus exactly one retry on the fresh URL"
    assert len(fetch_calls) == 1, "a second failure must not trigger a second refresh"
    assert pool.counts == {attachments.STATUS_FAILED: 1}


def test_pool_records_an_ordinary_failure_when_the_message_is_gone(tmp_path, monkeypatch, settings):
    """fetch_message returning None - the message was deleted - is not itself an error."""
    monkeypatch.setattr(
        attachments,
        "download_attachment",
        lambda job_, outdir, settings_: (job_, attachments.STATUS_FAILED, "expired signature", None),
    )
    pool = attachments.DownloadPool(str(tmp_path / "att"), settings, fetch_message=lambda c, m: None)
    try:
        pool.submit([job()])
        pool.finish()
    finally:
        pool.close()

    assert pool.counts == {attachments.STATUS_FAILED: 1}
    failures = attachments.load_jobs(pool.failures_path())
    assert failures[0]["attachment_id"] == job()["attachment_id"]


# --- the phase orchestrator (the rescue tool's shape) ---------------------------------


def test_phase_tallies_every_outcome(tmp_path, settings, stub_download, threaded_pool):
    good = job(attachment_id="1", filename="good.png")
    bad = job(attachment_id="2", filename="bad.png")
    verbatim = job(kind="other", attachment_id="3", filename="song.mp3", size=4)
    stub_download(
        {
            good["url"]: make_image_bytes(),
            bad["url"]: RuntimeError("HTTP 403"),
            verbatim["url"]: b"beep",
        }
    )

    outdir = str(tmp_path / "out")
    counts = attachments.run_attachment_phase([good, bad, verbatim], outdir, settings)

    # The downloaded-then-encoded image counts once, as ok, same as the verbatim mp3.
    assert counts[attachments.STATUS_OK] == 2
    assert counts[attachments.STATUS_FAILED] == 1
    assert blob_for(make_image_bytes(), outdir).exists()
    assert blob_for(b"beep", outdir, ".mp3").exists()

    # Failures must be recoverable, not just counted.
    with open(f"{outdir}.failed.jsonl", encoding="utf-8") as handle:
        recorded = [json.loads(line) for line in handle]
    assert [entry["attachment_id"] for entry in recorded] == ["2"]
    assert "403" in recorded[0]["error"]


def test_compress_phase_clears_already_encoded_entries_before_the_pool(tmp_path, settings, threaded_pool, monkeypatch):
    outdir = str(tmp_path / "out")
    done, todo = make_image_bytes(size=(8, 8)), make_image_bytes(size=(9, 8))
    spool = tmp_path / "out_to_be_compressed"
    spool.mkdir()
    for payload in (done, todo):
        (spool / digest_for(payload)).write_bytes(payload)
    # As --spot leaves it: the AVIF is in the store, the spool entry not yet cleared.
    stored = blob_for(done, outdir)
    stored.parent.mkdir(parents=True)
    stored.write_bytes(b"\0\0\0\x1cftypavif")
    handed_out = []
    real_worker = attachments._compress_worker
    monkeypatch.setattr(attachments, "_compress_worker", lambda args: handed_out.append(args[0]) or real_worker(args))

    counts = attachments.run_compress_phase(outdir, settings)

    assert counts == {attachments.STATUS_EXISTS: 1, attachments.STATUS_OK: 1}
    # Only the real encode reached the pool, so the bar counts 1, not 2.
    assert [os.path.basename(path) for path in handed_out] == [digest_for(todo)]
    assert attachments.spooled_files(outdir) == []
    assert stored.read_bytes() == b"\0\0\0\x1cftypavif"  # cleared, never re-encoded


def test_phase_is_idempotent(tmp_path, settings, stub_download, threaded_pool):
    single = job()
    calls = stub_download({single["url"]: make_image_bytes()})
    outdir = str(tmp_path / "out")

    first = attachments.run_attachment_phase([single], outdir, settings)
    second = attachments.run_attachment_phase([single], outdir, settings)

    assert first[attachments.STATUS_OK] == 1
    assert second[attachments.STATUS_EXISTS] == 1
    assert len(calls) == 1


def test_phase_with_no_jobs_creates_nothing(tmp_path, settings):
    outdir = str(tmp_path / "out")
    assert attachments.run_attachment_phase([], outdir, settings) == {}
    assert not os.path.exists(outdir)


def test_a_kept_original_does_not_fail_the_run(tmp_path, stub_download, threaded_pool):
    """It is a successful outcome, so it must not be counted as a failure or exit 1."""
    single = job(filename="broken.png")
    stub_download({single["url"]: b"not an image"})
    outdir = str(tmp_path / "out")

    counts = attachments.run_attachment_phase([single], outdir, attachments.AttachmentSettings(speed=10, have_ffmpeg=False))

    assert counts[attachments.STATUS_ORIGINAL] == 1
    assert counts[attachments.STATUS_FAILED] == 0
    assert not os.path.exists(f"{outdir}.failed.jsonl")


def test_deferred_phase_downloads_but_does_not_encode(tmp_path, settings, stub_download):
    single = job(filename="pic.png")
    stub_download({single["url"]: make_image_bytes()})
    outdir = str(tmp_path / "out")

    counts = attachments.run_attachment_phase([single], outdir, settings, compress=False)

    assert counts == {}, "a spooled job is neither settled nor failed yet"
    assert attachments.spooled_files(outdir) != []
    assert not os.path.exists(os.path.join(outdir, "111_222.avif"))


# --- rescue files ---------------------------------------------------------------------


def test_rescue_file_round_trips_jobs(tmp_path):
    msg = {
        "id": "1100",
        "attachments": [
            {
                "id": "1",
                "url": "https://cdn/x/a.png",
                "filename": "a.png",
                "content_type": "image/png",
                "size": 5,
            },
            {
                "id": "2",
                "url": "https://cdn/x/b.mp3",
                "filename": "b.mp3",
                "content_type": "audio/mpeg",
                "size": 6,
            },
        ],
    }
    jobs = attachments.collect_jobs(msg)
    outdir = str(tmp_path / "attachments")

    path = attachments.write_rescue_file(jobs, outdir)

    assert path == f"{outdir}.rescue.jsonl"
    assert attachments.load_jobs(path) == jobs


def test_load_jobs_skips_junk_and_duplicates(tmp_path):
    good = {
        "message_id": "1",
        "attachment_id": "2",
        "channel_id": "",
        "url": "https://cdn/x",
        "filename": "f",
        "size": 3,
        "kind": "other",
    }
    path = tmp_path / "rescue.jsonl"
    path.write_text(json.dumps(good) + "\nnot json\n" + json.dumps({"url": "https://cdn/orphan"}) + "\n" + json.dumps(good) + "\n")
    assert attachments.load_jobs(str(path)) == [good]


def test_rescue_main_fetches_saved_jobs(tmp_path, monkeypatch, stub_download, threaded_pool):
    """The other half of the interrupt story: the saved URLs are actually usable."""
    url = "https://cdn.discordapp.com/attachments/100/77/pic.png"
    saved = {
        "message_id": "1100",
        "attachment_id": "77",
        "url": url,
        "filename": "pic.png",
        "size": 100,
        "kind": "image",
    }
    rescue = tmp_path / "attachments.rescue.jsonl"
    rescue.write_text(json.dumps(saved) + "\n")
    stub_download({url: make_image_bytes()})

    outdir = tmp_path / "attachments"
    monkeypatch.setattr(
        "sys.argv",
        ["prog", str(rescue), "--attachment-dir", str(outdir), "--attachment-effort", "0"],
    )
    attachments.main()  # returns without SystemExit on success

    assert blob_for(make_image_bytes(), outdir).exists()


def test_rescue_refreshes_an_expired_link_via_the_discord_api(tmp_path, monkeypatch, mock_api, stub_download, threaded_pool):
    """The scenario that motivated refresh_job_url: an old .failed.jsonl entry whose
    signed URL has since expired, recovered by asking Discord for the message again."""
    stale_url = "https://cdn.discordapp.com/attachments/100/77/pic.png?ex=dead"
    fresh_url = "https://cdn.discordapp.com/attachments/100/77/pic.png?ex=fresh"
    saved = {
        "message_id": "1100",
        "attachment_id": "77",
        "channel_id": "100",
        "url": stale_url,
        "filename": "pic.png",
        "size": 100,
        "kind": "image",
    }
    failed = tmp_path / "attachments.failed.jsonl"
    failed.write_text(json.dumps(saved) + "\n")

    def handler(request):
        assert str(request.url) == f"{retriever.DISCORD_API_ENDPOINT}/channels/100/messages/1100"
        return httpx.Response(
            200,
            json={
                "id": "1100",
                "channel_id": "100",
                "attachments": [{"id": "77", "url": fresh_url, "filename": "pic.png", "size": 100}],
            },
        )

    client = mock_api(handler)
    monkeypatch.setattr(retriever, "build_client", lambda token: client)
    monkeypatch.setenv("DISCORD_TOKEN", "x")

    calls = stub_download({stale_url: RuntimeError("HTTP 403 (expired signature)"), fresh_url: make_image_bytes()})

    outdir = tmp_path / "attachments"
    monkeypatch.setattr(
        "sys.argv",
        ["prog", str(failed), "--attachment-dir", str(outdir), "--attachment-effort", "0"],
    )
    attachments.main()  # returns without SystemExit on success

    assert calls == [stale_url, fresh_url]
    assert blob_for(make_image_bytes(), outdir).exists()


def test_rescue_without_a_token_cannot_refresh_and_still_records_the_failure(
    tmp_path, monkeypatch, stub_download, threaded_pool, captured_logs
):
    """No DISCORD_TOKEN: a still-valid URL (the common case) is unaffected, and a dead
    one fails exactly as it did before this feature existed - loudly, not silently."""
    stale_url = "https://cdn.discordapp.com/attachments/100/77/pic.png"
    saved = {
        "message_id": "1100",
        "attachment_id": "77",
        "url": stale_url,
        "filename": "pic.png",
        "size": 100,
        "kind": "image",
    }
    failed = tmp_path / "attachments.failed.jsonl"
    failed.write_text(json.dumps(saved) + "\n")
    stub_download({stale_url: RuntimeError("HTTP 403")})

    outdir = tmp_path / "attachments"
    monkeypatch.setattr(
        "sys.argv",
        ["prog", str(failed), "--attachment-dir", str(outdir), "--attachment-effort", "0"],
    )
    with pytest.raises(SystemExit) as exc_info:
        attachments.main()

    assert exc_info.value.code == 1
    assert any("No DISCORD_TOKEN" in message for message in captured_logs)


def test_retriever_interrupt_saves_attachment_jobs(monkeypatch, tmp_path):
    """A Ctrl-C during the message walk must not throw away unspent URLs."""
    saved = {
        "message_id": "1100",
        "attachment_id": "77",
        "url": "https://cdn.discordapp.com/attachments/100/77/pic.png",
        "filename": "pic.png",
        "size": 1,
        "kind": "image",
    }
    release = threading.Event()

    def blocked_download(job_, outdir, settings_):
        # Keeps the job unresolved when the interrupt lands, which is exactly the
        # state the rescue file exists to save.
        release.wait(timeout=10)
        return job_, attachments.STATUS_FAILED, "released after the run"

    monkeypatch.setattr(attachments, "download_attachment", blocked_download)
    monkeypatch.setattr(attachments, "DOWNLOAD_ABANDON_GRACE", 0.05)

    def fake_fetch(
        channel_id,
        json_format,
        global_append=False,
        after_id=None,
        pipeline=None,
        emote_pipeline=None,
        description=None,
        history=None,
    ):
        pipeline.submit([saved])
        raise KeyboardInterrupt

    monkeypatch.setattr(retriever, "fetch_messages", fake_fetch)
    handler = paging_handler([])
    monkeypatch.setattr(
        retriever,
        "build_client",
        lambda token: httpx.Client(transport=httpx.MockTransport(handler), timeout=5),
    )
    monkeypatch.setenv("DISCORD_TOKEN", "test")
    monkeypatch.setattr("sys.argv", ["prog", "100", "json", "channel", "--download-attachments"])

    try:
        try:
            retriever.main()
            code = 0
        except SystemExit as exc:
            code = exc.code
    finally:
        release.set()
    assert code == 130

    rescue = tmp_path / "attachments.rescue.jsonl"
    assert [json.loads(line) for line in rescue.read_text().splitlines()] == [saved]


def test_summarise_is_stable_and_readable():
    counts = {
        attachments.STATUS_OK: 3,
        attachments.STATUS_ORIGINAL: 4,
        attachments.STATUS_FAILED: 1,
        attachments.STATUS_EXISTS: 0,
        attachments.STATUS_TOO_LARGE: 0,
        attachments.STATUS_NO_FFMPEG: 2,
    }
    assert attachments.summarise(counts) == "ok=3, kept-original=4, skipped-no-ffmpeg=2, failed=1"
    assert attachments.summarise({key: 0 for key in counts}) == "nothing to do"
    assert attachments.summarise({}) == "nothing to do"


# --- worker hygiene -------------------------------------------------------------------


def test_compress_workers_ignore_sigint():
    """Ctrl-C reaches the whole process group; only the parent may act on it."""
    from concurrent.futures import ProcessPoolExecutor

    with ProcessPoolExecutor(max_workers=1, initializer=attachments._init_worker) as pool:
        handler = pool.submit(signal.getsignal, signal.SIGINT).result(timeout=30)
    assert handler == signal.SIG_IGN


# --- end to end through the CLI -------------------------------------------------------


def run_main(monkeypatch, argv):
    monkeypatch.setattr(sys, "argv", argv)
    return exit_code(retriever.main)


def test_retriever_end_to_end_writes_log_and_attachments(tmp_path, monkeypatch, mock_api, stub_download, threaded_pool):
    from tests.conftest import message, paging_handler

    with_attachment = message(1002, channel_id="100")
    with_attachment["attachments"] = [
        {
            "id": "77",
            "url": "https://cdn.discordapp.com/attachments/100/77/pic.png",
            "filename": "pic.png",
            "content_type": "image/png",
            "size": 100,
        },
        # A second attachment on the same message - the case message-id-only naming loses.
        {
            "id": "78",
            "url": "https://cdn.discordapp.com/attachments/100/78/clip.mov",
            "filename": "clip.mov",
            "content_type": None,
            "size": 300_000_000,
        },
    ]
    live = [message(1001, channel_id="100"), with_attachment]

    client = mock_api(paging_handler(live))
    monkeypatch.setattr(retriever, "build_client", lambda token: client)
    monkeypatch.setenv("DISCORD_TOKEN", "x")

    stub_download({with_attachment["attachments"][0]["url"]: make_image_bytes()})
    # Videos go through ffmpeg, which the mock transport never sees; skipping them keeps
    # this test about the wiring rather than about ffmpeg.
    monkeypatch.setattr(attachments, "ffmpeg_available", lambda: False)

    code = run_main(
        monkeypatch,
        ["prog", "100", "json", "channel", "--download-attachments", "--attachment-effort", "0"],
    )
    assert code == 0

    logs = list(tmp_path.glob(f"{retriever.DEFAULT_LOG_DIR}/discord_log_100_*.jsonl.zst"))
    assert len(logs) == 1
    assert len(read_log_text(logs[0]).strip().splitlines()) == 2

    outdir = tmp_path / attachments.DEFAULT_ATTACHMENT_DIR
    # The image was transcoded; the video was skipped for want of ffmpeg, not failed.
    assert blob_for(make_image_bytes(), outdir).exists()
    assert len(list((outdir / attachments.BLOB_DIR).rglob("*.avif"))) == 1
    # And the compress phase left the emptied spool directory removed.
    assert not (tmp_path / "attachments_to_be_compressed").exists()


def test_downloads_start_while_messages_are_still_arriving(tmp_path, monkeypatch, mock_api):
    """The core interleaving claim: URLs are spent during the walk, not after it.

    Page two of the walk refuses to arrive until page one's attachment has begun
    downloading. Under the old collect-then-fetch design that download would only start
    after the walk finished, this handler would time out, and the run would fail.
    """
    first_download = threading.Event()

    from tests.conftest import message

    older = [message(1000 + n, channel_id="100") for n in range(100)]
    older[0]["attachments"] = [
        {
            "id": "77",
            "url": "https://cdn.discordapp.com/attachments/100/77/pic.png",
            "filename": "pic.png",
            "content_type": "image/png",
            "size": 100,
        }
    ]
    live = older + [message(1200, channel_id="100")]
    pager = paging_handler(live)

    def handler(request):
        url = str(request.url)
        if "/messages?" in url and "after=" in url:
            after = int(url.split("after=")[1].split("&")[0])
            if after >= 1099:
                assert first_download.wait(timeout=15), "download never started during the walk"
        return pager(request)

    client = mock_api(handler)
    monkeypatch.setattr(retriever, "build_client", lambda token: client)
    monkeypatch.setenv("DISCORD_TOKEN", "x")

    def download_and_signal(url, max_bytes):
        first_download.set()
        return make_image_bytes()

    monkeypatch.setattr(attachments, "_download", download_and_signal)

    code = run_main(
        monkeypatch,
        [
            "prog", "100", "json", "channel",
            "--download-attachments", "--defer-compression",
        ],
    )  # fmt: skip
    assert code == 0
    assert first_download.is_set()


def test_defer_compression_leaves_the_spool_for_later(tmp_path, monkeypatch, mock_api, stub_download, threaded_pool):
    """--defer-compression downloads now (the deadline) and encodes never (no deadline)."""
    from tests.conftest import message, paging_handler

    with_attachment = message(1002, channel_id="100")
    with_attachment["attachments"] = [
        {
            "id": "77",
            "url": "https://cdn.discordapp.com/attachments/100/77/pic.png",
            "filename": "pic.png",
            "content_type": "image/png",
            "size": 100,
        }
    ]
    client = mock_api(paging_handler([with_attachment]))
    monkeypatch.setattr(retriever, "build_client", lambda token: client)
    monkeypatch.setenv("DISCORD_TOKEN", "x")
    stub_download({with_attachment["attachments"][0]["url"]: make_image_bytes()})

    code = run_main(
        monkeypatch,
        ["prog", "100", "json", "channel", "--download-attachments", "--defer-compression"],
    )
    assert code == 0

    payload = make_image_bytes()
    outdir = tmp_path / attachments.DEFAULT_ATTACHMENT_DIR
    spool = tmp_path / "attachments_to_be_compressed"
    assert not (outdir / attachments.BLOB_DIR).exists(), "nothing reaches its final form yet"
    assert [p.name for p in spool.iterdir()] == [digest_for(payload)]

    # The standalone tool finishes the job later - no token, no network, no deadline.
    monkeypatch.setattr(
        sys,
        "argv",
        ["prog", "--attachment-dir", str(outdir), "--attachment-effort", "0"],
    )
    attachments.compress_main()

    assert blob_for(payload, outdir).exists()
    assert not spool.exists()


def test_a_second_run_resumes_into_the_same_flat_directory(tmp_path, monkeypatch, mock_api, stub_download, threaded_pool):
    """A per-run directory would make this impossible; a flat shared one makes it free."""
    from tests.conftest import message, paging_handler

    with_attachment = message(1002, channel_id="100")
    with_attachment["attachments"] = [
        {
            "id": "77",
            "url": "https://cdn.discordapp.com/attachments/100/77/pic.png",
            "filename": "pic.png",
            "content_type": "image/png",
            "size": 100,
        }
    ]
    client = mock_api(paging_handler([with_attachment]))
    monkeypatch.setattr(retriever, "build_client", lambda token: client)
    monkeypatch.setenv("DISCORD_TOKEN", "x")
    calls = stub_download({with_attachment["attachments"][0]["url"]: make_image_bytes()})

    argv = ["prog", "100", "json", "channel", "--download-attachments", "--attachment-effort", "0"]

    def run(*extra):
        return run_main(monkeypatch, [*argv, *extra])

    assert run() == 0
    assert run() == 0

    # The second run found the file already there and did not fetch it again. This works
    # without any flag precisely because the directory is flat and shared between runs.
    assert len(calls) == 1
    payload = make_image_bytes()
    outdir = tmp_path / attachments.DEFAULT_ATTACHMENT_DIR
    assert blob_for(payload, outdir).exists()

    # And --attachment-dir still redirects it somewhere else entirely.
    assert run("--attachment-dir", "elsewhere") == 0
    assert blob_for(payload, tmp_path / "elsewhere").exists()
    assert len(calls) == 2


def test_retriever_without_the_flag_collects_nothing(tmp_path, monkeypatch, mock_api):
    from tests.conftest import message, paging_handler

    with_attachment = message(1002, channel_id="100")
    with_attachment["attachments"] = [{"id": "77", "url": "https://cdn/x", "filename": "pic.png", "size": 1}]
    client = mock_api(paging_handler([with_attachment]))
    monkeypatch.setattr(retriever, "build_client", lambda token: client)
    monkeypatch.setenv("DISCORD_TOKEN", "x")

    assert run_main(monkeypatch, ["prog", "100", "json", "channel"]) == 0
    assert not (tmp_path / attachments.DEFAULT_ATTACHMENT_DIR).exists()
    assert not (tmp_path / "attachments_to_be_compressed").exists()


def test_failed_attachment_makes_the_run_exit_nonzero(tmp_path, monkeypatch, mock_api, stub_download, threaded_pool):
    """Re-running is the recovery, so the exit code has to say something went wrong."""
    from tests.conftest import message, paging_handler

    with_attachment = message(1002, channel_id="100")
    with_attachment["attachments"] = [
        {
            "id": "77",
            "url": "https://cdn.discordapp.com/attachments/100/77/pic.png",
            "filename": "pic.png",
            "content_type": "image/png",
            "size": 100,
        }
    ]
    client = mock_api(paging_handler([with_attachment]))
    monkeypatch.setattr(retriever, "build_client", lambda token: client)
    monkeypatch.setenv("DISCORD_TOKEN", "x")
    stub_download({with_attachment["attachments"][0]["url"]: RuntimeError("HTTP 403")})

    assert run_main(monkeypatch, ["prog", "100", "json", "channel", "--download-attachments"]) == 1


@pytest.mark.parametrize(
    "bad_flag",
    [["--attachment-quality", "101"], ["--attachment-effort", "11"]],
)
def test_out_of_range_encoder_settings_are_rejected(tmp_path, monkeypatch, bad_flag):
    monkeypatch.setenv("DISCORD_TOKEN", "x")
    assert run_main(monkeypatch, ["prog", "100", "json", "channel", *bad_flag]) == 1


# --- benchmark ------------------------------------------------------------------------


@pytest.mark.benchmark
def test_avif_encode_benchmark_iphone_15_pro(tmp_path):
    """Time a full-resolution iPhone 15 Pro shot at the settings validated on squoosh.app.

    Run with: uv run pytest -m benchmark -s

    The ceiling is deliberately loose - this exists to report the real number on the
    machine at hand, not to fail a build on a slow CI box.
    """
    if not os.path.exists(BENCHMARK_IMAGE):
        pytest.skip(f"{BENCHMARK_IMAGE} not present")

    source_size = os.path.getsize(BENCHMARK_IMAGE)
    with Image.open(BENCHMARK_IMAGE) as image:
        image.load()
        dimensions = image.size

        # Unbounded threads: this measures latency for one image, which is what the
        # 10-second target is about. The pool pins max_threads=1 for throughput instead.
        destination = tmp_path / "bench.avif"
        started = time.perf_counter()
        image.save(
            destination,
            format="AVIF",
            quality=attachments.DEFAULT_QUALITY,
            speed=attachments.DEFAULT_SPEED,
        )
        elapsed = time.perf_counter() - started

    encoded_size = destination.stat().st_size
    print(
        f"\nAVIF quality={attachments.DEFAULT_QUALITY} "
        f"effort={10 - attachments.DEFAULT_SPEED} (speed={attachments.DEFAULT_SPEED})"
        f"\n  source   {dimensions[0]}x{dimensions[1]}  {source_size / 1e6:.2f} MB"
        f"\n  encoded  {encoded_size / 1e6:.3f} MB  ({source_size / encoded_size:.1f}x smaller)"
        f"\n  elapsed  {elapsed:.2f}s"
    )

    assert encoded_size < source_size
    assert elapsed < 120, f"encode took {elapsed:.1f}s, far past expectations"


# --- content addressing: the store and the index --------------------------------------


def test_two_threads_with_the_same_payload_do_not_collide(tmp_path, settings, stub_download):
    """Content-keyed staging names would let two threads interleave into one file.

    The destination is a pure function of the bytes, so two workers holding identical bytes
    agree on it - which is the point. If the *staging* name were also a function of it they
    would share that too: one wins the commit, the other finds its staging file gone and
    reports a failure for an attachment that actually succeeded.
    """
    payload = make_image_bytes()
    jobs = [job(attachment_id=str(n), filename="same.png") for n in range(8)]
    stub_download({single["url"]: payload for single in jobs})
    outdir = str(tmp_path / "att")

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda s: attachments.download_attachment(s, outdir, settings), jobs))

    statuses = Counter(status for _, status, _, _ in results)
    assert statuses[attachments.STATUS_FAILED] == 0, "a duplicate is not a failure"
    assert statuses[attachments.STATUS_DOWNLOADED] == 1, "exactly one writer stores the bytes"
    assert statuses[attachments.STATUS_DEDUPED] == 7
    assert len(attachments.spooled_files(outdir)) == 1
    # Every one of them is recorded, so none of the eight is left unattributed.
    assert all(record is not None for _, _, _, record in results)


def test_identical_content_is_encoded_once(tmp_path, settings, stub_download, threaded_pool):
    """The actual return on this feature: one encode, not one per copy."""
    payload = make_image_bytes()
    jobs = [job(attachment_id=str(n)) for n in range(4)]
    stub_download({single["url"]: payload for single in jobs})
    outdir = str(tmp_path / "att")

    encodes = []
    real_encode = attachments._encode_or_reason

    with pytest.MonkeyPatch.context() as counting:
        counting.setattr(
            attachments,
            "_encode_or_reason",
            lambda raw, dest, s, staging=None: (encodes.append(dest), real_encode(raw, dest, s, staging))[1],
        )
        counts = attachments.run_attachment_phase(jobs, outdir, settings)

    assert len(encodes) == 1, "four copies, one encode"
    assert counts[attachments.STATUS_DEDUPED] == 3
    assert len(refs_in(outdir)) == 4, "all four are still recorded"


def test_the_index_lets_a_second_run_skip_without_downloading(tmp_path, settings, stub_download):
    """Resume is now an index lookup, since no path is derivable from the ids alone."""
    payload = make_image_bytes()
    single = job()
    calls = stub_download({single["url"]: payload})
    outdir = str(tmp_path / "att")

    first = attachments.DownloadPool(outdir, settings)
    try:
        first.submit([single])
        first.finish()
    finally:
        first.close()
    assert len(calls) == 1

    second = attachments.DownloadPool(outdir, settings)
    try:
        second.submit([single])
        second.finish()
    finally:
        second.close()

    assert len(calls) == 1, "the index answered; no URL was spent"
    assert second.counts[attachments.STATUS_EXISTS] == 1, "and it is still counted and drawn"
    assert second.seen == 1
    assert second.submitted == 0, "nothing reached the pool"


def test_a_torn_final_index_line_does_not_lose_the_earlier_ones(tmp_path):
    """An interrupted append can leave a partial last line; the rest must still load."""
    path = pathlib.Path(attachments.index_path(str(tmp_path / "att")))
    path.write_text(
        json.dumps({"message_id": "1", "attachment_id": "111", "sha256": "a"})
        + "\n"
        + json.dumps({"message_id": "2", "attachment_id": "222", "sha256": "b"})
        + "\n"
        + '{"message_id": "3", "attach'  # torn by a crash mid-append
    )

    index = attachments.AttachmentIndex.load(str(tmp_path / "att"))

    assert "111" in index
    assert "222" in index
    assert "333" not in index


def test_an_absent_index_is_not_an_error(tmp_path):
    index = attachments.AttachmentIndex.load(str(tmp_path / "never-created"))
    assert "111" not in index
    assert len(index) == 0


def test_a_clean_run_writes_no_index(tmp_path, settings):
    """Opened lazily, so a run that stores nothing leaves no sidecar behind."""
    pool = attachments.DownloadPool(str(tmp_path / "att"), settings)
    try:
        pool.submit([])
        pool.finish()
    finally:
        pool.close()
    assert not os.path.exists(attachments.index_path(str(tmp_path / "att")))


def test_a_duplicate_does_not_fail_the_run(tmp_path, monkeypatch, mock_api, stub_download, threaded_pool):
    """A duplicate is a success. It must not reach the failure tally or the exit code."""
    from tests.conftest import message, paging_handler

    payload = make_image_bytes()
    first = message(1002, channel_id="100")
    second = message(1003, channel_id="100")
    for n, msg in enumerate((first, second)):
        msg["attachments"] = [
            {
                "id": str(77 + n),
                "url": f"https://cdn.discordapp.com/attachments/100/{77 + n}/pic.png",
                "filename": "pic.png",
                "content_type": "image/png",
                "size": 100,
            }
        ]
    client = mock_api(paging_handler([first, second]))
    monkeypatch.setattr(retriever, "build_client", lambda token: client)
    monkeypatch.setenv("DISCORD_TOKEN", "x")
    stub_download({m["attachments"][0]["url"]: payload for m in (first, second)})

    code = run_main(
        monkeypatch,
        ["prog", "100", "json", "channel", "--download-attachments", "--attachment-effort", "0"],
    )

    assert code == 0, "a duplicate is not an error"
    outdir = tmp_path / attachments.DEFAULT_ATTACHMENT_DIR
    assert len(list((outdir / attachments.BLOB_DIR).rglob("*.avif"))) == 1
    assert len(refs_in(outdir)) == 2


def test_summarise_reports_duplicates():
    """A status missing from summarise()'s order list is counted and never printed."""
    text = attachments.summarise({attachments.STATUS_OK: 1, attachments.STATUS_DEDUPED: 3})
    assert "duplicate=3" in text


# --- verify ---------------------------------------------------------------------------


def test_an_index_line_from_before_hashing_still_counts_as_stored(tmp_path, settings, stub_download):
    """The retired reindex tool wrote `legacy` lines naming a top-level file. A store
    that has them must go on skipping those attachments and verifying clean."""
    outdir = tmp_path / "att"
    outdir.mkdir()
    (outdir / "111_222.avif").write_bytes(b"stored before hashing")
    index = attachments.AttachmentIndex(attachments.index_path(str(outdir)))
    index.append({"message_id": "111", "attachment_id": "222", "legacy": True, "stored_as": "111_222.avif"})
    index.close()
    calls = stub_download({job()["url"]: make_image_bytes()})

    pool = attachments.DownloadPool(str(outdir), settings)
    try:
        pool.submit([job()])
        pool.finish()
    finally:
        pool.close()

    assert calls == [], "the legacy entry answered for it"
    counts, orphans, dangling = attachments.verify_store(str(outdir))
    assert (counts["legacy"], orphans, dangling) == (1, [], [])


def test_verify_is_quiet_on_a_consistent_store(tmp_path, settings, stub_download, threaded_pool):
    payload = make_image_bytes()
    single = job()
    stub_download({single["url"]: payload})
    outdir = str(tmp_path / "att")
    attachments.run_attachment_phase([single], outdir, settings)

    counts, orphans, dangling = attachments.verify_store(outdir)

    assert (orphans, dangling) == ([], [])
    assert counts["entries"] == 1
    assert counts["blobs"] == 1


def test_verify_finds_an_orphan_blob(tmp_path, settings, stub_download, threaded_pool):
    """The residue of a crash between storing bytes and recording them."""
    payload = make_image_bytes()
    single = job()
    stub_download({single["url"]: payload})
    outdir = str(tmp_path / "att")
    attachments.run_attachment_phase([single], outdir, settings)
    # Drop the index, as a crash before the append would have.
    os.remove(attachments.index_path(outdir))

    counts, orphans, dangling = attachments.verify_store(outdir)

    assert len(orphans) == 1
    assert dangling == []
    assert counts["orphans"] == 1


def test_verify_finds_a_dangling_entry(tmp_path):
    """An index that outlived its store, or a line torn mid-append."""
    outdir = str(tmp_path / "att")
    index = attachments.AttachmentIndex(attachments.index_path(outdir))
    index.append({"message_id": "1", "attachment_id": "111", "sha256": "a" * 64, "source_ext": ".png"})
    index.close()

    counts, orphans, dangling = attachments.verify_store(outdir)

    assert len(dangling) == 1
    assert orphans == []
    assert counts["dangling"] == 1


def test_verify_exits_nonzero_when_inconsistent(tmp_path, monkeypatch):
    outdir = tmp_path / "att"
    blob = attachments.blob_path("b" * 64, ".avif", str(outdir))
    os.makedirs(os.path.dirname(blob))
    pathlib.Path(blob).write_bytes(b"unreferenced")
    monkeypatch.setattr(sys, "argv", ["prog", "--attachment-dir", str(outdir), "--list"])

    with pytest.raises(SystemExit) as exc:
        attachments.verify_main()
    assert exc.value.code == 1


def test_verify_does_not_call_a_spooled_entry_dangling(tmp_path, settings, stub_download):
    """Bytes awaiting compression are recorded but not yet a blob - the normal state
    of every attachment fetched with --defer-compression, and not an inconsistency."""
    payload = make_image_bytes()
    single = job()
    stub_download({single["url"]: payload})
    outdir = str(tmp_path / "att")

    pool = attachments.DownloadPool(outdir, settings)
    try:
        pool.submit([single])
        pool.finish()
    finally:
        pool.close()

    counts, orphans, dangling = attachments.verify_store(outdir)

    assert (orphans, dangling) == ([], [])
    assert counts["entries"] == 1
    assert counts["pending"] == 1, "recorded, spooled, not yet compressed"
