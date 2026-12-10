"""Shared fixtures.

Every test runs against an httpx MockTransport rather than the network, so the suite
needs no Discord token and never touches a real guild.
"""

import concurrent.futures
import hashlib
import io
import json
import pathlib
import queue
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
from loguru import logger
from PIL import Image

from discord_message_retriever import attachments, emotes, envfile, history, logfile, retriever, throttle


@pytest.fixture(autouse=True)
def no_real_avatar_downloads(monkeypatch):
    """Runs now save the avatars and icons their history refers to. In tests that would be
    a real CDN request, so the default client refuses every one; a test that exercises
    downloads passes its own client."""

    def refuse(request):
        raise AssertionError(f"a test tried to download {request.url} for real")

    monkeypatch.setattr(history, "make_client", lambda: httpx.Client(transport=httpx.MockTransport(refuse)))


@pytest.fixture(autouse=True)
def instant_retries(monkeypatch):
    """Keep the retry logic exercised but stop it sleeping through the suite."""
    monkeypatch.setattr(retriever, "BACKOFF_BASE", 1.0)
    monkeypatch.setattr(retriever, "MAX_BACKOFF", 0.0)


@pytest.fixture(autouse=True)
def no_ambient_discord_token(monkeypatch, tmp_path_factory):
    """Tests must never depend on, or accidentally exercise, a real DISCORD_TOKEN.

    Cleared unconditionally so a developer's shell exporting one for real runs of this
    tool cannot turn a unit test into a live network call. A test that wants the token
    path sets it back explicitly with monkeypatch.setenv, after this fixture runs.

    The project's .env is the other place a real token lives, so lookups are pointed at a
    file that does not exist - the real one is never read during a test, token or AWS key.
    """
    monkeypatch.delenv("DISCORD_TOKEN", raising=False)
    monkeypatch.setattr(envfile, "ENV_FILE", tmp_path_factory.mktemp("no-env") / ".env")


@pytest.fixture(autouse=True)
def own_working_directory(monkeypatch, tmp_path):
    """Every test runs in its own empty directory.

    The tools write relative paths by default - logs/, .data/, attachments/ - so this is
    what keeps a test from leaving any of them in the checkout.
    """
    monkeypatch.chdir(tmp_path)


def exit_code(main):
    """Call an entry point and return its exit code; it returns normally on success."""
    try:
        main()
    except SystemExit as exc:
        return exc.code or 0
    return 0


@pytest.fixture(autouse=True)
def fresh_module_state(monkeypatch):
    """Reset the module-level globals so tests cannot leak into one another."""
    monkeypatch.setattr(retriever, "write_queue", queue.Queue())
    monkeypatch.setattr(retriever, "all_lines", [])
    monkeypatch.setattr(retriever, "writer_failed", threading.Event())
    # A fresh throttle per test, and one that never actually sleeps: it still learns from
    # 429s so the request path is exercised, but the suite does not wait out real spacing.
    monkeypatch.setattr(retriever, "THROTTLE", throttle.AdaptiveThrottle(sleep=lambda _seconds: None))


@pytest.fixture
def mock_api(monkeypatch):
    """Install a fake Discord backed by `handler`, returning the client."""

    def install(handler):
        client = httpx.Client(transport=httpx.MockTransport(handler), timeout=5)
        monkeypatch.setattr(retriever, "HTTPX_CLIENT", client)
        return client

    return install


@pytest.fixture
def captured_logs():
    """Collect loguru output as a list of messages.

    pytest's caplog only sees the standard logging module, and loguru does not route
    through it - asserting against caplog here passes no matter what was logged.
    """
    messages = []
    sink_id = logger.add(messages.append, format="{message}", level="DEBUG")
    yield messages
    logger.remove(sink_id)


@pytest.fixture
def stub_download(monkeypatch):
    """Replace the CDN fetch with a canned per-URL response."""
    calls = []

    def install(payloads):
        def fake_download(url, max_bytes):
            calls.append(url)
            payload = payloads[url]
            if isinstance(payload, Exception):
                raise payload
            if len(payload) > max_bytes:
                return None
            return payload

        monkeypatch.setattr(attachments, "_download", fake_download)
        return calls

    install.calls = calls
    return install


@pytest.fixture
def threaded_pool(monkeypatch):
    """Run the attachment phase on threads so monkeypatched stubs reach the workers."""
    monkeypatch.setattr(concurrent.futures, "ProcessPoolExecutor", ThreadPoolExecutor)


@pytest.fixture
def stub_fetch(monkeypatch):
    """Replace the emote/sticker CDN fetch with a canned per-URL response.

    A payload may be bytes (served), an int (a status code - 404 and 415 mean "no such
    format"), or an Exception (raised, which is a real failure). A URL absent from the
    map answers 404, so a test only has to name what does exist - which is exactly how
    the fallback chains want to be written.
    """
    calls = []

    def install(payloads):
        def fake_fetch(url, max_bytes, client=None):
            calls.append(url)
            payload = payloads.get(url, 404)
            if isinstance(payload, Exception):
                raise payload
            if isinstance(payload, int):
                return None, payload
            return payload, None

        monkeypatch.setattr(emotes, "_fetch", fake_fetch)
        return calls

    install.calls = calls
    return install


def read_log_text(path):
    """A log's full text, decompressed if it is zstd - new JSON logs are .jsonl.zst by default."""
    with logfile.open_log(path) as fh:
        return fh.read()


def digest_for(payload):
    """The store key for `payload`, computed the way the code computes it."""
    return hashlib.sha256(payload).hexdigest()


def blob_for(payload, outdir, ext=".avif"):
    """Where bytes identical to `payload` must end up in the blob store.

    Content addressing means a test can no longer name its own expected output: the name
    is a function of the bytes, so an assertion has to derive it the same way.
    """
    digest = digest_for(payload)
    return pathlib.Path(outdir) / attachments.BLOB_DIR / digest[:2] / f"{digest}{ext}"


def spool_for(payload, outdir):
    """Where bytes identical to `payload` wait for compression."""
    return pathlib.Path(attachments.spool_dir(str(outdir))) / digest_for(payload)


def refs_in(outdir):
    """Index records for `outdir`, in file order, as dicts."""
    path = pathlib.Path(attachments.index_path(str(outdir)))
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def make_image_bytes(mode="RGB", size=(64, 48), fmt="PNG"):
    """A small synthetic image, as encoded bytes."""
    colour = {"RGB": (200, 40, 40), "RGBA": (200, 40, 40, 128), "L": 128}[mode]
    buffer = io.BytesIO()
    Image.new(mode, size, colour).save(buffer, format=fmt)
    return buffer.getvalue()


def snowflake_at(days_ago, now=None):
    """A message id whose encoded creation time is `days_ago` days in the past.

    Worth knowing before writing any test that touches the dormancy schedule: the small
    ids `message()` builds (1000, 1129...) shift right to zero, so they all decode to the
    Discord epoch, 2015-01-01. Every stock fixture is therefore over a decade "old" and
    lands in the slowest re-check tier. That is convenient for testing deferral and fatal
    for testing an active thread - use this to build a cursor that is genuinely recent.
    """
    when = (now or time.time()) - days_ago * 86400
    return int((int(when * 1000) - retriever.DISCORD_EPOCH) << 22)


def thread_object(thread_id, parent_id="100", last_message_id=None, thread_type=11):
    """A thread shaped like Discord's, as the /threads/* listings return them."""
    thread = {"id": str(thread_id), "parent_id": parent_id, "type": thread_type}
    if last_message_id is not None:
        thread["last_message_id"] = str(last_message_id)
    return thread


def message(message_id, channel_id="100", content="hello", username="alice"):
    """A minimal message shaped like Discord's, for building fixtures."""
    return {
        "id": str(message_id),
        "channel_id": channel_id,
        "content": content,
        "author": {"id": "999", "username": username, "discriminator": "0"},
        "attachments": [],
    }


def paging_handler(live, die_after_pages=None, denied=()):
    """A fake Discord that implements real after/limit pagination over `live`."""
    pages = {"count": 0}
    by_channel = {}
    for msg in live:
        by_channel.setdefault(msg["channel_id"], []).append(msg)

    def handler(request):
        url = str(request.url)

        # Guild search carries the channel in the query string; DM search in the path.
        if "/messages/search" in url:
            if "channel_id=" in url:
                channel_id = url.split("channel_id=")[1].split("&")[0]
            else:
                channel_id = url.split("/channels/")[1].split("/")[0]
            # min_id bounds the search, which is how a top-up sizes its progress bar.
            # Honouring it here keeps the fake honest about what the real one counts.
            min_id = 0
            if "min_id=" in url:
                min_id = int(url.split("min_id=")[1].split("&")[0])
            matching = [m for m in by_channel.get(channel_id, []) if int(m["id"]) > min_id]
            return httpx.Response(200, json={"total_results": len(matching)})

        # No threads by default; tests that need them answer these endpoints themselves.
        if url.split("?")[0].endswith("/threads/active"):
            return httpx.Response(200, json={"threads": []})
        if "/threads/archived/" in url:
            return httpx.Response(200, json={"threads": [], "has_more": False})

        # The guild's channel listing: every channel this fake holds messages for.
        if "/guilds/" in url and url.split("?")[0].endswith("/channels"):
            # Listed the way real Discord lists them: each entry is the full channel
            # object, last_message_id included.
            listing = [
                {"id": cid, "type": 0, "name": f"chan-{cid}", "last_message_id": str(max(int(m["id"]) for m in msgs))}
                for cid, msgs in sorted(by_channel.items())
            ]
            return httpx.Response(200, json=listing)

        if "/channels/" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})

        channel_id = url.split("/channels/")[1].split("/")[0].split("?")[0]
        if "/messages" not in url:
            # The honest fake: last_message_id is what real Discord reports, the
            # channel's true newest id, as a string just like the real API sends it.
            # Channels this fake holds nothing for omit the field, like a channel that
            # never held a message.
            channel = {"name": f"chan-{channel_id}", "guild_id": "1"}
            msgs = by_channel.get(channel_id)
            if msgs:
                channel["last_message_id"] = str(max(int(m["id"]) for m in msgs))
            return httpx.Response(200, json=channel)
        if channel_id in denied:
            return httpx.Response(403)

        pages["count"] += 1
        if die_after_pages is not None and pages["count"] > die_after_pages:
            return httpx.Response(503)

        after = int(url.split("after=")[1].split("&")[0])
        newer = sorted(
            (m for m in by_channel.get(channel_id, []) if int(m["id"]) > after),
            key=lambda m: int(m["id"]),
        )[:100]
        newer.reverse()  # Discord returns newest-first
        return httpx.Response(200, json=newer)

    return handler
