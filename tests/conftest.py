"""Shared fixtures.

Every test runs against an httpx MockTransport rather than the network, so the suite
needs no Discord token and never touches a real guild.
"""

import queue
import threading

import httpx
import pytest

from discord_message_retriever import retriever


@pytest.fixture(autouse=True)
def instant_retries(monkeypatch):
    """Keep the retry logic exercised but stop it sleeping through the suite."""
    monkeypatch.setattr(retriever, "BACKOFF_BASE", 1.0)
    monkeypatch.setattr(retriever, "MAX_BACKOFF", 0.0)


@pytest.fixture(autouse=True)
def fresh_module_state(monkeypatch):
    """Reset the module-level globals so tests cannot leak into one another."""
    monkeypatch.setattr(retriever, "write_queue", queue.Queue())
    monkeypatch.setattr(retriever, "all_lines", [])
    monkeypatch.setattr(retriever, "writer_failed", threading.Event())


@pytest.fixture
def mock_api(monkeypatch):
    """Install a fake Discord backed by `handler`, returning the client."""

    def install(handler):
        client = httpx.Client(transport=httpx.MockTransport(handler), timeout=5)
        monkeypatch.setattr(retriever, "HTTPX_CLIENT", client)
        return client

    return install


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
            return httpx.Response(200, json={"total_results": len(by_channel.get(channel_id, []))})

        if "/channels/" not in url:
            return httpx.Response(200, json={"name": "TestGuild"})

        channel_id = url.split("/channels/")[1].split("/")[0].split("?")[0]
        if "/messages" not in url:
            return httpx.Response(200, json={"name": f"chan-{channel_id}", "guild_id": "1"})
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
