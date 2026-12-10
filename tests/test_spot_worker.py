"""The instance's fetch stage: bounded downloads, live counts, and a stall that cannot hang a run.

spot_worker.py runs only on the EC2 instance, where Flask is installed for it; it is never
a dependency here. A stand-in Flask is enough to import it, since these tests call its
functions directly and never serve a request.
"""

import hashlib
import http.server
import importlib.util
import sys
import threading
import time
import types
from pathlib import Path

import httpx
import pytest

from discord_message_retriever import spot

WORKER = Path(spot.__file__).with_name("spot_worker.py")


class _FakeFlask:
    def __init__(self, *_a, **_k):
        pass

    def _route(self, *_a, **_k):
        return lambda function: function

    get = post = route = _route

    def before_request(self, function):
        return function


@pytest.fixture
def worker(monkeypatch, tmp_path):
    fake = types.ModuleType("flask")
    fake.Flask, fake.abort, fake.jsonify, fake.request, fake.send_from_directory = _FakeFlask, None, None, None, None
    monkeypatch.setitem(sys.modules, "flask", fake)
    monkeypatch.setenv("RUN_SECRET", "test")
    spec = importlib.util.spec_from_file_location("spot_worker_under_test", WORKER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.SPOOL = str(tmp_path / "spool")
    Path(module.SPOOL).mkdir()
    return module


def client_for(handler):
    return httpx.Client(transport=httpx.MockTransport(handler))


def job(body):
    return {"url": f"https://cdn.example/{hashlib.sha256(body).hexdigest()}", "sha256": hashlib.sha256(body).hexdigest()}


# --- one download --------------------------------------------------------------------


def test_a_good_download_is_spooled_under_its_digest(worker):
    body = b"image bytes"
    outcome = worker.fetch_one(client_for(lambda r: httpx.Response(200, content=body)), job(body), threading.Event())
    assert outcome == "ok"
    assert (Path(worker.SPOOL) / job(body)["sha256"]).read_bytes() == body


def test_bytes_that_do_not_match_the_digest_are_never_spooled(worker):
    outcome = worker.fetch_one(client_for(lambda r: httpx.Response(200, content=b"other")), job(b"expected"), threading.Event())
    assert outcome == "digest-mismatch"
    assert not list(Path(worker.SPOOL).iterdir())


def test_a_rate_limit_is_retried_within_the_time_limit(worker):
    calls = []

    def handler(request):
        calls.append(1)
        return httpx.Response(429, headers={"retry-after": "0"}) if len(calls) < 3 else httpx.Response(200, content=b"x")

    worker_sleep = []
    worker.time.sleep, original = worker_sleep.append, worker.time.sleep
    try:
        assert worker.download(client_for(handler), "https://cdn.example/x", time.monotonic() + 30) == b"x"
    finally:
        worker.time.sleep = original
    assert len(calls) == 3


def test_a_dead_url_is_not_asked_again(worker):
    calls = []

    def handler(request):
        calls.append(1)
        return httpx.Response(404)

    assert worker.download(client_for(handler), "https://cdn.example/x", time.monotonic() + 30) == "http-404"
    assert len(calls) == 1


def test_a_server_that_keeps_failing_gives_up_when_the_time_runs_out(worker):
    started = time.monotonic()
    outcome = worker.download(client_for(lambda r: httpx.Response(503)), "https://cdn.example/x", time.monotonic() + 1.5)
    assert outcome == "http-503"
    assert time.monotonic() - started < 3


class _Trickle(http.server.BaseHTTPRequestHandler):
    """A real server sending one byte every 0.1 s: fast enough that no single read times
    out, slow enough that the whole body would take ten seconds."""

    def do_GET(self):
        self.send_response(200)
        self.send_header("content-length", "100")
        self.end_headers()
        try:
            for _ in range(100):
                self.wfile.write(b".")
                self.wfile.flush()
                time.sleep(0.1)
        except OSError:
            pass  # the client hung up, which is the point

    def log_message(self, *_a):
        pass


def test_a_trickling_download_is_cut_off_at_the_time_limit(worker):
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Trickle)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        started = time.monotonic()
        with httpx.Client() as client:
            outcome = worker.download(client, f"http://127.0.0.1:{server.server_port}/x", time.monotonic() + 0.5)
        assert outcome == "timeout"
        assert time.monotonic() - started < 2, "a slow body must not outlive the limit"
    finally:
        server.shutdown()


def test_the_time_limit_is_thirty_seconds_with_32_downloads_at_once(worker):
    assert (worker.FETCH_TIMEOUT, worker.FETCH_THREADS) == (30.0, 32)


# --- the whole fetch stage -----------------------------------------------------------


def test_downloads_are_counted_as_they_finish_not_in_queue_order(worker, monkeypatch):
    """One slow first image used to freeze the counter while the rest finished behind it."""
    release = threading.Event()
    jobs = [{"url": str(i), "sha256": str(i)} for i in range(10)]

    def fake_fetch(client, job, stop):
        if job["url"] == "0":
            release.wait(10)
        return "ok"

    monkeypatch.setattr(worker, "fetch_one", fake_fetch)
    runner = threading.Thread(target=worker.fetch_all, args=(jobs,))
    runner.start()
    try:
        deadline = time.monotonic() + 5
        while worker.STATE["fetch"].get("ok", 0) < 9 and time.monotonic() < deadline:
            time.sleep(0.02)
        assert worker.STATE["fetch"].get("ok") == 9, "the nine quick ones show while the first is still going"
    finally:
        release.set()
        runner.join(10)
    assert worker.STATE["fetch"]["ok"] == 10


def test_a_stall_abandons_the_rest_so_the_encode_can_start(worker, monkeypatch):
    stuck = threading.Event()
    jobs = [{"url": str(i), "sha256": str(i)} for i in range(5)]

    def fake_fetch(client, job, stop):
        if job["url"] in ("3", "4"):
            stuck.wait(10)
        return "ok"

    monkeypatch.setattr(worker, "fetch_one", fake_fetch)
    monkeypatch.setattr(worker, "STALL_SECONDS", 0.3)
    monkeypatch.setattr(worker, "STALL_POLL", 0.05)
    started = time.monotonic()
    try:
        worker.fetch_all(jobs)
        assert time.monotonic() - started < 3, "a stall must end the fetch stage, not wait it out"
        assert worker.STATE["fetch"] == {"ok": 3, "stalled": 2}
        assert worker.STATE["stalled"] is True
    finally:
        stuck.set()


def test_a_download_that_finishes_after_a_stall_is_not_spooled(worker):
    stop = threading.Event()
    stop.set()
    body = b"late"
    outcome = worker.fetch_one(client_for(lambda r: httpx.Response(200, content=body)), job(body), stop)
    assert outcome == "late"
    assert not list(Path(worker.SPOOL).iterdir()), "the encode may already be reading the spool"


# --- what the client shows ------------------------------------------------------------


def test_the_breakdown_puts_ok_first_and_leaves_out_bytes_and_zeros():
    fetch = {"timeout": 3, "bytes": 999999, "http-429": 37, "ok": 2400, "http-403": 0}
    assert spot.breakdown(fetch) == "ok 2,400 · http-429 37 · timeout 3"


def test_stalled_images_count_as_fetched_so_the_bar_completes():
    assert spot.fetched({"fetch": {"ok": 3, "stalled": 2, "bytes": 10}}) == 5


def test_a_full_disk_is_named_and_leaves_no_partial_file(worker, monkeypatch):
    import errno
    import os

    real_open = open

    def full(path, mode="r", *a, **k):
        if "w" in mode:
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_open(path, mode, *a, **k)

    monkeypatch.setattr("builtins.open", full)
    body = b"image"
    outcome = worker.fetch_one(client_for(lambda r: httpx.Response(200, content=body)), job(body), threading.Event())
    assert outcome == "disk-full"
    assert not os.listdir(worker.SPOOL)


def test_a_full_disk_stops_the_fetch_instead_of_failing_every_image(worker, monkeypatch):
    jobs = [{"url": str(i), "sha256": str(i)} for i in range(200)]
    seen = []

    def fake_fetch(client, job, stop):
        seen.append(job["url"])
        time.sleep(0.01)
        return "disk-full" if job["url"] == "5" else ("late" if stop.is_set() else "ok")

    monkeypatch.setattr(worker, "fetch_one", fake_fetch)
    worker.fetch_all(jobs)
    fetch = worker.STATE["fetch"]
    assert fetch["disk-full"] == 1
    assert fetch["skipped-disk-full"] > 0, "the unstarted rest are not attempted"
    assert len(seen) < 200
