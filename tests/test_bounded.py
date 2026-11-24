"""Nothing in the download path may block the walk, run without a deadline, or hold up exit.

These are the guarantees bounded.py exists for, each tested the way it would actually be
broken: a worker that never returns, a server that trickles, a stop that must wake a
waiting download, and a process that must exit with a download stuck in it.
"""

import subprocess
import sys
import textwrap
import threading
import time

import pytest

from discord_message_retriever import attachments, bounded, emotes

from .conftest import make_image_bytes


@pytest.fixture
def settings():
    return attachments.AttachmentSettings(quality=0, speed=10, have_ffmpeg=False)


def job(attachment_id="1", kind="image"):
    return {
        "message_id": "100",
        "attachment_id": attachment_id,
        "channel_id": "5",
        "url": f"https://cdn.discordapp.com/attachments/5/{attachment_id}/a.png",
        "filename": "a.png",
        "size": 10,
        "kind": kind,
    }


# --- the walk never waits on downloads ------------------------------------------------


def test_submit_never_blocks_even_with_every_worker_stuck(tmp_path, monkeypatch, settings):
    """The exact shape of the freeze this replaced: all workers wedged, the walk still feeding."""
    release = threading.Event()

    def wedged(job_, outdir, settings_):
        release.wait(timeout=30)
        return job_, attachments.STATUS_OK, "", None

    monkeypatch.setattr(attachments, "download_attachment", wedged)
    pool = attachments.DownloadPool(str(tmp_path / "att"), settings, workers=2)
    try:
        started = time.monotonic()
        for n in range(200):  # far past what the old 32-slot bound would have allowed
            pool.submit([job(str(n))])
        assert time.monotonic() - started < 2
        assert len(pool.unresolved_jobs()) == 200
    finally:
        release.set()
        pool.close()


def test_a_growing_backlog_is_reported_not_hidden(tmp_path, monkeypatch, settings):
    release = threading.Event()
    monkeypatch.setattr(attachments, "download_attachment", lambda j, o, s: (release.wait(30), (j, attachments.STATUS_OK, "", None))[1])
    monkeypatch.setattr(attachments, "BACKLOG_WARN_AT", 5)
    warnings = []
    monkeypatch.setattr(attachments.logger, "warning", lambda message, *a, **k: warnings.append(message))
    pool = attachments.DownloadPool(str(tmp_path / "att"), settings, workers=1)
    try:
        pool.submit([job(str(n)) for n in range(20)])
    finally:
        release.set()
        pool.close()
    behind = [w for w in warnings if "behind the walk" in w]
    assert len(behind) == 1  # once per interval, not once per job


def test_emote_submit_never_blocks_either(tmp_path, monkeypatch):
    release = threading.Event()

    def wedged(job_, outdir, settings_, client=None):
        release.wait(timeout=30)
        return job_, emotes.STATUS_OK, "", "x"

    monkeypatch.setattr(emotes, "download_asset", wedged)
    pool = emotes.EmotePool(tmp_path / "e", tmp_path / "s", emotes.EmoteSettings(), workers=1)
    try:
        started = time.monotonic()
        pool.submit([emotes.emote_job(str(1000000000000000000 + n), "e", False) for n in range(300)])
        assert time.monotonic() - started < 2
    finally:
        release.set()
        pool.close()


# --- a finished download is always tallied --------------------------------------------


class LaggingQueue:
    """A results queue slow to accept, holding open the gap between a job finishing and its result arriving."""

    def __init__(self, inner):
        self._inner = inner

    def put(self, item):
        time.sleep(0.3)
        self._inner.put(item)

    def __getattr__(self, name):
        return getattr(self._inner, name)


def test_finish_then_close_records_a_download_whose_result_was_slow_to_arrive(tmp_path, stub_download, settings):
    """finish() returning early here left the bytes on disk with no index entry saying whose they were."""
    single = job()
    stub_download({single["url"]: make_image_bytes()})
    outdir = str(tmp_path / "att")
    pool = attachments.DownloadPool(outdir, settings, workers=1)
    pool._results = LaggingQueue(pool._results)
    try:
        pool.submit([single])
        pool.finish()
    finally:
        pool.close()

    assert pool.counts[attachments.STATUS_DOWNLOADED] == 1
    assert [record["attachment_id"] for record in attachments.iter_index(outdir)] == ["1"]


def test_close_records_a_download_that_landed_after_the_last_drain(tmp_path, stub_download, settings):
    """An interrupted finish() goes straight to close(), which is then the only thing left to write the index."""
    single = job()
    stub_download({single["url"]: make_image_bytes()})
    outdir = str(tmp_path / "att")
    pool = attachments.DownloadPool(outdir, settings, workers=1)
    try:
        pool.submit([single])
        give_up = time.monotonic() + 5
        while pool.unresolved_jobs() and time.monotonic() < give_up:
            time.sleep(0.01)
    finally:
        pool.close()

    assert [record["attachment_id"] for record in attachments.iter_index(outdir)] == ["1"]


# --- every download has a deadline ----------------------------------------------------


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


class TricklingResponse:
    """A body that never stalls long enough for a read timeout - and never finishes."""

    def __init__(self, clock, headers=None):
        self.clock, self.headers = clock, headers or {}

    def iter_bytes(self, _chunk_size):
        while True:
            self.clock.now += 1.0  # one byte a second
            yield b"x"


def test_a_trickling_body_hits_the_deadline():
    clock = FakeClock()
    deadline = bounded.Deadline(base=30, clock=clock)
    with pytest.raises(bounded.DeadlineExceeded):
        bounded.read_capped(TricklingResponse(clock), max_bytes=10**9, deadline=deadline, chunk_size=1)
    assert 30 <= clock.now <= 31


def test_content_length_buys_time_at_the_floor_rate_and_no_more():
    clock = FakeClock()
    deadline = bounded.Deadline(clock=clock)
    size = 10 * bounded.MIN_BYTES_PER_SECOND
    with pytest.raises(bounded.DeadlineExceeded):
        bounded.read_capped(TricklingResponse(clock, {"content-length": str(size)}), 10**9, deadline, 1)
    assert clock.now == pytest.approx(bounded.BASE_SECONDS + 10, abs=1)


def test_read_capped_stops_at_the_size_cap():
    class Big:
        headers = {}

        def iter_bytes(self, _):
            while True:
                yield b"x" * 1000

    assert bounded.read_capped(Big(), max_bytes=5000, deadline=bounded.Deadline(), chunk_size=1000) is None


# --- stopping ---------------------------------------------------------------------------


def test_stop_wakes_a_download_waiting_between_attempts():
    pool = bounded.DaemonPool(1, "t")
    try:
        future = pool.submit(bounded.pause, 30)
        time.sleep(0.05)
        started = time.monotonic()
        pool.stop()
        with pytest.raises(bounded.Stopped):
            future.result(timeout=5)
        assert time.monotonic() - started < 1
    finally:
        pool.shutdown()


def test_stop_ends_a_download_at_its_next_chunk():
    def endless_download():
        deadline = bounded.Deadline(base=3600)
        while True:
            time.sleep(0.01)
            deadline.check()

    pool = bounded.DaemonPool(1, "t")
    try:
        future = pool.submit(endless_download)
        time.sleep(0.05)
        pool.stop()
        with pytest.raises(bounded.Stopped):
            future.result(timeout=5)
    finally:
        pool.shutdown()


def test_shutdown_cancels_queued_work_without_waiting(settings):
    release = threading.Event()
    pool = bounded.DaemonPool(1, "t")
    running = pool.submit(release.wait, 30)
    queued = [pool.submit(time.sleep, 0) for _ in range(5)]
    started = time.monotonic()
    pool.shutdown(wait=False, cancel_futures=True)
    assert time.monotonic() - started < 0.5
    assert all(f.cancelled() for f in queued)
    release.set()
    assert running.result(timeout=5) is True


def test_abandon_returns_promptly_while_a_download_never_does(tmp_path, monkeypatch, settings):
    """Ctrl-C must not wait on a stuck socket: the rescue file is written and abandon returns."""
    never = threading.Event()
    monkeypatch.setattr(attachments, "download_attachment", lambda j, o, s: (never.wait(60), (j, attachments.STATUS_OK, "", None))[1])
    monkeypatch.setattr(attachments, "DOWNLOAD_ABANDON_GRACE", 0.05)
    outdir = str(tmp_path / "att")
    pool = attachments.DownloadPool(outdir, settings, workers=1)
    try:
        pool.submit([job("1"), job("2")])
        started = time.monotonic()
        rescue = pool.abandon()
        assert time.monotonic() - started < 2
        assert {j["attachment_id"] for j in attachments.load_jobs(rescue)} == {"1", "2"}
    finally:
        never.set()
        pool.close()


def test_the_process_exits_with_a_download_stuck_forever(tmp_path):
    """ThreadPoolExecutor would join its worker at exit and hang here; daemon workers cannot."""
    script = textwrap.dedent(
        """
        import threading, time
        from discord_message_retriever import bounded
        pool = bounded.DaemonPool(2, "stuck")
        pool.submit(threading.Event().wait)   # never returns
        pool.submit(time.sleep, 3600)         # nor does this
        time.sleep(0.1)
        print("main done", flush=True)
        """
    )
    started = time.monotonic()
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=20)
    assert result.returncode == 0, result.stderr
    assert "main done" in result.stdout
    assert time.monotonic() - started < 10
