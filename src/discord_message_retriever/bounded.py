"""Primitives that keep every wait in the download path bounded.

The rule they enforce: nothing the message walk does may wait on a download, no download
may run without a deadline, and nothing - Ctrl-C, a normal exit - may wait on a stalled
socket. Three pieces:

DaemonPool
    A minimal executor whose worker threads are daemons. concurrent.futures'
    ThreadPoolExecutor joins its workers at interpreter exit, so one download stuck in a
    socket read keeps a finished (or interrupted) process alive until that read gives up.
    Daemon workers cannot: the process exits when the main thread is done. That is safe
    here because every write these workers make is staged as `.part` and renamed only
    when complete - a worker killed mid-write leaves litter the next run sweeps, never a
    torso under a final name. Its queue is unbounded on purpose: submitting never blocks,
    so a slow CDN can never stall the walk.

Deadline
    Wall-clock budget for one download, across all its attempts. httpx's read timeout
    restarts with every chunk, so a server trickling bytes would never trip it; this is
    checked per chunk and cannot be outrun.

should_stop()
    Cooperative cancellation, set by DaemonPool.stop. Read from inside worker threads, so
    the download functions need no extra parameter - which keeps their signatures, and
    every test stub of them, unchanged.
"""

import contextlib
import queue
import threading
import time
from concurrent.futures import Future

# A download gets this long regardless of size: connect, TLS, first byte, retries.
BASE_SECONDS = 60.0
# Plus time for its body at this floor rate. Slower than this is a stall, not a slow link:
# 50 MB, the default size cap, gets a little over four and a half minutes in total.
MIN_BYTES_PER_SECOND = 192 * 1024

_local = threading.local()


class DeadlineExceeded(Exception):
    """A download ran past its wall-clock budget. Recorded as a failure, never retried."""


class Stopped(Exception):
    """The pool was told to stop while this download was running."""


def should_stop():
    """True if the pool running this thread has been told to stop. False off-pool."""
    event = getattr(_local, "stop", None)
    return event is not None and event.is_set()


def pause(seconds):
    """Sleep up to `seconds`, waking early - and raising Stopped - if the pool is stopping."""
    event = getattr(_local, "stop", None)
    if event is None:
        time.sleep(seconds)
    elif event.wait(seconds):
        raise Stopped("stopping")


class Deadline:
    """A wall-clock budget: BASE_SECONDS, extendable once the body's size is known."""

    def __init__(self, base=None, clock=time.monotonic):
        self._clock = clock
        self._start = clock()
        self._budget = BASE_SECONDS if base is None else base

    def allow_body(self, length):
        """Grant time for a body of `length` bytes at the floor rate. Unknown length: nothing."""
        if length and length > 0:
            self._budget = max(self._budget, BASE_SECONDS + length / MIN_BYTES_PER_SECOND)

    def remaining(self):
        return self._budget - (self._clock() - self._start)

    def check(self, what="download"):
        """Raise if over budget or the pool is stopping. Cheap enough to call per chunk."""
        if should_stop():
            raise Stopped(f"{what} stopped: the run is shutting down")
        if self.remaining() <= 0:
            raise DeadlineExceeded(f"{what} exceeded its {self._budget:.0f}s deadline")


def read_capped(response, max_bytes, deadline, chunk_size):
    """The body of a streaming httpx response, checking cap and deadline on every chunk.

    Returns the bytes, or None if the body ran past `max_bytes` - the caller decides what
    an oversized file means. Content-Length, when present, extends the deadline first.
    """
    with contextlib.suppress(ValueError):
        deadline.allow_body(int(getattr(response, "headers", {}).get("content-length") or 0))
    buffer = bytearray()
    for chunk in response.iter_bytes(chunk_size):
        buffer += chunk
        if len(buffer) > max_bytes:
            return None
        deadline.check()
    return bytes(buffer)


class DaemonPool:
    """submit() / shutdown() like ThreadPoolExecutor, but with daemon workers and a stop flag.

    Futures are ordinary concurrent.futures.Future objects, so cancel(), callbacks and
    futures_wait behave exactly as before.
    """

    def __init__(self, workers, name):
        self._queue = queue.SimpleQueue()
        self._stop = threading.Event()
        self._shutdown = False
        self._threads = [threading.Thread(target=self._work, name=f"{name}_{n}", daemon=True) for n in range(workers)]
        for thread in self._threads:
            thread.start()

    def _work(self):
        _local.stop = self._stop
        while True:
            item = self._queue.get()
            if item is None:
                return
            future, fn, args = item
            if not future.set_running_or_notify_cancel():
                continue
            try:
                result = fn(*args)
            except BaseException as exc:  # noqa: BLE001 - delivered through the future
                future.set_exception(exc)
            else:
                future.set_result(result)

    def submit(self, fn, *args):
        """Queue `fn(*args)`. Never blocks."""
        if self._shutdown:
            raise RuntimeError("cannot submit to a pool that has been shut down")
        future = Future()
        self._queue.put((future, fn, args))
        return future

    def backlog(self):
        """Jobs queued and not yet picked up by a worker (approximate)."""
        return self._queue.qsize()

    def stop(self):
        """Tell running jobs to give up at their next check. Queued jobs are unaffected."""
        self._stop.set()

    def shutdown(self, wait=False, cancel_futures=True):
        """Stop accepting work; cancel what is queued; let workers exit. Never blocks unless asked."""
        self._shutdown = True
        if cancel_futures:
            while True:
                try:
                    item = self._queue.get_nowait()
                except queue.Empty:
                    break
                if item is not None:
                    item[0].cancel()
        for _ in self._threads:
            self._queue.put(None)
        if wait:
            for thread in self._threads:
                thread.join()
