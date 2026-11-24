"""Primitives that keep every wait in the download path bounded.

The rule they enforce: nothing the message walk does may wait on a download, no download
may run without a deadline, and nothing - Ctrl-C, a normal exit - may wait on a stalled
socket. Four pieces:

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

ResultPool
    The result plumbing the attachment and emote pools share, so a fix to how a finished
    download is tallied lands once for both.
"""

import contextlib
import functools
import json
import queue
import threading
import time
from collections import Counter
from concurrent.futures import Future

from alive_progress import alive_bar
from loguru import logger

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


class ResultPool:
    """What becomes of a download once it is handed to a DaemonPool, written once for every pool.

    A subclass decides what to submit (through _dispatch), what a result means (_tally) and
    what to do with a job that produced none (_unfinished). Everything that touches the
    terminal, the log or a failures file happens on the caller's thread in drain_results();
    the completion callback does bookkeeping only, because loguru and alive_progress writes
    from pool threads would garble the live bar.
    """

    _title = "Downloads"  # of the bar finish() opens when there is none to report into
    _label = "dl"  # prefix of the text written into a bar the walk owns

    def __init__(self):
        self._pool = None
        self._closed = False
        self._lock = threading.Lock()
        self._pending = {}  # Future -> job, handed to the pool and not yet resolved
        self._results = queue.SimpleQueue()
        self._failures = {}  # path -> open handle
        self._failure_count = 0
        self._bar = None
        self._bar_advance = False
        self._bar_text = True
        self.counts = Counter()
        # `submitted` means "handed to the pool" and drives its lifecycle; `seen` counts jobs
        # an earlier run had already stored, which answers "did this run find anything at all".
        self.submitted = 0
        self.seen = 0

    def _dispatch(self, job, fn, *args):
        """Run `fn(*args)` on the pool as `job`'s download."""
        future = self._pool.submit(fn, *args)
        # Registered before the callback: a job that finishes instantly invokes _on_done
        # synchronously, and it must find itself in _pending.
        with self._lock:
            self._pending[future] = job
        self.submitted += 1
        future.add_done_callback(functools.partial(self._on_done, job))

    def _on_done(self, job, future):
        """Runs on a pool thread. Bookkeeping only - no logging, no bar, no file I/O.

        The job leaves _pending last. An empty _pending is how finish() knows every result
        is already queued; leaving first would let it return with one still on its way.
        """
        try:
            error = None if future.cancelled() else future.exception()
            if future.cancelled() or error is not None:
                self._unfinished(job, error)
            else:
                self._results.put(future.result())
        finally:
            with self._lock:
                self._pending.pop(future, None)

    def _unfinished(self, job, error):
        """`job` was cancelled before it ran (`error` is None) or raised `error`. Runs on a pool thread."""

    def drain_results(self):
        """Tally everything the pool has returned since the last call. Never blocks.

        Called once per page of messages, so the counts, the failures file and the bar
        text stay current while the walk is running rather than all arriving at the end.
        """
        while True:
            try:
                result = self._results.get_nowait()
            except queue.Empty:
                return
            self._tally(result)

    def _record_failure(self, path, job, detail):
        """Append one failure to `path`, flushed immediately - a multi-day run must not buffer these."""
        self._failure_count += 1
        try:
            if path not in self._failures:
                self._failures[path] = open(path, "a+", encoding="utf-8")  # noqa: SIM115 - closed in close()
            self._failures[path].write(f"{json.dumps({**job, 'error': detail})}\n")
            self._failures[path].flush()
        except OSError as exc:
            logger.error(f"Could not write {path}: {exc}")

    def _show_progress(self):
        if self._bar is not None:
            if self._bar_advance:
                self._bar()
            if self._bar_text:
                self._bar.text = f"{self._label}: {sum(self.counts.values()):,} fetched, {len(self._pending)} in flight"

    @contextlib.contextmanager
    def report_to(self, bar, advance=False, text=True):
        """Show progress on `bar` for the duration of the block.

        The message walk owns its own bar, so this writes situational text into it
        rather than opening a second one - two live bars cannot share a terminal.
        alive_progress offers one text slot per bar, so when two pools share a walk only
        one may pass `text`. Detaching on the way out matters: a bar handle written to
        after its context has closed prints into a terminal that has moved on.
        """
        self._bar, self._bar_advance, self._bar_text = bar, advance, text
        try:
            yield
        finally:
            self._bar, self._bar_advance, self._bar_text = None, False, True

    def finish(self):
        """Wait for everything already submitted.

        Bounded, never open-ended: every download carries its own Deadline, so this is the
        queue's length times at most that. Usually it is seconds. Opens its own bar only
        when there is something to wait for and no live bar to report to. Lets
        KeyboardInterrupt out, so the caller can fall through to whatever does not wait.
        """
        self.drain_results()
        with self._lock:
            remaining = len(self._pending)
        if self._bar is not None or not remaining:
            self._wait_for_pending()
            return
        with alive_bar(total=remaining, title=self._title) as bar, self.report_to(bar, advance=True):
            self._wait_for_pending()

    def _wait_for_pending(self):
        while True:
            self.drain_results()
            with self._lock:
                # Both, because a job can leave _pending between the drain and this check.
                if not self._pending and self._results.empty():
                    return
            try:
                result = self._results.get(timeout=0.2)
            except queue.Empty:
                continue
            self._tally(result)

    def close(self):
        """Tally what has landed, shut the pool down and close the failures files. Idempotent. Never waits."""
        self._closed = True
        self.drain_results()
        if self._pool is not None:
            self._pool.stop()
            self._pool.shutdown(wait=False, cancel_futures=True)
        for handle in self._failures.values():
            with contextlib.suppress(OSError):
                handle.close()
        self._failures = {}
