# /// script
# requires-python = ">=3.12"
# dependencies = ["flask", "gunicorn", "httpx", "loguru"]
# ///
"""The HTTP side of `discord-attachment-compress --spot`. Runs on the EC2 instance only.

Never imported by the package: spot.py reads this file as text and embeds it in the
instance's user data, where gunicorn serves it over TLS with the throwaway certificate the
client generated for this run. Flask and gunicorn are installed there by uv from the inline
metadata above, so neither ever becomes a dependency of the project itself.

    POST /project   tar.gz of pyproject.toml + uv.lock + src/ -> `uv sync --frozen` (background)
    POST /jobs      {"jobs": [{"url", "sha256"}], "quality", "speed"} -> fetch each URL, keep
                    it only if its bytes hash to the expected digest, spool it, then run the
                    project's own run_compress_phase over the spool, largest first
    GET  /status    phase, timings and counts
    GET  /manifest  finished files under blobs/ (final names only - encodes stage elsewhere)
    GET  /blob/<p>  one finished file

Every request must carry the per-run secret in X-Run-Secret. gunicorn runs one worker
process (-w 1) so every request shares STATE.
"""

import contextlib
import errno
import hashlib
import hmac
import io
import json
import os
import subprocess
import tarfile
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait

import httpx
from flask import Flask, abort, jsonify, request, send_from_directory
from loguru import logger

app = Flask(__name__)
SECRET = os.environ["RUN_SECRET"].encode()
UV = "/root/.local/bin/uv"
PROJECT, STORE = "/opt/project", "/srv/attachments"
SPOOL, BLOBS = STORE + "_to_be_compressed", STORE + "/blobs"
FETCH_THREADS = 32
# Per download, retries included; one more READ_TIMEOUT at most if a read is in progress.
FETCH_TIMEOUT, READ_TIMEOUT = 30.0, 5.0
# No download finishing for this long, when each one is capped at FETCH_TIMEOUT, means
# something is wrong that waiting will not fix.
STALL_SECONDS, STALL_POLL = 120, 5.0
SPOOL_LOCK = threading.Lock()
STATE = {"phase": "idle", "t": {}, "fetch": {}, "counts": None, "error": None, "cpus": os.cpu_count()}
LOCK = threading.Lock()
synced = threading.Event()

# Runs inside the project's own locked environment, so the encode is the same code, the
# same Pillow and the same libavif as a local run - and therefore byte-identical output.
COMPRESS = """
import json
from discord_message_retriever.attachments import AttachmentSettings, largest_first, run_compress_phase
counts = run_compress_phase({store!r}, AttachmentSettings(quality={quality}, speed={speed}, max_threads=1), order=largest_first)
print("COUNTS " + json.dumps(dict(counts)))
"""


def mark(name):
    STATE["t"][name] = time.time()


def set_phase(phase):
    """Move to `phase` unless something already failed - a failure is final."""
    with LOCK:
        if STATE["phase"] != "failed":
            STATE["phase"] = phase


def fail(error):
    with LOCK:
        STATE["error"] = STATE["error"] or error
        STATE["phase"] = "failed"


def bump(key, by=1):
    with LOCK:
        STATE["fetch"][key] = STATE["fetch"].get(key, 0) + by


@app.before_request
def check_secret():
    if not hmac.compare_digest(request.headers.get("X-Run-Secret", "").encode(), SECRET):
        abort(401)


@app.get("/health")
def health():
    return jsonify(ok=True)


@app.get("/status")
def status():
    return jsonify(STATE)


@app.get("/net")
def net():
    """The network tuning as the kernel has it now, so the client can show it took."""
    settings = {}
    for key in ("ipv4/tcp_congestion_control", "core/default_qdisc", "core/rmem_max", "ipv4/tcp_rmem", "ipv4/tcp_mem"):
        try:
            with open(f"/proc/sys/net/{key}") as handle:
                settings[key.split("/")[-1]] = " ".join(handle.read().split())
        except OSError as exc:
            settings[key.split("/")[-1]] = f"unreadable ({exc.strerror})"
    try:
        shown = subprocess.run(["tc", "qdisc", "show"], capture_output=True, text=True, timeout=5).stdout
        settings["qdiscs"] = " ".join(sorted({line.split()[1] for line in shown.splitlines() if len(line.split()) > 1}))
    except (OSError, subprocess.SubprocessError) as exc:
        settings["qdiscs"] = f"unknown ({exc})"
    return jsonify(settings)


@app.get("/manifest")
def manifest():
    files = []
    for root, _, names in os.walk(BLOBS):
        for name in names:
            if not name.endswith(".part") and not name.startswith("."):
                path = os.path.join(root, name)
                files.append([os.path.relpath(path, BLOBS).replace(os.sep, "/"), os.path.getsize(path)])
    return jsonify(files=files)


@app.get("/blob/<path:name>")
def blob(name):
    return send_from_directory(BLOBS, name)


def sync_project(payload):
    try:
        mark("sync_start")
        os.makedirs(PROJECT, exist_ok=True)
        with tarfile.open(fileobj=io.BytesIO(payload), mode="r:gz") as tf:
            tf.extractall(PROJECT, filter="data")
        result = subprocess.run([UV, "sync", "--frozen", "--no-dev"], cwd=PROJECT, capture_output=True, text=True)
        if result.returncode:
            raise RuntimeError(result.stderr[-2000:])
        mark("sync_done")
        synced.set()
    except Exception as exc:  # noqa: BLE001 - reported through /status, never raised
        fail(f"sync: {exc}")
        synced.set()  # wake the pipeline so it sees the failure instead of waiting forever


@app.post("/project")
def project():
    threading.Thread(target=sync_project, args=(request.get_data(),), daemon=True).start()
    return jsonify(ok=True)


def download(client, url, deadline):
    """The body of `url`, or a short outcome string. Never runs past `deadline` by more
    than one READ_TIMEOUT; retries 429, 5xx and dropped connections while time is left."""
    attempt = 0
    while True:
        left = deadline - time.monotonic()
        if left <= 0:
            return "timeout"
        pause = min(2**attempt, 8)
        try:
            with client.stream("GET", url, timeout=httpx.Timeout(min(READ_TIMEOUT, left))) as response:
                status = response.status_code
                if status == 200:
                    chunks = []
                    for chunk in response.iter_bytes():  # no chunk size: a fixed one buffers until it fills
                        if time.monotonic() > deadline:
                            return "timeout"
                        chunks.append(chunk)
                    return b"".join(chunks)
                if status != 429 and status < 500:
                    return f"http-{status}"  # a dead or bad URL: asking again cannot fix it
                with contextlib.suppress(ValueError):
                    pause = max(pause, float(response.headers.get("retry-after", 0)))
                outcome = f"http-{status}"
        except httpx.TimeoutException:
            outcome = "timeout"
        except httpx.TransportError as exc:
            outcome = f"error-{type(exc).__name__}"
        if time.monotonic() + pause >= deadline:
            return outcome
        time.sleep(pause)
        attempt += 1


def fetch_one(client, job, stop):
    """Fetch one signed URL; spool its bytes only if they hash to the digest we were promised."""
    try:
        body = download(client, job["url"], time.monotonic() + FETCH_TIMEOUT)
        if isinstance(body, str):
            return body
        if hashlib.sha256(body).hexdigest() != job["sha256"]:
            return "digest-mismatch"
        with SPOOL_LOCK:  # after a stall the encode may already be reading the spool
            if stop.is_set():
                return "late"
            partial = os.path.join(SPOOL, job["sha256"] + ".part")
            try:
                with open(partial, "wb") as handle:
                    handle.write(body)
                os.replace(partial, os.path.join(SPOOL, job["sha256"]))
            except OSError as exc:
                with contextlib.suppress(OSError):
                    os.remove(partial)
                return "disk-full" if exc.errno == errno.ENOSPC else f"disk-error-{errno.errorcode.get(exc.errno, exc.errno)}"
        bump("bytes", len(body))
        return "ok"
    except Exception as exc:  # noqa: BLE001 - one bad URL must not end the batch
        return f"error-{type(exc).__name__}"


def abandon(stop, pending, reason):
    """Stop fetching: nothing more lands in the spool, and the unstarted rest count as `reason`."""
    with SPOOL_LOCK:
        stop.set()
    bump(reason, len(pending))


def fetch_all(jobs):
    """Fetch every job, counting each one the moment it finishes.

    If nothing finishes for STALL_SECONDS the rest are abandoned - counted as "stalled" -
    and the encode starts on what did arrive; the client's local sweep has the rest. A
    full disk ends it the same way, as "skipped-disk-full": every later write would fail.
    """
    stop = threading.Event()
    pool = ThreadPoolExecutor(FETCH_THREADS)
    try:
        with httpx.Client(timeout=READ_TIMEOUT, follow_redirects=True, limits=httpx.Limits(max_connections=FETCH_THREADS)) as client:
            pending = {pool.submit(fetch_one, client, job, stop) for job in jobs}
            last = time.monotonic()
            while pending:
                done, pending = wait(pending, timeout=STALL_POLL, return_when=FIRST_COMPLETED)
                results = [future.result() for future in done]
                for result in results:
                    bump(result)
                if "disk-full" in results:
                    abandon(stop, pending, "skipped-disk-full")
                    break
                if done:
                    last = time.monotonic()
                elif time.monotonic() - last > STALL_SECONDS:
                    abandon(stop, pending, "stalled")
                    STATE["stalled"] = True
                    break
    finally:
        pool.shutdown(wait=not stop.is_set(), cancel_futures=True)


def pipeline(body):
    try:
        set_phase("fetching")
        mark("fetch_start")
        os.makedirs(SPOOL, exist_ok=True)
        fetch_all(body["jobs"])
        mark("fetch_done")
        set_phase("waiting-for-sync")
        synced.wait()
        if STATE["phase"] == "failed":
            return
        set_phase("compressing")
        mark("compress_start")
        code = COMPRESS.format(store=STORE, quality=int(body["quality"]), speed=int(body["speed"]))
        result = subprocess.run(
            [UV, "run", "--frozen", "--no-dev", "--no-sync", "python", "-c", code], cwd=PROJECT, capture_output=True, text=True
        )
        mark("compress_done")
        STATE["log_tail"] = (result.stdout + result.stderr)[-3000:]
        lines = [line for line in result.stdout.splitlines() if line.startswith("COUNTS ")]
        STATE["counts"] = json.loads(lines[-1][len("COUNTS ") :]) if lines else None
        if result.returncode or not lines:
            raise RuntimeError(f"compress exited {result.returncode}")
        set_phase("done")
    except Exception as exc:  # noqa: BLE001 - reported through /status, never raised
        fail(f"pipeline: {exc}")
        logger.exception("pipeline")


@app.post("/jobs")
def jobs():
    body = request.get_json()
    threading.Thread(target=pipeline, args=(body,), daemon=True).start()
    return jsonify(ok=True, n=len(body["jobs"]))
