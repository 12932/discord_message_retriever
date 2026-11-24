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

import hashlib
import hmac
import io
import json
import os
import subprocess
import tarfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
from flask import Flask, abort, jsonify, request, send_from_directory
from loguru import logger

app = Flask(__name__)
SECRET = os.environ["RUN_SECRET"].encode()
UV = "/root/.local/bin/uv"
PROJECT, STORE = "/opt/project", "/srv/attachments"
SPOOL, BLOBS = STORE + "_to_be_compressed", STORE + "/blobs"
FETCH_THREADS = 32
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


def fetch_one(client, job):
    """Fetch one signed URL; spool its bytes only if they hash to the digest we were promised."""
    try:
        response = client.get(job["url"])
        if response.status_code != 200:
            return f"http-{response.status_code}"
        body = response.content
        if hashlib.sha256(body).hexdigest() != job["sha256"]:
            return "digest-mismatch"
        partial = os.path.join(SPOOL, job["sha256"] + ".part")
        with open(partial, "wb") as handle:
            handle.write(body)
        os.replace(partial, os.path.join(SPOOL, job["sha256"]))
        bump("bytes", len(body))
        return "ok"
    except Exception as exc:  # noqa: BLE001 - one bad URL must not end the batch
        return f"error-{type(exc).__name__}"


def pipeline(body):
    try:
        set_phase("fetching")
        mark("fetch_start")
        os.makedirs(SPOOL, exist_ok=True)
        with httpx.Client(timeout=60, follow_redirects=True) as client, ThreadPoolExecutor(FETCH_THREADS) as pool:
            for result in pool.map(lambda job: fetch_one(client, job), body["jobs"]):
                bump(result)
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
