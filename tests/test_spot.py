"""`discord-attachment-compress --spot`: everything that can be tested without AWS.

The launch itself needs a real account, so it is not exercised here. What is: which spool
entries are handed to the instance and which stay local, the guard on every file the
instance sends back, the pinned TLS that makes a launched instance the only server the
client will talk to, and the boot payload staying inside EC2's limits.
"""

import http.server
import io
import json
import ssl
import tarfile
import threading
import time

import httpx
import pytest

from discord_message_retriever import attachments, spot

from .conftest import digest_for, make_image_bytes

FUTURE = int(time.time()) + 86400
PAST = int(time.time()) - 60


def signed(name, expires):
    return f"https://cdn.discordapp.com/attachments/1/2/{name}?ex={expires:x}&is=0&hm=abc&"


def write_store(tmp_path, entries):
    """A store whose spool and index hold `entries`: (attachment_id, payload, spooled)."""
    outdir = tmp_path / "attachments"
    spool = tmp_path / "attachments_to_be_compressed"
    spool.mkdir(parents=True)
    with open(attachments.index_path(str(outdir)), "w", encoding="utf-8") as index:
        for attachment_id, payload, spooled in entries:
            if spooled:
                (spool / digest_for(payload)).write_bytes(payload)
            index.write(
                json.dumps(
                    {
                        "message_id": "9",
                        "attachment_id": attachment_id,
                        "sha256": digest_for(payload),
                        "source_ext": ".png",
                        "bytes": len(payload),
                    }
                )
                + "\n"
            )
    return str(outdir)


def write_log(tmp_path, attachment_lists):
    path = tmp_path / "log.jsonl"
    with open(path, "w", encoding="utf-8") as log:
        for n, attachment_list in enumerate(attachment_lists):
            log.write(json.dumps({"id": str(100 + n), "channel_id": "1", "content": "x", "attachments": attachment_list}) + "\n")
        log.write(json.dumps({"id": "999", "channel_id": "1", "content": "no attachments here"}) + "\n")
        log.write("{not json\n")
    return str(path)


# --- which spool entries go to the instance --------------------------------------------


def test_build_jobs_sends_only_spooled_images_with_live_urls(tmp_path):
    image, video_frame, stale, done = (make_image_bytes(size=(8 + i, 8)) for i in range(4))
    outdir = write_store(tmp_path, [("a1", image, True), ("a2", video_frame, True), ("a3", stale, True), ("a4", done, False)])
    log = write_log(
        tmp_path,
        [
            [{"id": "a1", "filename": "p.png", "content_type": "image/png", "size": len(image), "url": signed("p.png", FUTURE)}],
            [{"id": "a2", "filename": "c.mp4", "content_type": "video/mp4", "url": signed("c.mp4", FUTURE)}],
            [{"id": "a3", "filename": "s.png", "content_type": "image/png", "url": signed("s.png", PAST)}],
            [{"id": "a4", "filename": "d.png", "content_type": "image/png", "url": signed("d.png", FUTURE)}],
        ],
    )

    jobs, skipped = spot.build_jobs(outdir, [log])

    assert jobs == [{"sha256": digest_for(image), "url": signed("p.png", FUTURE), "bytes": len(image)}]
    # The video's spool entry is a frame from the local ffmpeg; the stale URL would fail.
    assert skipped == {"video": 1, "other": 0, "expired": 1, "not-in-log": 0}


def test_build_jobs_counts_spooled_digests_the_log_does_not_mention(tmp_path):
    orphan = make_image_bytes()
    outdir = write_store(tmp_path, [("a1", orphan, True)])
    jobs, skipped = spot.build_jobs(outdir, [write_log(tmp_path, [])])
    assert jobs == []
    assert skipped["not-in-log"] == 1


def test_build_jobs_finds_a_forwarded_image(tmp_path):
    """A forward's own attachment list is empty; the image and its URL sit in a snapshot."""
    image = make_image_bytes()
    outdir = write_store(tmp_path, [("a1", image, True)])
    attachment = {"id": "a1", "filename": "p.png", "content_type": "image/png", "size": len(image), "url": signed("p.png", FUTURE)}
    forward = {"id": "100", "channel_id": "1", "attachments": [], "message_snapshots": [{"message": {"attachments": [attachment]}}]}
    log = tmp_path / "log.jsonl"
    log.write_text(json.dumps(forward) + "\n")

    jobs, skipped = spot.build_jobs(outdir, [str(log)])

    assert jobs == [{"sha256": digest_for(image), "url": signed("p.png", FUTURE), "bytes": len(image)}]
    assert skipped["not-in-log"] == 0


def test_build_jobs_counts_each_image_once_across_messages_and_logs(tmp_path):
    clip, picture = make_image_bytes(size=(8, 8)), make_image_bytes(size=(9, 8))
    outdir = write_store(tmp_path, [("v1", clip, True), ("p1", picture, True)])
    video = {"id": "v1", "filename": "c.mp4", "content_type": "video/mp4", "url": signed("c.mp4", FUTURE)}
    stale = {"id": "p1", "filename": "p.png", "content_type": "image/png", "url": signed("p.png", PAST)}
    live = dict(stale, url=signed("p.png", FUTURE))
    log = write_log(tmp_path, [[video], [video], [stale], [live]])

    # The same log twice, as when it is passed both as the top-up's input and its output.
    jobs, skipped = spot.build_jobs(outdir, [log, log])

    # A stale URL in one message does not count against an image another message carries live.
    assert [job["url"] for job in jobs] == [live["url"]]
    assert skipped == {"video": 1, "other": 0, "expired": 0, "not-in-log": 0}


def test_build_jobs_refreshes_expired_urls_through_discord(tmp_path):
    fixed, gone, also_live = (make_image_bytes(size=(8 + i, 8)) for i in range(3))
    outdir = write_store(tmp_path, [("f1", fixed, True), ("g1", gone, True), ("l1", also_live, True)])
    stale = {"content_type": "image/png", "filename": "x.png"}
    log = write_log(
        tmp_path,
        [
            [dict(stale, id="f1", size=len(fixed), url=signed("f.png", PAST))],
            [dict(stale, id="g1", url=signed("g.png", PAST))],
            [dict(stale, id="l1", url=signed("l.png", PAST))],
            [dict(stale, id="l1", url=signed("l.png", FUTURE))],  # live elsewhere: no call needed
        ],
    )
    asked = []

    def fetch_message(channel_id, message_id):
        asked.append((channel_id, message_id))
        if message_id == "100":  # the first message: still there, freshly signed
            return {"id": "100", "attachments": [{"id": "f1", "url": signed("f.png", FUTURE)}]}
        return None  # deleted

    jobs, skipped = spot.build_jobs(outdir, [log], fetch_message=fetch_message)

    assert sorted(job["url"] for job in jobs) == sorted([signed("f.png", FUTURE), signed("l.png", FUTURE)])
    assert {"sha256": digest_for(fixed), "url": signed("f.png", FUTURE), "bytes": len(fixed)} in jobs
    assert asked == [("1", "100"), ("1", "101")]
    assert skipped == {"video": 0, "other": 0, "expired": 1, "not-in-log": 0}


# --- progress -------------------------------------------------------------------------


def test_fetched_counts_every_outcome_but_not_bytes():
    assert spot.fetched({"fetch": {"ok": 5, "http-404": 2, "digest-mismatch": 1, "bytes": 123456}}) == 8
    assert spot.fetched({"fetch": {}}) == 0


def test_polled_bar_turns_absolute_counts_into_increments(monkeypatch):
    steps = []

    class FakeBar:
        def __init__(self, total, title):
            self.title = title

        def __enter__(self):
            return lambda n: steps.append((self.title, n))

        def __exit__(self, *_exc):
            steps.append((self.title, "closed"))

    monkeypatch.setattr(spot, "alive_bar", FakeBar)
    with spot.PolledBar() as progress:
        progress.to(3)  # no bar open yet: ignored
        progress.open(10, "fetch")
        progress.to(4)
        progress.to(4)  # unchanged: no increment
        progress.to(9)
        progress.open(7, "encode")  # closes the fetch bar first
        progress.to(2)
    assert steps == [("fetch", 4), ("fetch", 5), ("fetch", "closed"), ("encode", 2), ("encode", "closed")]


# --- termination ----------------------------------------------------------------------


class FakeEC2:
    def __init__(self, states):
        self.states, self.terminated = list(states), []

    def terminate_instances(self, InstanceIds):
        self.terminated += InstanceIds

    def describe_instances(self, InstanceIds):
        state = self.states.pop(0) if len(self.states) > 1 else self.states[0]
        return {"Reservations": [{"Instances": [{"State": {"Name": state}}]}]}


def test_terminate_reports_progress_until_the_instance_is_gone(monkeypatch):
    clock = iter(range(0, 1000, 5))  # every time.time() call moves 5 s on
    monkeypatch.setattr(spot.time, "time", lambda: next(clock))
    monkeypatch.setattr(spot.time, "sleep", lambda _s: None)
    messages = []
    handler = spot.logger.add(lambda m: messages.append(m.record["message"]), level="INFO")
    try:
        ec2 = FakeEC2(["shutting-down"] * 6 + ["terminated"])
        spot.terminate(ec2, "i-123", report_every=10)
    finally:
        spot.logger.remove(handler)

    assert ec2.terminated == ["i-123"]
    assert messages[0] == "Spot: terminating i-123..."
    assert any(m.startswith("Spot: still terminating i-123 (shutting-down,") for m in messages)
    assert messages[-1].startswith("Spot: i-123 terminated after")


def test_terminate_gives_up_waiting_without_raising(monkeypatch):
    clock = iter(range(0, 10000, 50))
    monkeypatch.setattr(spot.time, "time", lambda: next(clock))
    monkeypatch.setattr(spot.time, "sleep", lambda _s: None)
    spot.terminate(FakeEC2(["shutting-down"]), "i-123", timeout=600)  # returns; the instance finishes alone


def test_build_jobs_sends_a_duplicate_digest_once(tmp_path):
    image = make_image_bytes()
    outdir = write_store(tmp_path, [("a1", image, True), ("a2", image, False)])
    entry = {"filename": "p.png", "content_type": "image/png", "url": signed("p.png", FUTURE)}
    log = write_log(tmp_path, [[{"id": "a1", **entry}], [{"id": "a2", **entry}]])
    jobs, _ = spot.build_jobs(outdir, [log])
    assert len(jobs) == 1


def test_url_expiry_reads_the_signed_hex_timestamp():
    assert spot.url_expiry(signed("x.png", 0x6B051A19)) == 0x6B051A19
    assert spot.url_expiry("https://cdn.discordapp.com/attachments/1/2/x.png") is None
    assert spot.url_expiry("https://cdn.discordapp.com/x.png?ex=zz") is None


# --- what the instance is allowed to put in the store ---------------------------------

AVIF = b"\x00\x00\x00\x1cftypavif" + b"\x00" * 32


def test_merge_blob_stores_an_expected_result_atomically_and_never_replaces(tmp_path):
    outdir = str(tmp_path / "attachments")
    digest = "ab" + "0" * 62
    assert spot.merge_blob(f"ab/{digest}.avif", AVIF, outdir, {digest}) is True
    target = tmp_path / "attachments" / attachments.BLOB_DIR / "ab" / f"{digest}.avif"
    assert target.read_bytes() == AVIF
    assert spot.merge_blob(f"ab/{digest}.avif", AVIF + b"different", outdir, {digest}) is False
    assert target.read_bytes() == AVIF


def test_merge_blob_accepts_a_kept_original(tmp_path):
    digest = "cd" + "1" * 62
    assert spot.merge_blob(f"cd/{digest}.png", b"\x89PNG...", str(tmp_path), {digest}) is True


@pytest.mark.parametrize(
    "rel",
    [
        "../../evil.avif",
        "ab/../../" + "ab" + "0" * 62 + ".avif",
        "zz/" + "ab" + "0" * 62 + ".avif",  # prefix does not match the digest
        "ab/" + "ab" + "f" * 62 + ".avif",  # a digest we never asked for
        "ab/" + "ab" + "0" * 62,  # no extension
        "ab/" + "AB" + "0" * 62 + ".avif",  # not the store's lowercase hex
        "ab/" + "ab" + "0" * 62 + ".avif/x",
    ],
)
def test_merge_blob_refuses_anything_outside_the_store_layout(tmp_path, rel):
    with pytest.raises(ValueError):
        spot.merge_blob(rel, AVIF, str(tmp_path), {"ab" + "0" * 62})
    assert not list(tmp_path.rglob("*.avif"))


def test_merge_blob_refuses_an_avif_name_on_non_avif_bytes(tmp_path):
    digest = "ab" + "0" * 62
    with pytest.raises(ValueError):
        spot.merge_blob(f"ab/{digest}.avif", b"<html>oops</html>", str(tmp_path), {digest})


# --- trust ----------------------------------------------------------------------------


@pytest.fixture
def https_worker(tmp_path):
    """A local HTTPS server presenting a fresh spot identity and checking the run secret."""
    pytest.importorskip("cryptography")
    cert_pem, key_pem = spot.make_tls_identity()
    (tmp_path / "cert.pem").write_text(cert_pem)
    (tmp_path / "key.pem").write_text(key_pem)
    secret = "s3cret"

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            ok = self.headers.get("X-Run-Secret") == secret
            self.send_response(200 if ok else 401)
            self.end_headers()
            self.wfile.write(b'{"ok": true}' if ok else b"")

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(tmp_path / "cert.pem", tmp_path / "key.pem")
    server.socket = context.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"127.0.0.1:{server.server_address[1]}", cert_pem, secret
    server.shutdown()


def test_pinned_client_reaches_the_worker_it_launched(https_worker):
    address, cert_pem, secret = https_worker
    worker = spot.Worker(address, cert_pem, secret)
    try:
        assert worker.request("GET", "/health").json() == {"ok": True}
    finally:
        worker.close()


def test_pinned_client_refuses_any_other_certificate(https_worker):
    address, _, secret = https_worker
    impostor_pem, _ = spot.make_tls_identity()
    worker = spot.Worker(address, impostor_pem, secret)
    try:
        with pytest.raises(httpx.ConnectError):
            worker.request("GET", "/health", attempts=1)
    finally:
        worker.close()


def test_worker_rejects_a_request_without_the_run_secret(https_worker):
    address, cert_pem, _ = https_worker
    worker = spot.Worker(address, cert_pem, "wrong")
    try:
        with pytest.raises(httpx.HTTPStatusError):
            worker.request("GET", "/health")
    finally:
        worker.close()


# --- what gets shipped ----------------------------------------------------------------


def test_user_data_embeds_the_worker_and_fits_ec2s_limit():
    pytest.importorskip("cryptography")
    cert_pem, key_pem = spot.make_tls_identity()
    script = spot.render_user_data(cert_pem, key_pem, "the-secret")
    assert len(script.encode()) < spot.USER_DATA_LIMIT
    assert script.startswith("#!/bin/bash")
    assert "RUN_SECRET='the-secret'" in script
    assert "def pipeline(" in script and cert_pem in script
    assert f"shutdown -h +{spot.FAILSAFE_MINUTES}" in script


def test_user_data_runs_the_worker_as_a_service_that_ignores_sigterm():
    pytest.importorskip("cryptography")
    cert_pem, key_pem = spot.make_tls_identity()
    script = spot.render_user_data(cert_pem, key_pem, "the-secret")
    assert "systemctl start spot-worker.service" in script
    assert "trap '' TERM; exec /root/.local/bin/uv run" in script
    assert "-c gunicorn.conf.py" in script and "signal.SIG_IGN" in script
    # Never SendSIGKILL=no: a finite stop timeout keeps the failsafe poweroff able to finish.
    assert "TimeoutStopSec=30" in script and "SendSIGKILL=no" not in script
    # The secret stays out of the world-readable unit file.
    unit = script.split("spot-worker.service <<'UNIT_EOF'")[1].split("UNIT_EOF")[0]
    assert "the-secret" not in unit


def test_network_tuning_is_applied_before_the_worker_starts():
    pytest.importorskip("cryptography")
    cert_pem, key_pem = spot.make_tls_identity()
    script = spot.render_user_data(cert_pem, key_pem, "the-secret")
    tuning = script.index("/etc/sysctl.d/99-network.conf")
    assert tuning < script.index("systemctl start spot-worker.service")
    assert spot.NETWORK_SYSCTLS in script
    assert script.index("sysctl --system") < script.index("tc qdisc replace"), "fq must be the default before queues are rebuilt"


def test_network_tuning_values_are_ones_the_kernel_accepts():
    settings = dict(line.split(" = ") for line in spot.NETWORK_SYSCTLS.strip().splitlines())
    assert settings["net.ipv4.tcp_congestion_control"] == "bbr"
    assert settings["net.core.default_qdisc"] == "fq"
    int_max = 2**31 - 1  # every per-socket buffer limit is an int; anything larger is refused
    assert int(settings["net.core.rmem_max"]) == int(settings["net.core.wmem_max"]) == int_max
    for key in ("net.ipv4.tcp_rmem", "net.ipv4.tcp_wmem"):
        low, default, high = map(int, settings[key].split())
        assert low <= default <= high <= int_max
    pressure = list(map(int, settings["net.ipv4.tcp_mem"].split()))
    assert pressure == sorted(pressure)
    assert pressure[-1] * 4096 == 10 * 1024**3, "all TCP buffers together: 10 GiB"


def test_the_boot_script_is_valid_bash():
    import shutil
    import subprocess

    bash = shutil.which("bash")
    if not bash:
        pytest.skip("no bash here")
    pytest.importorskip("cryptography")
    cert_pem, key_pem = spot.make_tls_identity()
    script = spot.render_user_data(cert_pem, key_pem, "the-secret")
    result = subprocess.run([bash, "-n"], input=script, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


def test_project_payload_is_what_uv_sync_frozen_needs():
    with tarfile.open(fileobj=io.BytesIO(spot.project_payload()), mode="r:gz") as tar:
        names = set(tar.getnames())
    assert {"pyproject.toml", "uv.lock", "README.md", "src/discord_message_retriever/attachments.py"} <= names
    assert not any("__pycache__" in name for name in names)


# --- encode order ---------------------------------------------------------------------


def test_largest_first_orders_by_pixel_count_not_file_size(tmp_path):
    small_but_heavy = tmp_path / "a"
    small_but_heavy.write_bytes(make_image_bytes(size=(400, 300), fmt="JPEG"))
    large_but_light = tmp_path / "b"
    large_but_light.write_bytes(make_image_bytes(size=(100, 100)) + b"\x00" * 200_000)  # padded PNG
    unreadable = tmp_path / "c"
    unreadable.write_bytes(b"x" * 10)
    order = attachments.largest_first([str(large_but_light), str(unreadable), str(small_but_heavy)])
    assert order == [str(small_but_heavy), str(large_but_light), str(unreadable)]


def test_run_compress_phase_hands_out_work_in_the_given_order(tmp_path, monkeypatch, threaded_pool):
    outdir = str(tmp_path / "attachments")
    spool = tmp_path / "attachments_to_be_compressed"
    spool.mkdir()
    for size in ((10, 10), (40, 40), (20, 20), (30, 30)):
        payload = make_image_bytes(size=size)
        (spool / digest_for(payload)).write_bytes(payload)
    seen = []

    def record(args):
        seen.append(args[0])
        return args[0], attachments.STATUS_OK, ""

    monkeypatch.setattr(attachments, "_compress_worker", record)
    attachments.run_compress_phase(outdir, attachments.AttachmentSettings(workers=1), order=attachments.largest_first)
    assert len(seen) == 4
    assert seen == attachments.largest_first(seen)


# --- best effort -----------------------------------------------------------------------


class _Args:
    spot = "c8a.large"
    spot_max_price = "1.5"
    spot_env = "unused"


def test_run_best_effort_does_nothing_without_the_flag(monkeypatch):
    monkeypatch.setattr(spot, "run_spot", lambda *a, **k: pytest.fail("must not launch"))
    args = _Args()
    args.spot = None
    assert spot.run_best_effort("x", None, args, []) is None


def test_a_real_run_sends_the_work_instead_of_only_testing_the_shutdown(monkeypatch):
    """terminate_when_ready is a shutdown drill: launch, wait for the worker, terminate. It
    once defaulted to on, so every real --spot run paid for an instance that did nothing
    and then left the whole spool to the slow local sweep."""
    import inspect

    assert inspect.signature(spot.run_spot).parameters["terminate_when_ready"].default is False
    seen = {}
    monkeypatch.setattr(spot, "run_spot", lambda *a, **k: seen.update(k))
    spot.run_best_effort("x", None, _Args(), [])
    assert not seen.get("terminate_when_ready", False)


def test_run_best_effort_swallows_failures_so_the_local_sweep_runs(monkeypatch):
    def broken(*a, **k):
        raise RuntimeError("boom")

    monkeypatch.setattr(spot, "run_spot", broken)
    assert spot.run_best_effort("x", None, _Args(), []) is None


def test_run_best_effort_still_lets_ctrl_c_through(monkeypatch):
    def interrupted(*a, **k):
        raise KeyboardInterrupt

    monkeypatch.setattr(spot, "run_spot", interrupted)
    with pytest.raises(KeyboardInterrupt):
        spot.run_best_effort("x", None, _Args(), [])


def test_project_payload_never_ships_a_secret(tmp_path):
    root = tmp_path / "checkout"
    (root / "src" / "pkg").mkdir(parents=True)
    for name in ("pyproject.toml", "uv.lock", "README.md"):
        (root / name).write_text("x")
    (root / "src" / "pkg" / "mod.py").write_text("x")
    for secret in (root / ".env", root / "src" / ".env", root / "src" / "pkg" / ".env.local", root / "src" / "pkg" / "prod.env"):
        secret.write_text("AWS_SECRET_ACCESS_KEY=do-not-ship")
    with tarfile.open(fileobj=io.BytesIO(spot.project_payload(root)), mode="r:gz") as tar:
        names = tar.getnames()
        assert "src/pkg/mod.py" in names
        assert not any("env" in name.rsplit("/", 1)[-1] for name in names), names
        assert not any(b"do-not-ship" in tar.extractfile(m).read() for m in tar.getmembers() if m.isfile())


def test_credentials_default_to_the_projects_own_env_file():
    assert spot.DEFAULT_ENV_FILE == spot.PROJECT_ROOT / ".env"
    assert (spot.PROJECT_ROOT / "pyproject.toml").is_file()


def test_the_disk_is_sized_to_the_images_the_run_downloads():
    """An 8 GB disk filled after ~2,500 images; every later write was an OSError."""
    gib = 1024**3
    jobs = [{"bytes": 10 * gib}, {"bytes": 20 * gib}, {"bytes": None}]
    assert spot.disk_for(jobs) == spot.BASE_DISK_GIB + 45
    assert spot.disk_for([]) == spot.BASE_DISK_GIB


def test_our_sysctl_file_sorts_after_debians_defaults():
    """sysctl --system applies files in name order; 50-default.conf sets fq_codel."""
    pytest.importorskip("cryptography")
    cert_pem, key_pem = spot.make_tls_identity()
    script = spot.render_user_data(cert_pem, key_pem, "the-secret")
    name = script.split("/etc/sysctl.d/")[1].split(" ")[0]
    assert name > "50-default.conf"


def test_a_wait_without_a_bar_says_what_it_waits_on_every_few_seconds(monkeypatch, captured_logs):
    clock = [1000.0]
    monkeypatch.setattr(spot.time, "time", lambda: clock[0])
    report = spot.Reporter()
    for _ in range(12):
        clock[0] += 1
        report("waiting for the worker")
    said = [line.strip() for line in captured_logs if "waiting for the worker" in line]
    assert said == ["Spot: waiting for the worker (5s)", "Spot: waiting for the worker (10s)"]
