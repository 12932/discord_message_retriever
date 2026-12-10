"""Compress the spool on an EC2 Spot instance instead of locally: `discord-attachment-compress --spot`.

Encoding is the slow half of an attachment run - effort 8 AVIF costs about nine core-seconds
an image - and it is embarrassingly parallel. So this rents one many-core Spot machine for
a few minutes, has it do the encoding, and streams the results back into the store.

Nothing is uploaded from the spool. Every image in it was downloaded from a signed CDN URL
that is still valid for about a day, so the instance is handed those URLs instead, along
with the SHA256 each one must hash to: a URL that now serves different bytes (or nothing)
is simply left for the local pass. The URLs come from the log the run wrote, matched to
spool digests through the index (`<store>.index.jsonl`, attachment id -> digest).

The instance runs this project's own run_compress_phase from the same uv.lock, so its
output is byte-identical to a local encode, and its results drop into `blobs/` under the
names a local run would have given them. Merging therefore needs no bookkeeping at all:
the ordinary local sweep that follows sees each blob already present, clears its spool
entry, and encodes whatever the instance did not cover - video frames (keyed by the local
ffmpeg build, so they stay local), expired URLs, anything that failed.

Trust, in both directions, is per run and needs no infrastructure:
  - the client generates a throwaway TLS key and self-signed certificate and passes them,
    with a random secret, in the instance's user data. It then trusts that certificate
    and nothing else (as the only root, with the hostname checked via SNI), so it is
    talking to exactly the instance it launched; and the instance answers nothing that
    lacks the secret.
  - the instance gets no IAM role and no Discord token: signed URLs need neither.
  - AWS access comes from a key that can do nothing but assume a role that can only launch
    and terminate tagged instances of a few types from Debian's images. The key lives in
    the project's own `.env` (gitignored, and never packed into the instance payload); see README.

boto3 and cryptography are needed only here, so they are an optional extra:
`uv sync --extra spot`.
"""

import datetime as dt
import io
import json
import math
import os
import re
import secrets
import ssl
import tarfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from importlib import resources
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import httpx
from alive_progress import alive_bar
from loguru import logger

from . import attachments, envfile, logfile

# The checkout this module runs from: what gets shipped to the instance, and where its .env lives.
PROJECT_ROOT = envfile.PROJECT_ROOT
DEFAULT_ENV_FILE = envfile.ENV_FILE
DEFAULT_REGION = "us-west-2"
DEFAULT_INSTANCE_TYPE = "c8a.16xlarge"
DEFAULT_MAX_PRICE = "1.5"
DEBIAN_ACCOUNT = "136693071363"  # the Debian cloud team's AWS account, which publishes the official AMIs
TAG = {"Key": "purpose", "Value": "spot-compress"}
SNI = "worker.internal"
USER_DATA_LIMIT = 16 * 1024
# An instance that outlives its client - laptop asleep, network gone - powers itself off,
# which terminates it, after this long no matter what.
FAILSAFE_MINUTES = 60
# The client gives up (and terminates the instance) this long after launch, short of the failsafe.
RUN_DEADLINE_SECONDS = (FAILSAFE_MINUTES - 5) * 60
# A URL must stay valid at least this long to be worth handing to the instance.
URL_MARGIN_SECONDS = 3600
POLL_SECONDS = 2
# The instance holds every image it downloads plus what it encodes, on one gp3 volume. Base
# covers Debian, uv, Python and the project environment; the rest is sized to the run (the
# spooled originals, plus half again for the AVIFs and slack). gp3's default 125 MB/s would
# cap a 30 Gbps download at a fraction of that, so the volume gets gp3's maximum speed.
BASE_DISK_GIB = 16
DISK_IOPS, DISK_THROUGHPUT_MBPS = 16000, 1000
# How often a wait with no progress bar says what it is still waiting on.
REPORT_SECONDS = 5
PULL_THREADS = 12
# What a manifest entry must look like before it is allowed anywhere near the store.
BLOB_NAME = re.compile(r"^([0-9a-f]{2})/([0-9a-f]{64})(\.[a-z0-9]{1,10})$")


# --- jobs -----------------------------------------------------------------------------


def url_expiry(url):
    """When a signed Discord CDN URL stops working (epoch seconds), or None if unsigned."""
    expires = parse_qs(urlparse(url).query).get("ex")
    try:
        return int(expires[0], 16) if expires else None
    except ValueError:
        return None


def build_jobs(outdir, log_paths, now=None, fetch_message=None):
    """Pair every spooled image digest with a still-valid signed URL that should reproduce it.

    Returns (jobs, skipped): jobs are {"sha256", "url", "bytes"} dicts, one per digest;
    skipped counts why the rest stay local. Videos always do - their spool entry is a frame
    from the local ffmpeg, which a remote ffmpeg could hash differently.

    With `fetch_message(channel_id, message_id)` - the retriever's get_message - an image
    whose every logged URL has expired is refetched from Discord, which signs its
    attachments afresh on every fetch. One API call per image, made here on the caller's
    thread through the retriever's paced session, before anything is launched.
    """
    now = time.time() if now is None else now
    spooled = {os.path.basename(path) for path in attachments.spooled_files(outdir)}
    digest_of_attachment = {}
    for record in attachments.iter_index(outdir):
        if record.get("sha256") in spooled:
            digest_of_attachment[str(record["attachment_id"])] = record["sha256"]

    # Skips are tallied per digest, not per message: the same image can appear in many
    # messages and in several logs, and must be counted (and offered a live URL) once.
    jobs, skip_reason, stale = {}, {}, {}
    for log_path in log_paths:
        for raw in logfile.iter_lines(log_path):
            # Cheap prefilter: most lines carry no attachments, and parsing a 500 MB
            # log line by line just to find that out costs most of a minute.
            if b'"attachments"' not in raw:
                continue
            try:
                message = json.loads(raw)
            except ValueError:
                continue
            for attachment in attachments.message_attachments(message):
                digest = digest_of_attachment.get(str(attachment.get("id")))
                if not digest or digest in jobs:
                    continue
                kind = attachments.classify(attachment)
                if kind != "image":
                    skip_reason[digest] = "video" if kind == "video" else "other"
                    continue
                url = attachment.get("url") or ""
                expiry = url_expiry(url)
                if expiry is None or expiry < now + URL_MARGIN_SECONDS:
                    # Another message may still carry a live URL for the same image.
                    skip_reason.setdefault(digest, "expired")
                    stale.setdefault(
                        digest,
                        {
                            "message_id": str(message.get("id")),
                            "channel_id": message.get("channel_id"),
                            "attachment_id": str(attachment.get("id")),
                            "filename": attachment.get("filename"),
                            "url": url,
                            "bytes": attachment.get("size"),
                        },
                    )
                    continue
                jobs[digest] = {"sha256": digest, "url": url, "bytes": attachment.get("size")}
                skip_reason.pop(digest, None)
    if fetch_message:
        for digest, job in refresh_stale(stale, skip_reason, fetch_message, now):
            jobs[digest] = job
            skip_reason.pop(digest)
    skipped = {"video": 0, "other": 0, "expired": 0}
    for reason in skip_reason.values():
        skipped[reason] += 1
    skipped["not-in-log"] = len(spooled) - len(jobs) - len(skip_reason)
    return list(jobs.values()), skipped


def refresh_stale(stale, skip_reason, fetch_message, now):
    """Yield (digest, job) for each expired image Discord hands a live URL for again.

    Only digests still marked expired are asked about - one that also turned up live in
    another message, or as a video, needs no call. A refreshed URL is checked like a
    logged one: it must outlive the margin, and the instance still verifies the digest.
    """
    todo = [(digest, stale[digest]) for digest, reason in skip_reason.items() if reason == "expired"]
    if not todo:
        return
    logger.info(f"Spot: asking Discord for fresh URLs for {len(todo)} expired image(s)")
    refreshed = 0
    with alive_bar(total=len(todo), title="Refreshing URLs") as bar:
        for digest, job in todo:
            fresh = attachments.refresh_job_url(job, fetch_message)
            bar()
            expiry = url_expiry(fresh["url"]) if fresh else None
            if expiry is not None and expiry >= now + URL_MARGIN_SECONDS:
                refreshed += 1
                yield digest, {"sha256": digest, "url": fresh["url"], "bytes": job["bytes"]}
    logger.info(f"Spot: refreshed {refreshed}/{len(todo)} expired URL(s); the rest stay local")


# --- trust ----------------------------------------------------------------------------


def make_tls_identity():
    """A throwaway key and self-signed certificate for this run only. Returns (cert_pem, key_pem)."""
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, SNI)])
    now = dt.datetime.now(dt.UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - dt.timedelta(minutes=5))
        .not_valid_after(now + dt.timedelta(days=1))
        .add_extension(x509.SubjectAlternativeName([x509.DNSName(SNI)]), critical=False)
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .sign(key, hashes.SHA256())
    )
    cert_pem = cert.public_bytes(serialization.Encoding.PEM).decode()
    key_pem = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()).decode()
    return cert_pem, key_pem


def pinned_context(cert_pem):
    """An SSL context that trusts exactly `cert_pem` - no system roots - and checks the hostname."""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)  # CERT_REQUIRED + check_hostname by default
    context.load_verify_locations(cadata=cert_pem)
    return context


# Network tuning for the instance's downloads. Written as 99-network.conf: sysctl --system
# applies files in name order, and Debian's 50-default.conf sets default_qdisc=fq_codel. A single socket's buffer is an int in the
# kernel, so 2 GiB - 1 is the most one connection can have; the 10 GiB goes on tcp_mem, the
# total every TCP buffer together may use (in 4 KiB pages: 5, 7.5 and 10 GiB - the points
# where the kernel starts reclaiming, and the hard cap). c8a.16xlarge has 128 GiB of RAM.
NETWORK_SYSCTLS = """\
net.core.default_qdisc = fq
net.ipv4.tcp_congestion_control = bbr
net.core.rmem_max = 2147483647
net.core.wmem_max = 2147483647
net.ipv4.tcp_rmem = 4096 131072 2147483647
net.ipv4.tcp_wmem = 4096 65536 2147483647
net.ipv4.tcp_mem = 1310720 1966080 2621440
"""


def render_user_data(cert_pem, key_pem, secret):
    """The instance's boot script: install uv, start the worker under gunicorn over TLS.

    The worker runs as the `spot-worker` systemd service, which ignores SIGTERM: the shell
    wrapper sets it to SIG_IGN (inherited through exec by uv and everything it starts), and
    gunicorn.conf.py puts it back to SIG_IGN after gunicorn installs its own handlers in the
    arbiter and the worker. The encode subprocesses inherit that from the worker. Stopping
    still works: systemd falls back to SIGKILL after TimeoutStopSec, so the failsafe
    poweroff and `systemctl stop` are delayed by at most that long, never blocked.
    """
    worker = resources.files(__package__).joinpath("spot_worker.py").read_text(encoding="utf-8")
    script = f"""#!/bin/bash
shutdown -h +{FAILSAFE_MINUTES} >/dev/null 2>&1 &
cat > /etc/sysctl.d/99-network.conf <<'SYSCTL_EOF'
{NETWORK_SYSCTLS}SYSCTL_EOF
modprobe tcp_bbr 2>/dev/null
sysctl --system >/dev/null 2>&1
# default_qdisc only reaches queues created from now on; rebuilding the root mq recreates
# each NIC queue's child qdisc, so they come back as fq.
for dev in $(ls /sys/class/net); do [ "$dev" = lo ] || tc qdisc replace dev "$dev" root mq 2>/dev/null; done
export HOME=/root
mkdir -p /opt/worker && cd /opt/worker
cat > cert.pem <<'PEM_EOF'
{cert_pem}PEM_EOF
cat > key.pem <<'PEM_EOF'
{key_pem}PEM_EOF
cat > app.py <<'PY_EOF'
{worker}PY_EOF
cat > gunicorn.conf.py <<'PY_EOF'
import signal


def when_ready(server):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)


def post_worker_init(worker):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
PY_EOF
umask 077
echo "RUN_SECRET='{secret}'" > run.env
umask 022
cat > /etc/systemd/system/spot-worker.service <<'UNIT_EOF'
[Unit]
Description=spot-compress worker (ignores SIGTERM)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/opt/worker
Environment=HOME=/root
EnvironmentFile=/opt/worker/run.env
ExecStart=/bin/sh -c "trap '' TERM; exec /root/.local/bin/uv run --with flask --with gunicorn --with httpx --with loguru \\
  gunicorn -c gunicorn.conf.py --certfile cert.pem --keyfile key.pem -b 0.0.0.0:443 -w 1 -k gthread --threads 32 \\
  --timeout 600 --keep-alive 75 app:app"
KillSignal=SIGTERM
TimeoutStopSec=30
StandardOutput=append:/var/log/spot-worker.log
StandardError=append:/var/log/spot-worker.log
UNIT_EOF
curl -LsSf https://astral.sh/uv/install.sh | sh >/dev/null 2>&1
/root/.local/bin/uv python install 3.14 >/dev/null 2>&1 &
systemctl daemon-reload
systemctl start spot-worker.service
"""
    if len(script.encode()) >= USER_DATA_LIMIT:
        raise RuntimeError(f"user data is {len(script.encode())} bytes; EC2 allows {USER_DATA_LIMIT}")
    return script


def _shippable(info):
    """Tar filter for src/: no bytecode, and never a secret - a stray .env must not reach the instance."""
    name = info.name.rsplit("/", 1)[-1]
    if "__pycache__" in info.name or name == ".env" or name.startswith(".env.") or name.endswith(".env"):
        return None
    return info


def project_payload(root=None):
    """tar.gz of exactly what `uv sync --frozen` needs on the instance: metadata, lockfile, source."""
    root = Path(root) if root else PROJECT_ROOT
    for required in ("pyproject.toml", "uv.lock", "README.md"):
        if not (root / required).is_file():
            raise RuntimeError(f"--spot needs a source checkout with uv.lock; {root / required} not found")
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        for name in ("pyproject.toml", "uv.lock", "README.md"):
            tar.add(root / name, arcname=name)
        tar.add(root / "src", arcname="src", filter=_shippable)
    return buffer.getvalue()


# --- merge ----------------------------------------------------------------------------


def merge_blob(rel, raw, outdir, expected):
    """Store one file the instance produced, if it is one we asked for. Returns True if new.

    `rel` comes from the instance, so it is held to the store's exact layout -
    `ab/<64 hex>.<ext>`, prefix matching digest, digest one of `expected` - before it
    becomes a path. Writes are atomic and never replace an existing blob.
    """
    match = BLOB_NAME.match(rel)
    if not match or match.group(1) != match.group(2)[:2] or match.group(2) not in expected:
        raise ValueError(f"refusing unexpected file from worker: {rel!r}")
    digest, ext = match.group(2), match.group(3)
    if ext == ".avif" and raw[4:12] != b"ftypavif":
        raise ValueError(f"{rel} is not an AVIF file")
    return attachments._write_bytes(raw, attachments.blob_path(digest, ext, outdir), attachments.staging_dir(outdir))


# --- AWS ------------------------------------------------------------------------------


def read_env(path):
    if not Path(path).is_file():
        raise RuntimeError(f"no AWS credentials: {path} does not exist (create it with scripts/spot_setup.py)")
    values = envfile.parse(path)
    for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "SPOT_COMPRESS_ROLE_ARN", "SPOT_COMPRESS_SG"):
        if not values.get(key):
            raise RuntimeError(f"{path} is missing {key}")
    return values


def ec2_client(env):
    """EC2 as the restricted runner role - the env file's key can do nothing else."""
    import boto3

    region = env.get("SPOT_COMPRESS_REGION", DEFAULT_REGION)
    sts = boto3.client(
        "sts", region_name=region, aws_access_key_id=env["AWS_ACCESS_KEY_ID"], aws_secret_access_key=env["AWS_SECRET_ACCESS_KEY"]
    )
    creds = sts.assume_role(
        RoleArn=env["SPOT_COMPRESS_ROLE_ARN"], RoleSessionName=f"spot-compress-{int(time.time())}", DurationSeconds=3600
    )["Credentials"]
    return boto3.client(
        "ec2",
        region_name=region,
        aws_access_key_id=creds["AccessKeyId"],
        aws_secret_access_key=creds["SecretAccessKey"],
        aws_session_token=creds["SessionToken"],
    )


def latest_debian_ami(ec2, arch):
    """Newest official Debian 13 image for `arch`, so no AMI id ever needs hand-updating."""
    deb_arch = {"x86_64": "amd64", "arm64": "arm64"}[arch]
    images = ec2.describe_images(
        Owners=[DEBIAN_ACCOUNT],
        Filters=[
            {"Name": "name", "Values": [f"debian-13-{deb_arch}-2*"]},
            {"Name": "architecture", "Values": [arch]},
            {"Name": "state", "Values": ["available"]},
        ],
    )["Images"]
    if not images:
        raise RuntimeError(f"no Debian 13 {arch} image found")
    return max(images, key=lambda image: image["CreationDate"])["ImageId"]


def launch(ec2, instance_type, max_price, sg, user_data, disk_gib=BASE_DISK_GIB):
    """Launch one Spot instance in the cheapest zone that will take it. Returns (instance_id, info)."""
    described = ec2.describe_instance_types(InstanceTypes=[instance_type])["InstanceTypes"][0]
    arch, vcpus = described["ProcessorInfo"]["SupportedArchitectures"][0], described["VCpuInfo"]["DefaultVCpus"]
    image = latest_debian_ami(ec2, arch)
    subnets = {
        s["AvailabilityZone"]: s["SubnetId"]
        for s in ec2.describe_subnets(Filters=[{"Name": "default-for-az", "Values": ["true"]}])["Subnets"]
    }
    prices = {
        p["AvailabilityZone"]: float(p["SpotPrice"])
        for p in ec2.describe_spot_price_history(
            InstanceTypes=[instance_type], ProductDescriptions=["Linux/UNIX"], StartTime=dt.datetime.now(dt.UTC)
        )["SpotPriceHistory"]
    }
    zones = sorted((zone for zone in prices if zone in subnets and prices[zone] < float(max_price)), key=prices.get)
    if not zones:
        raise RuntimeError(f"no zone offers {instance_type} below ${max_price}/h (prices: {prices})")
    last_error = None
    for zone in zones:
        try:
            instance_id = ec2.run_instances(
                ImageId=image,
                InstanceType=instance_type,
                MinCount=1,
                MaxCount=1,
                SubnetId=subnets[zone],
                SecurityGroupIds=[sg],
                UserData=user_data,
                InstanceInitiatedShutdownBehavior="terminate",
                MetadataOptions={"HttpTokens": "required"},
                InstanceMarketOptions={"MarketType": "spot", "SpotOptions": {"MaxPrice": str(max_price), "SpotInstanceType": "one-time"}},
                BlockDeviceMappings=[
                    {
                        "DeviceName": "/dev/xvda",
                        "Ebs": {
                            "VolumeSize": disk_gib,
                            "VolumeType": "gp3",
                            "Iops": DISK_IOPS,
                            "Throughput": DISK_THROUGHPUT_MBPS,
                            "DeleteOnTermination": True,
                        },
                    }
                ],
                TagSpecifications=[{"ResourceType": "instance", "Tags": [TAG, {"Key": "Name", "Value": "spot-compress-worker"}]}],
            )["Instances"][0]["InstanceId"]
            return instance_id, {
                "type": instance_type,
                "vcpus": vcpus,
                "arch": arch,
                "zone": zone,
                "price": prices[zone],
                "image": image,
                "disk_gib": disk_gib,
            }
        except Exception as exc:  # noqa: BLE001 - capacity in one zone says nothing about the next
            last_error = exc
            logger.warning(f"{instance_type} in {zone}: {exc}")
    raise RuntimeError(f"could not launch {instance_type} in any zone: {last_error}")


# --- the worker conversation ----------------------------------------------------------


def fetched(status):
    """How many of the jobs the worker has finished fetching, whatever the outcome."""
    return sum(count for key, count in status["fetch"].items() if key != "bytes")


def breakdown(fetch):
    """The worker's fetch outcomes for the bar: "ok 2,400 · http-429 37 · timeout 3".

    Shown live so a CDN block (a climbing http-403/429) cannot be mistaken for a hang.
    """
    outcomes = sorted(((k, v) for k, v in fetch.items() if k != "bytes" and v), key=lambda kv: (kv[0] != "ok", kv[0]))
    return " · ".join(f"{key} {count:,}" for key, count in outcomes)


class PolledBar:
    """One alive_bar at a time, fed absolute counts polled from the worker.

    alive_bar counts increments, but the worker reports totals; this turns one into the
    other, ignores a count that has not moved, and closes the bar (keeping it on screen)
    when the phase it tracks ends - or when the run fails, as a context manager.
    """

    def __init__(self):
        self.stack, self.bar, self.shown = ExitStack(), None, 0

    def open(self, total, title):
        self.close()
        self.bar, self.shown = self.stack.enter_context(alive_bar(total=total, title=title)), 0

    def to(self, count):
        if self.bar and count > self.shown:
            self.bar(count - self.shown)
            self.shown = count

    def text(self, text):
        if self.bar:
            self.bar.text(text)

    def close(self):
        self.stack.close()
        self.bar = None

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.close()


class Worker:
    """Talks to the instance over pinned TLS, carrying the run secret on every request."""

    def __init__(self, ip, cert_pem, secret):
        self.base = f"https://{ip}"
        self.headers = {"X-Run-Secret": secret}
        # The instance is reached by IP but its certificate names SNI, so the TLS layer is
        # told which name to send and verify; the pinned context trusts nothing else.
        self.extensions = {"sni_hostname": SNI}
        self.client = httpx.Client(
            verify=pinned_context(cert_pem), timeout=httpx.Timeout(120, connect=3), limits=httpx.Limits(max_connections=PULL_THREADS + 4)
        )

    def request(self, method, path, attempts=4, **kwargs):
        for attempt in range(attempts):
            try:
                response = self.client.request(method, self.base + path, headers=self.headers, extensions=self.extensions, **kwargs)
                response.raise_for_status()
                return response
            except httpx.TransportError:
                # Mostly a keep-alive connection the server closed as we reused it; every
                # call here is safe to repeat (the two POSTs run before anything is shared).
                if attempt == attempts - 1:
                    raise
                time.sleep(0.3 * (attempt + 1))

    def wait_ready(self, deadline, waiting=None):
        """Poll /health until it answers; `waiting()` is called on every miss, to say so."""
        while True:
            try:
                self.request("GET", "/health", attempts=1)
                return
            except httpx.TransportError, httpx.HTTPStatusError:
                if time.time() > deadline:
                    raise RuntimeError("the worker never came up") from None
                if waiting:
                    waiting()
                time.sleep(1)

    def close(self):
        self.client.close()


def disk_for(jobs):
    """GiB of gp3 for a run: the base install plus 1.5x the images it will download."""
    images = sum(job.get("bytes") or 0 for job in jobs)
    return BASE_DISK_GIB + math.ceil(images * 1.5 / 1024**3)


def human_bytes(size):
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1000:
            return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1000
    return f"{size:.1f} TB"


class Reporter:
    """Says what a bar-less wait is waiting on, at most once every REPORT_SECONDS."""

    def __init__(self):
        self.started = self.last = time.time()

    def __call__(self, what):
        now = time.time()
        if now - self.last >= REPORT_SECONDS:
            self.last = now
            logger.info(f"Spot: {what} ({now - self.started:.0f}s)")


def run_spot(
    outdir,
    settings,
    log_paths,
    instance_type=DEFAULT_INSTANCE_TYPE,
    max_price=DEFAULT_MAX_PRICE,
    env_file=DEFAULT_ENV_FILE,
    fetch_message=None,
    terminate_when_ready=False,
):
    """Encode the spool's images on one Spot instance and merge the results into `outdir`.

    Returns a summary dict. Leaves the spool alone: the caller's ordinary local sweep clears
    the entries whose blobs arrived and encodes the rest.

    `terminate_when_ready` is a shutdown drill, for checking by hand that the worker's
    SIGTERM-ignoring service still dies on termination: the instance is launched, waited
    for, and terminated with no work sent. Never on for a real run.
    """
    jobs, skipped = build_jobs(outdir, log_paths, fetch_message=fetch_message)
    logger.info(
        f"Spot: {len(jobs)} image(s) have live URLs; staying local: {', '.join(f'{k}={v}' for k, v in skipped.items() if v) or 'none'}"
    )
    if skipped["not-in-log"] > len(jobs):
        logger.warning(
            f"Spot: {skipped['not-in-log']} spooled file(s) are not in the given log(s), so they will be compressed locally. "
            "The spool probably holds an earlier session too: pass each log that filled it with --spot-log (repeatable)."
        )
    if not jobs:
        return {"jobs": 0}
    expected = {job["sha256"] for job in jobs}
    payload = project_payload()
    cert_pem, key_pem = make_tls_identity()
    secret = secrets.token_urlsafe(32)
    env = read_env(env_file)
    ec2 = ec2_client(env)

    instance_id = worker = None
    times = {"launch": time.time()}
    merged = existing = 0
    try:
        disk_gib = disk_for(jobs)
        instance_id, info = launch(
            ec2, instance_type, max_price, env["SPOT_COMPRESS_SG"], render_user_data(cert_pem, key_pem, secret), disk_gib=disk_gib
        )
        logger.info(
            f"Spot: launched {instance_id} ({info['type']}, {info['vcpus']} vCPU) in {info['zone']} at ${info['price']}/h, "
            f"{disk_gib} GiB disk for {human_bytes(sum(j.get('bytes') or 0 for j in jobs))} of images"
        )
        ip, report = None, Reporter()
        while not ip:
            time.sleep(1)
            ip = ec2.describe_instances(InstanceIds=[instance_id])["Reservations"][0]["Instances"][0].get("PublicIpAddress")
            report("waiting for AWS to give the instance a public IP")
        worker = Worker(ip, cert_pem, secret)
        report = Reporter()
        worker.wait_ready(
            deadline=time.time() + 600,
            waiting=lambda: report(f"waiting for {ip} to boot and start the worker (cloud-init, then uv installs Flask)"),
        )
        times["ready"] = time.time()
        logger.info(f"Spot: worker ready {times['ready'] - times['launch']:.0f}s after launch")
        try:
            net = worker.request("GET", "/net").json()
            logger.info("Spot: network " + ", ".join(f"{key}={value}" for key, value in net.items()))
        except Exception as exc:  # noqa: BLE001 - informational; never worth a run
            logger.warning(f"Spot: could not read the instance's network settings: {exc}")
        if terminate_when_ready:
            # The worker answering /health means spot-worker.service is installed and gunicorn
            # is up with SIGTERM ignored, so the termination below hits the stubborn unit.
            logger.warning(f"Spot: worker on {instance_id} is ready; terminating it now, no work sent")
            return {"instance": info, "jobs": len(jobs), "terminated_when_ready": True}  # the finally terminates it
        logger.info(f"Spot: uploading the project ({human_bytes(len(payload))}); the instance installs it with uv while it downloads")
        worker.request("POST", "/project", content=payload)
        body = {"jobs": [{"sha256": j["sha256"], "url": j["url"]} for j in jobs], "quality": settings.quality, "speed": settings.speed}
        logger.info(f"Spot: uploading {len(jobs):,} image URL(s) ({human_bytes(len(json.dumps(body)))})")
        worker.request("POST", "/jobs", json=body)

        claimed, lock = set(), threading.Lock()

        def pull(rel):
            nonlocal merged, existing
            created = merge_blob(rel, worker.request("GET", f"/blob/{rel}").content, outdir, expected)
            with lock:
                merged += created
                existing += not created

        phase, progress, stall_reported = None, PolledBar(), False
        with progress, ThreadPoolExecutor(PULL_THREADS) as pool:
            pending = []
            while True:
                status = worker.request("GET", "/status").json()
                for rel, _size in worker.request("GET", "/manifest").json()["files"]:
                    if rel not in claimed:
                        claimed.add(rel)
                        pending.append(pool.submit(pull, rel))
                if status["phase"] != phase:
                    # Finish the old bar before logging, so the line lands under a full bar.
                    progress.to(fetched(status) if phase == "fetching" else len(claimed))
                    progress.close()
                    if phase == "fetching":
                        logger.info(f"Spot: downloads finished: {breakdown(status['fetch']) or 'nothing'}")
                    phase, report = status["phase"], Reporter()
                    if phase == "fetching":
                        logger.info(f"Spot: the instance is downloading {len(jobs):,} image(s) from Discord's CDN")
                        progress.open(len(jobs), "Spot fetch")
                    elif phase == "waiting-for-sync":
                        logger.info("Spot: waiting for the instance to finish installing the project (uv sync)")
                    elif phase == "compressing":
                        logger.info(f"Spot: encoding {status['fetch'].get('ok', 0):,} image(s) on {info['vcpus']} vCPU")
                        progress.open(status["fetch"].get("ok", 0), "Spot encode")
                    elif phase == "done":
                        logger.info("Spot: encoding finished; copying the last results back")
                if phase == "waiting-for-sync":
                    report("still waiting for uv sync on the instance")
                progress.to(fetched(status) if phase == "fetching" else len(claimed))
                if phase == "fetching":
                    progress.text(breakdown(status["fetch"]))
                if status.get("stalled") and not stall_reported:
                    stall_reported = True
                    logger.warning(
                        f"Spot: fetching stalled - nothing finished for a while - so the instance is encoding what arrived; "
                        f"{status['fetch'].get('stalled', 0):,} image(s) stay local"
                    )
                if phase in ("done", "failed"):
                    break
                if time.time() - times["launch"] > RUN_DEADLINE_SECONDS:
                    raise RuntimeError(f"worker still {phase!r} after {RUN_DEADLINE_SECONDS // 60} minutes; giving up")
                time.sleep(POLL_SECONDS)
            # The manifest read above came after "done", so it already lists everything.
            failures = [f.exception() for f in pending if f.exception()]
        times["all_local"] = time.time()
        if phase == "failed":
            logger.error(f"Spot: worker failed: {status.get('error')}\n{status.get('log_tail', '')}")
        for failure in failures[:5]:
            logger.warning(f"Spot: could not merge a result: {failure}")
        t = status["t"]
        summary = {
            "instance": info,
            "jobs": len(jobs),
            "fetch": status["fetch"],
            "counts": status["counts"],
            "merged": merged,
            "already_present": existing,
            "merge_failures": len(failures),
            "launch_to_ready_s": round(times["ready"] - times["launch"], 1),
            "compress_s": round(t["compress_done"] - t["compress_start"], 1) if "compress_done" in t else None,
            "launch_to_all_local_s": round(times["all_local"] - times["launch"], 1),
        }
        summary["est_cost_usd"] = round(info["price"] * summary["launch_to_all_local_s"] / 3600, 4)
        already = f", {existing} already present" if existing else ""
        logger.info(
            f"Spot: merged {merged} new blob(s){already} in {summary['launch_to_all_local_s']:.0f}s, about ${summary['est_cost_usd']}"
        )
        return summary
    finally:
        if worker:
            worker.close()
        if instance_id:
            terminate(ec2, instance_id)


def terminate(ec2, instance_id, timeout=600, report_every=10):
    """Terminate the instance and wait for it, saying so every `report_every` seconds.

    A shutdown takes a minute or two (longer by up to the worker unit's 30 s stop timeout,
    since it ignores SIGTERM), and a silent wait that long looks like a hang.
    """
    logger.info(f"Spot: terminating {instance_id}...")
    ec2.terminate_instances(InstanceIds=[instance_id])
    start = last_report = time.time()
    while True:
        state = ec2.describe_instances(InstanceIds=[instance_id])["Reservations"][0]["Instances"][0]["State"]["Name"]
        elapsed = time.time() - start
        if state == "terminated":
            logger.info(f"Spot: {instance_id} terminated after {elapsed:.0f}s")
            return
        if elapsed > timeout:
            logger.warning(f"Spot: {instance_id} still {state!r} after {elapsed:.0f}s; it will finish terminating on its own")
            return
        if time.time() - last_report >= report_every:
            last_report = time.time()
            logger.info(f"Spot: still terminating {instance_id} ({state}, {elapsed:.0f}s)")
        time.sleep(POLL_SECONDS)


def run_best_effort(outdir, settings, args, log_paths, fetch_message=None):
    """Run the spot phase if `args.spot` asks for it, never letting it fail the caller.

    Best effort by design: whatever the instance does not deliver - a failed launch, a lost
    Spot instance, a URL that no longer matches - is simply still in the spool, and the
    caller's ordinary local sweep encodes it as it always would. KeyboardInterrupt is the
    one thing passed through (after the instance is terminated), so Ctrl-C still stops.
    """
    if not getattr(args, "spot", None):
        return None
    try:
        return run_spot(
            outdir,
            settings,
            log_paths,
            instance_type=args.spot,
            max_price=args.spot_max_price,
            env_file=args.spot_env,
            fetch_message=fetch_message,
        )
    except KeyboardInterrupt:
        logger.warning("Interrupted during the spot run - the instance has been terminated; nothing is lost")
        raise
    except Exception as exc:  # noqa: BLE001 - the local sweep is the fallback, not a failure
        logger.error(f"Spot run failed ({exc}); compressing locally instead")
        return None


def add_spot_arguments(parser, with_log=True):
    """The --spot flags. `with_log=False` for the top-up, which already knows its own log."""
    group = parser.add_argument_group("spot", "Encode on an EC2 Spot instance first (needs `--extra spot`; see README)")
    group.add_argument(
        "--spot",
        nargs="?",
        const=DEFAULT_INSTANCE_TYPE,
        metavar="INSTANCE_TYPE",
        help=f"Encode the spool's images on one Spot instance first (default type: {DEFAULT_INSTANCE_TYPE}), then finish locally."
        + (" Needs --spot-log." if with_log else ""),
    )
    if with_log:
        group.add_argument(
            "--spot-log",
            action="append",
            default=[],
            metavar="LOG",
            help="Log(s) whose attachment URLs filled the spool - usually the one the top-up just grew. Repeatable.",
        )
    group.add_argument(
        "--spot-max-price", default=DEFAULT_MAX_PRICE, help=f"Spot max price, $/h (default: {DEFAULT_MAX_PRICE}; you pay the market price)"
    )
    group.add_argument("--spot-env", default=str(DEFAULT_ENV_FILE), help=f"AWS credentials env file (default: {DEFAULT_ENV_FILE})")
