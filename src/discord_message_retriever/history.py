"""What changes over time besides messages: server, channel, role and profile history.

A message log records what was said. It does not record what the server was called that
week, what a channel was named, which roles existed, or what someone's avatar was - and
Discord keeps none of that history itself. Every run already receives most of it (the
guild object, the channel and thread listings, an author object on every message) and
used to throw it away. This keeps it.

One file per log scope - the id in a log's `discord_log_<id>_` name, so a guild, a
single channel or a DM - at `history/<id>.jsonl.zst`. Separate from the log, so the log
stays exactly what Discord sent and a merge or a rename never touches the history.

Every line is one observation of one thing, written only when it differs from the last
one recorded for that thing, so a quiet week adds nothing:

    {"seen": "2026-11-29T05:58:31Z", "kind": "channel", "id": "...", "data": {...}}
    {"seen": "...", "kind": "role", "id": "...", "absent": true}

`data` is the object as Discord sent it, minus the few fields that change on every fetch
without meaning anything (a channel's last_message_id, a thread's message count) - kept,
they would make every run look like a change. `absent` means a complete listing (the
guild's channels, its roles, emojis and stickers) no longer had it: deleted, or hidden
from us. Threads are never marked absent, because no listing of them is complete.

Kinds: guild, channel, thread, role, emoji, sticker, dm, user, message-deleted.

`user` records are profile snapshots taken from the author objects messages already
carry (author, mentions, replied-to authors), so a profile is recorded whenever someone
is seen with a different name, avatar, decoration or server tag. Discord sends the
profile as it is when we fetch, not as it was when the message was posted, so `seen` is
the fetch time. Someone who changes their avatar and never posts is never seen - by
design.

The images those records point at - avatars, banners, decorations, server icons and
banners, role icons, group DM icons - are saved under `assets/`, at the CDN's own path,
in the largest size it serves and animated where they are. Their URLs are unsigned and
do not expire after a day the way attachment URLs do, but Discord deletes an image some
time after it is replaced, so the sooner one is fetched the better. One it no longer has
is recorded in `assets/missing.jsonl` and never asked for again.
"""

import argparse
import contextlib
import datetime as dt
import hashlib
import json
import os
import re
import sys
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import httpx
from alive_progress import alive_bar
from loguru import logger

from discord_message_retriever import logfile

DEFAULT_HISTORY_DIR = "history"
DEFAULT_ASSET_DIR = "assets"
CDN = "https://cdn.discordapp.com"
ASSET_WORKERS = 4
ASSET_TIMEOUT = httpx.Timeout(connect=5.0, read=20.0, write=20.0, pool=20.0)
ASSET_ATTEMPTS = 3
# Statuses that mean the CDN does not have the image (any more): never worth asking again.
GONE_STATUSES = {400, 403, 404, 410, 415}

# Fields that move on every fetch without anything having changed. Kept, every run would
# record every channel again.
VOLATILE = {
    "guild": {"approximate_member_count", "approximate_presence_count", "roles", "emojis", "stickers", "version"},
    "channel": {"last_message_id", "version", "member", "message_count", "total_message_sent", "member_count", "member_ids_preview"},
    "thread": {"last_message_id", "version", "member", "message_count", "total_message_sent", "member_count", "member_ids_preview"},
    "dm": {"last_message_id", "version", "is_message_request_timestamp", "is_spam"},
}

# What a profile snapshot keeps from an author object: everything that describes the
# person, nothing that describes this one message.
USER_FIELDS = (
    "id",
    "username",
    "global_name",
    "discriminator",
    "avatar",
    "banner",
    "accent_color",
    "banner_color",
    "avatar_decoration_data",
    "collectibles",
    "display_name_styles",
    "clan",
    "primary_guild",
    "public_flags",
    "bot",
    "system",
)

_SCRAPE_DATE = re.compile(r"_(\d{4}-\d{2}-\d{2})_(\d{2})_(\d{2})_(\d{2})\.")


def now_iso():
    return dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def to_iso(when):
    return when.astimezone(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def canonical(data):
    return json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def digest(data):
    return hashlib.sha256(canonical(data).encode()).hexdigest()[:32]


def strip(kind, data):
    drop = VOLATILE.get(kind, ())
    return {key: value for key, value in data.items() if key not in drop}


def profile(user):
    """The profile part of an author, mention or recipient object."""
    return {key: user[key] for key in USER_FIELDS if key in user}


def message_users(message):
    """Every user object a message carries: author, mentions, the replied-to author."""
    if not message.get("webhook_id"):
        # A webhook's "author" is the webhook dressed up per message, not a person.
        yield message.get("author")
    yield from message.get("mentions") or []
    referenced = message.get("referenced_message")
    if isinstance(referenced, dict) and not referenced.get("webhook_id"):
        yield referenced.get("author")
    interaction = message.get("interaction_metadata")
    if isinstance(interaction, dict):
        yield interaction.get("user")


def history_path(scope_id, directory=DEFAULT_HISTORY_DIR):
    return Path(directory or ".") / f"{scope_id}.jsonl.zst"


def iter_records(path):
    """Every record in a history file, in file order. Unreadable lines are skipped."""
    path = Path(path)
    if not path.exists() or path.stat().st_size == 0:
        return
    for raw in logfile.iter_lines(path):
        try:
            record = json.loads(raw)
        except ValueError:
            continue
        if isinstance(record, dict) and record.get("kind") and record.get("id"):
            yield record


class History:
    """One scope's history file: load what is known, append what has changed."""

    def __init__(self, scope_id, directory=DEFAULT_HISTORY_DIR):
        self.scope_id = str(scope_id)
        self.path = history_path(self.scope_id, directory)
        # (kind, id) -> (seen, digest or None when absent) for the latest observation.
        self._latest = {}
        # Exact (kind, id, digest, seen) already on file, so a backfill re-run adds nothing.
        self._recorded = set()
        # Fast path for profiles: the canonical form last recorded, per user id.
        self._profiles = {}
        self._writer = None
        self._lock = threading.Lock()
        self.written = Counter()
        self.failed = False
        # The guild object this run observed, if any: its emoji and sticker list feeds the emote pool.
        self.guild = None
        for record in iter_records(self.path):
            key = (record["kind"], str(record["id"]))
            state = None if record.get("absent") else digest(record.get("data") or {})
            self._recorded.add((*key, state, record.get("seen")))
            if key not in self._latest or record.get("seen", "") >= self._latest[key][0]:
                self._latest[key] = (record.get("seen", ""), state)

    # --- writing ---------------------------------------------------------------------

    def _write(self, record):
        """Append one record. A failure is reported once and never raised: the history is
        worth having, but never worth the messages the run is there to save."""
        if self.failed:
            return
        try:
            if self._writer is None:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                self._writer = logfile.LogWriter(self.path)
            self._writer.write_line(json.dumps(record, ensure_ascii=False))
        except OSError as exc:
            self.failed = True
            logger.error(f"Could not write history to {self.path}: {exc}; the run carries on without it")
            return
        self.written[record["kind"]] += 1

    def observe(self, kind, object_id, data, seen=None, **extra):
        """Record `data` for (kind, id) if it differs from the latest recorded. Returns whether it did."""
        object_id = str(object_id)
        data = strip(kind, data)
        state = digest(data)
        # An explicit `seen` is a backfill dating something in the past; only those can be
        # exact repeats of a record already on file (a re-run). A live observation is now.
        backdated = seen is not None
        seen = seen or now_iso()
        key = (kind, object_id)
        with self._lock:
            latest = self._latest.get(key)
            if latest is not None and latest[1] == state and latest[0] <= seen:
                return False
            if backdated and (kind, object_id, state, seen) in self._recorded:
                return False
            self._write({"seen": seen, "kind": kind, "id": object_id, "data": data, **extra})
            self._recorded.add((kind, object_id, state, seen))
            if latest is None or seen >= latest[0]:
                self._latest[key] = (seen, state)
            return True

    def mark_absent(self, kind, present_ids, seen=None):
        """After a complete listing of `kind`: record what it no longer has."""
        seen = seen or now_iso()
        present = {str(i) for i in present_ids}
        with self._lock:
            missing = [key for key, (_, state) in self._latest.items() if key[0] == kind and state is not None and key[1] not in present]
            for _, object_id in missing:
                self._write({"seen": seen, "kind": kind, "id": object_id, "absent": True})
                self._latest[(kind, object_id)] = (seen, None)

    def close(self):
        with self._lock:
            if self._writer is not None:
                writer, self._writer = self._writer, None
                try:
                    writer.close()
                except OSError as exc:
                    self.failed = True
                    logger.error(f"Could not finish writing history to {self.path}: {exc}")

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.close()

    # --- what a run sees ------------------------------------------------------------

    def observe_listing(self, kind, objects, complete=True):
        ids = []
        for obj in objects or []:
            if isinstance(obj, dict) and obj.get("id"):
                ids.append(str(obj["id"]))
                self.observe(kind, obj["id"], obj)
        if complete:
            self.mark_absent(kind, ids)

    def observe_guild(self, guild):
        """The guild object: itself, and the complete role, emoji and sticker lists it carries."""
        if not isinstance(guild, dict) or not guild.get("id"):
            return
        self.guild = guild
        self.observe("guild", guild["id"], guild)
        for kind, key in (("role", "roles"), ("emoji", "emojis"), ("sticker", "stickers")):
            if isinstance(guild.get(key), list):
                self.observe_listing(kind, guild[key])

    def observe_channels(self, channels, complete=True):
        self.observe_listing("channel", channels, complete)

    def observe_threads(self, threads):
        """Raw thread objects. Never marked absent: no thread listing is complete."""
        self.observe_listing("thread", [t for t in threads if isinstance(t, dict)], complete=False)

    def observe_dm(self, channel):
        """A DM or group DM: its name, icon and membership, plus each member's profile."""
        if not isinstance(channel, dict) or not channel.get("id"):
            return
        recipients = [r for r in channel.get("recipients") or [] if isinstance(r, dict)]
        data = {**channel, "recipients": sorted(str(r.get("id")) for r in recipients if r.get("id"))}
        self.observe("dm", channel["id"], data)
        for user in recipients:
            self.observe_user(user)

    def observe_user(self, user, seen=None, **extra):
        if not isinstance(user, dict) or not user.get("id"):
            return False
        snapshot = profile(user)
        form = canonical(snapshot)
        if seen is None and self._profiles.get(snapshot["id"]) == form:
            return False  # the common case: seen moments ago, unchanged
        self._profiles[snapshot["id"]] = form
        return self.observe("user", snapshot["id"], snapshot, seen=seen, **extra)

    def observe_message(self, message):
        for user in message_users(message):
            self.observe_user(user)

    def message_deleted(self, channel_id, message_id):
        """Record that Discord no longer returns this message. True the first time only."""
        return self.observe("message-deleted", message_id, {"channel_id": str(channel_id)})


# --- the images history points at ---------------------------------------------------


def _image(path_prefix, owner, image_hash, animated_ext="gif"):
    """(relative path, URL) for a hashed CDN image; animated ones (a_ prefix) as GIF."""
    ext = animated_ext if str(image_hash).startswith("a_") else "png"
    rel = f"{path_prefix}/{owner}/{image_hash}.{ext}"
    return rel, f"{CDN}/{rel}?size=4096"


def asset_jobs(record):
    """The images one history record refers to, as (relative path, URL) pairs."""
    if record.get("absent"):
        return []
    data, kind, jobs = record.get("data") or {}, record.get("kind"), []
    owner = str(record.get("id"))
    if kind == "user":
        if data.get("avatar"):
            jobs.append(_image("avatars", owner, data["avatar"]))
        if data.get("banner"):
            jobs.append(_image("banners", owner, data["banner"]))
        decoration = data.get("avatar_decoration_data") or {}
        if isinstance(decoration, dict) and decoration.get("asset"):
            rel = f"avatar-decoration-presets/{decoration['asset']}.png"
            jobs.append((rel, f"{CDN}/{rel}?size=4096&passthrough=true"))
        for tag in (data.get("primary_guild"), data.get("clan")):
            if isinstance(tag, dict) and tag.get("badge") and tag.get("identity_guild_id"):
                rel = f"clan-badges/{tag['identity_guild_id']}/{tag['badge']}.png"
                jobs.append((rel, f"{CDN}/{rel}?size=4096"))
    elif kind == "guild":
        for field, prefix in (("icon", "icons"), ("banner", "banners"), ("splash", "splashes"), ("discovery_splash", "discovery-splashes")):
            if data.get(field):
                jobs.append(_image(prefix, owner, data[field]))
    elif kind == "role" and data.get("icon"):
        jobs.append(_image("role-icons", owner, data["icon"]))
    elif kind == "dm" and data.get("icon"):
        jobs.append(_image("channel-icons", owner, data["icon"]))
    return list(dict.fromkeys(jobs))


def guild_emote_jobs(guild):
    """Emote-pool jobs for a guild's whole emoji and sticker list, used or not."""
    from discord_message_retriever import emotes

    if not isinstance(guild, dict):
        return []
    jobs = [
        emotes.emote_job(e["id"], e.get("name"), e.get("animated"))
        for e in guild.get("emojis") or []
        if isinstance(e, dict) and e.get("id")
    ]
    jobs += [
        emotes.sticker_job(t["id"], t.get("name"), t.get("format_type"))
        for t in guild.get("stickers") or []
        if isinstance(t, dict) and t.get("id")
    ]
    return list(emotes.merge_jobs(jobs).values())


def _missing_path(asset_dir):
    return Path(asset_dir) / "missing.jsonl"


def _load_missing(asset_dir):
    path = _missing_path(asset_dir)
    if not path.exists():
        return set()
    missing = set()
    for line in path.read_text(encoding="utf-8").splitlines():
        with contextlib.suppress(ValueError):
            missing.add(json.loads(line)["path"])
    return missing


def _fetch_asset(client, url):
    """(status, bytes or None). Retries 429, 5xx and dropped connections a few times."""
    import time

    status = None
    for attempt in range(ASSET_ATTEMPTS):
        try:
            response = client.get(url)
        except httpx.TransportError:
            status = "transport-error"
        else:
            status = response.status_code
            if status == 200:
                return status, response.content
            if status != 429 and status < 500:
                return status, None
        time.sleep(min(2**attempt, 8))
    return status, None


def make_client():
    return httpx.Client(timeout=ASSET_TIMEOUT, follow_redirects=True)


def download_assets(jobs, asset_dir=DEFAULT_ASSET_DIR, client=None, workers=ASSET_WORKERS):
    """Fetch every (relative path, URL) not already saved or known missing. Returns a Counter."""
    asset_dir = Path(asset_dir)
    missing = _load_missing(asset_dir)
    todo = [(rel, url) for rel, url in dict.fromkeys(jobs) if rel not in missing and not (asset_dir / rel).exists()]
    counts = Counter()
    if not todo:
        return counts
    own_client = client is None
    client = client or make_client()
    lock = threading.Lock()

    def one(rel, url):
        status, body = _fetch_asset(client, url)
        if body is not None:
            target = asset_dir / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            partial = target.with_name(target.name + ".part")
            partial.write_bytes(body)
            os.replace(partial, target)
            return "saved"
        if status in GONE_STATUSES:
            with lock:
                asset_dir.mkdir(parents=True, exist_ok=True)
                with _missing_path(asset_dir).open("a", encoding="utf-8") as handle:
                    handle.write(json.dumps({"path": rel, "status": status, "seen": now_iso()}) + "\n")
            return "gone"
        return "failed"

    try:
        with alive_bar(total=len(todo), title="Avatars and icons") as bar, ThreadPoolExecutor(workers) as pool:
            for future in as_completed([pool.submit(one, rel, url) for rel, url in todo]):
                counts[future.result()] += 1
                bar()
    finally:
        if own_client:
            client.close()
    return counts


def summarise_assets(counts):
    parts = [
        f"{counts[k]:,} {label}" for k, label in (("saved", "saved"), ("gone", "no longer on Discord"), ("failed", "failed")) if counts[k]
    ]
    return ", ".join(parts) or "nothing new"


def fetch_scope_assets(history, args):
    """After a run: save every image this scope's history refers to and does not have yet."""
    history.close()
    return fetch_history_assets([history.path], args)


def fetch_history_assets(paths, args):
    """Save every image the given history files refer to and do not have yet, in one pass.

    One pass for a whole multi-scope run, so two hundred DMs make one progress bar and one
    summary line rather than one each.
    """
    if not getattr(args, "download_avatars", False):
        return Counter()
    jobs = [job for path in dict.fromkeys(paths) for record in iter_records(path) for job in asset_jobs(record)]
    counts = download_assets(jobs, args.asset_dir)
    if counts:
        logger.info(f"Avatars and icons: {summarise_assets(counts)}")
    if counts["failed"]:
        logger.warning("Some avatars or icons could not be fetched; the next run (or discord-history-backfill) retries them")
    return counts


def add_arguments(parser):
    """The history flags, shared by every command that walks messages."""
    parser.add_argument(
        "--history-dir",
        default=DEFAULT_HISTORY_DIR,
        help=f"Where server, channel, role and profile history is kept (default: {DEFAULT_HISTORY_DIR})",
    )
    parser.add_argument(
        "--asset-dir",
        default=DEFAULT_ASSET_DIR,
        help=f"Where avatars, banners and server icons are saved (default: {DEFAULT_ASSET_DIR})",
    )
    parser.add_argument(
        "--download-avatars",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Save the avatars, banners and icons the history refers to (default: on)",
    )


# --- backfill: the history the existing logs already hold ---------------------------


def scrape_time(path):
    """When a log was first taken, from its `_YYYY-MM-DD_HH_MM_SS.` name, or None."""
    match = _SCRAPE_DATE.search(Path(path).name)
    if not match:
        return None
    day, hours, minutes, seconds = match.groups()
    return dt.datetime.fromisoformat(f"{day}T{hours}:{minutes}:{seconds}+00:00")


def message_time(message):
    with contextlib.suppress(KeyError, ValueError, TypeError):
        return dt.datetime.fromisoformat(message["timestamp"])
    return None


def backfill_log(path, history):
    """Record the profile history one existing log holds. Returns how many snapshots it added.

    A line was fetched no earlier than the log was first taken (its name says when) and no
    earlier than its message was posted, so the later of the two dates each snapshot - a
    lower bound on when it was true, and exact for lines from the first run. Lines a
    top-up appended later have a message time close to their fetch, so that is the bound
    for them. Run it on the original logs, before merging: a merged log keeps only the
    newest copy of each message, and the older profiles with them are gone.
    """
    taken = scrape_time(path)
    last_form = {}
    timeline = []  # (seen, user) where a user's profile differs from their previous line
    for message in logfile.iter_log(path):
        when = message_time(message)
        if when is None:
            continue
        seen = max(when, taken) if taken else when
        for user in message_users(message):
            if not isinstance(user, dict) or not user.get("id"):
                continue
            snapshot = profile(user)
            form = canonical(snapshot)
            if last_form.get(snapshot["id"]) != form:
                last_form[snapshot["id"]] = form
                timeline.append((seen, snapshot))
    added = 0
    for seen, snapshot in sorted(timeline, key=lambda item: item[0]):
        added += history.observe("user", snapshot["id"], snapshot, seen=to_iso(seen), source="backfill")
    return added


def backfill_main():
    from discord_message_retriever.cli import entry_point
    from discord_message_retriever.topup import log_scope_id

    @entry_point
    def run():
        parser = argparse.ArgumentParser(
            description="Record the profile history (names, avatars, server tags) existing logs already hold, and save the images."
        )
        parser.add_argument("logs", nargs="+", type=Path, help="Logs to read; run on the originals, before merging them")
        add_arguments(parser)
        args = parser.parse_args()
        touched = {}
        for path in args.logs:
            if not path.is_file():
                sys.exit(f"No such file: {path}")
            compression = logfile.detect_compression(path)
            if compression not in (None, "zstd"):
                sys.exit(f"{path} is a {compression} archive; extract the .jsonl inside it first")
        for path in args.logs:
            scope = log_scope_id(path)
            if scope is None:
                logger.warning(f"Skipping {path.name}: not named discord_log_<id>_..., so its scope is unknown")
                continue
            history = touched.get(scope) or History(scope, args.history_dir)
            touched[scope] = history
            logger.info(f"Reading {path.name}")
            added = backfill_log(path, history)
            logger.info(f"  {added:,} profile snapshot(s) recorded")
        for history in touched.values():
            history.close()
            logger.info(f"History: {history.path}")
        if args.download_avatars:
            jobs = [job for h in touched.values() for record in iter_records(h.path) for job in asset_jobs(record)]
            counts = download_assets(jobs, args.asset_dir)
            logger.info(f"Avatars and icons: {summarise_assets(counts)}")
            if counts["failed"]:
                sys.exit(1)

    run()
