"""Delete every message a given user posted, driven by an existing JSONL log.

For honouring an erasure request: a member asks for their history to be wiped, and
Discord offers no bulk "delete everything by this user" for a whole guild. The bulk
endpoint only covers messages under 14 days old and is bot-only, so a full history has
to be removed one message at a time.

The log decides what gets deleted. That makes the operation precise and reviewable -
you can see exactly what will go before anything does - but it also means coverage is
only as good as the log. Top up first, or anything newer than your last scrape survives.

Deletion is irreversible, and Discord purges the attachment object along with the
message, so the log is the only remaining record afterwards.
"""

import argparse
import json
import os
import sys
import time
from collections import Counter

from alive_progress import alive_bar
from loguru import logger

from discord_message_retriever import retriever
from discord_message_retriever.logfile import iter_log
from discord_message_retriever.retriever import (
    DISCORD_API_ENDPOINT,
    MAX_ATTEMPTS,
    TRANSPORT_ERRORS,
    DiscordAccessError,
    backoff_delay,
    build_client,
    get_auth_token,
    is_retryable_status,
    request_headers,
    retry_delay,
)

# Deleting is far more aggressively rate limited than reading, and a burst of DELETEs
# from a user token is exactly the pattern that gets an account flagged. Slow by default;
# the whole job is unattended anyway. 1.0s was measurably too fast - it drew a 429 on
# most requests against older messages, which have their own much stricter bucket.
DEFAULT_DELAY = 2.5

# When Discord pushes back, back off globally rather than only retrying the one message:
# a 429 means the bucket is empty, and the next message will hit it too.
THROTTLE_GROWTH = 1.5
MAX_DELAY = 30.0
# Successes needed before easing back toward the requested pace.
RECOVERY_STREAK = 20
THROTTLE_DECAY = 0.9

STATUS_DELETED = "deleted"
STATUS_ALREADY_GONE = "already-gone"
STATUS_NO_ACCESS = "no-access"
STATUS_FAILED = "failed"


def delete_message(channel_id, message_id):
    """Delete one message. Returns (status, detail, rate_limit_hits).

    A 404 means the message is already gone, which is the desired end state rather than
    an error - that is what makes a re-run safe and idempotent. A 403 is a per-message
    outcome: no permission in that one channel. A 401 raises DiscordAccessError instead,
    because the token itself was rejected - grinding through thousands of paced requests
    with a dead token would delete nothing and then report success.

    The 429 count comes back so the caller can slow the whole run down. Retrying just
    this message is not enough: an empty bucket will still be empty for the next one.
    """
    url = f"{DISCORD_API_ENDPOINT}/channels/{channel_id}/messages/{message_id}"
    last_error = None
    rate_limit_hits = 0

    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            # DELETE, unlike the read path's GET, carries an Origin - the Fetch spec omits it
            # only for GET and HEAD, so a browser deleting a message always sends one.
            response = retriever.HTTPX_CLIENT.delete(url, headers=request_headers("DELETE", url))
        except TRANSPORT_ERRORS as exc:
            last_error = f"transport error ({exc})"
            delay = backoff_delay(attempt)
        else:
            if response.status_code == 404:
                return STATUS_ALREADY_GONE, "", rate_limit_hits
            if response.status_code == 401:
                raise DiscordAccessError(f"HTTP 401 for {url}: token rejected")
            if response.status_code == 403:
                return STATUS_NO_ACCESS, "HTTP 403", rate_limit_hits
            if not is_retryable_status(response.status_code):
                # Not httpx's is_error; see the same comment in retriever.request_api_data.
                if response.status_code >= 400:
                    detail = f"HTTP {response.status_code}: {response.text[:120]}"
                    return STATUS_FAILED, detail, rate_limit_hits
                return STATUS_DELETED, "", rate_limit_hits
            if response.status_code == 429:
                rate_limit_hits += 1
            last_error = f"HTTP {response.status_code}"
            delay = retry_delay(response, attempt)

        if attempt == MAX_ATTEMPTS:
            break
        time.sleep(delay)

    return STATUS_FAILED, f"gave up after {MAX_ATTEMPTS} attempts: {last_error}", rate_limit_hits


def targets_from_log(messages, user_ids):
    """Every logged message authored by one of `user_ids`, oldest first.

    `messages` may be any iterable, including a stream - only the matches are kept.

    Oldest first so an interrupted run leaves the newest messages behind, which are the
    easiest to find and finish off manually.
    """
    wanted = {str(uid) for uid in user_ids}
    targets = [message for message in messages if str((message.get("author") or {}).get("id")) in wanted]
    targets.sort(key=lambda m: int(m["id"]))
    return targets


def manifest_filename(user_ids):
    """Stable name per user set, so a re-run finds the previous run's record.

    Deliberately not timestamped. A dated file per run cannot be found by the next one,
    which is what made "re-run to continue" a false promise the first time round.
    """
    joined = "_".join(str(uid) for uid in sorted(user_ids))
    return f"deleted_{joined[:120]}.jsonl"


def already_done(manifest_path):
    """Message ids a previous run finished with, so this one can skip them outright.

    Only settled outcomes count. A failure is left out on purpose: those are exactly the
    ones a re-run exists to retry.
    """
    done = set()
    if not os.path.exists(manifest_path):
        return done

    settled = {STATUS_DELETED, STATUS_ALREADY_GONE}
    with open(manifest_path, encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                # A run killed mid-write can leave a partial final line; skipping it
                # only means re-checking one message.
                continue
            if record.get("status") in settled and record.get("id"):
                done.add(str(record["id"]))
    return done


def summarise_targets(targets):
    """Per-channel and per-author counts, for the dry run."""
    by_channel = Counter()
    by_author = Counter()
    with_attachments = 0
    for message in targets:
        by_channel[message["channel_id"]] += 1
        author = message.get("author") or {}
        by_author[f"{author.get('username', '?')} <{author.get('id')}>"] += 1
        if message.get("attachments"):
            with_attachments += 1
    return by_channel, by_author, with_attachments


def build_preview(targets, user_ids):
    """What a dry run prints: exactly what would be removed, and nothing removed yet."""
    out = ["", "=" * 78, "DELETION PREVIEW  (nothing has been deleted)", "=" * 78]

    if not targets:
        out.append(f"  No logged messages by: {', '.join(user_ids)}")
        out.append("=" * 78)
        return out

    by_channel, by_author, with_attachments = summarise_targets(targets)

    out.append("  Authors:")
    for label, count in by_author.most_common():
        out.append(f"    {label}: {count:,} message(s)")

    out.append("  Channels:")
    for channel_id, count in by_channel.most_common():
        out.append(f"    {channel_id}: {count:,} message(s)")

    oldest = retriever.timestamp_from_snowflake(targets[0]["id"])
    newest = retriever.timestamp_from_snowflake(targets[-1]["id"])
    out.append("-" * 78)
    out.append(f"  {len(targets):,} message(s) would be deleted")
    out.append(f"  {with_attachments:,} of them carry attachments (also purged by Discord)")
    out.append(f"  spanning {oldest:%Y-%m-%d} to {newest:%Y-%m-%d}")
    out.append("")
    out.append("  This cannot be undone. Re-run with --confirm to proceed.")
    out.append("=" * 78)
    return out


def run_deletion(targets, delay, manifest_path):
    """Delete each target in turn, recording every outcome.

    Returns (counts, aborted) where aborted is None, or the reason the run stopped
    early - a rejected token. Nothing is recorded for unattempted messages, so a re-run
    with a valid token picks up exactly where the abort happened.

    Paces itself: the requested delay is a floor, not a promise. Every 429 widens the gap
    between requests, and a long clean streak narrows it again, so the run settles near
    whatever rate Discord is actually willing to accept.
    """
    counts = Counter()
    aborted = None
    base_delay = delay
    current_delay = delay
    streak = 0

    logger.info(f"Deleting {len(targets):,} message(s), {delay:.2f}s apart to start - this is not reversible")

    try:
        # Every outcome is flushed as it happens. A record of what was destroyed is the
        # only thing that survives the operation, so it must not be lost to a crash.
        with (
            open(manifest_path, "a+", encoding="utf-8") as manifest,
            alive_bar(total=len(targets), title="Deleting") as bar,
        ):
            for index, message in enumerate(targets):
                try:
                    status, detail, throttled = delete_message(message["channel_id"], message["id"])
                except DiscordAccessError as exc:
                    aborted = str(exc)
                    logger.error(f"Token rejected ({exc}); stopping with {len(targets) - index:,} message(s) unattempted")
                    break
                counts[status] += 1

                record = {
                    "id": message["id"],
                    "channel_id": message["channel_id"],
                    "author_id": (message.get("author") or {}).get("id"),
                    "posted": retriever.timestamp_from_snowflake(message["id"]).isoformat(),
                    "content": message.get("content", ""),
                    "attachments": [a.get("filename") for a in message.get("attachments") or []],
                    "status": status,
                    "detail": detail,
                }
                manifest.write(f"{json.dumps(record)}\n")
                manifest.flush()

                if throttled:
                    streak = 0
                    widened = min(current_delay * THROTTLE_GROWTH**throttled, MAX_DELAY)
                    if widened > current_delay:
                        logger.info(f"Rate limited - slowing to {widened:.1f}s between deletions")
                    current_delay = widened
                else:
                    streak += 1
                    if streak >= RECOVERY_STREAK and current_delay > base_delay:
                        current_delay = max(base_delay, current_delay * THROTTLE_DECAY)
                        streak = 0

                if status == STATUS_FAILED:
                    logger.warning(f"Message {message['id']}: {detail}")
                elif status == STATUS_NO_ACCESS:
                    logger.warning(f"No permission to delete {message['id']} in {message['channel_id']}")
                bar()

                # Pace every request except the last, so a single deletion is not
                # followed by a pointless wait.
                if current_delay and index + 1 < len(targets):
                    time.sleep(current_delay)
    except KeyboardInterrupt:
        done = sum(counts.values())
        logger.warning(
            f"Interrupted after {done:,} of {len(targets):,}. Re-run the same command: "
            f"what is already recorded in {manifest_path} will be skipped without "
            "touching the API."
        )
        raise

    return counts, aborted


def build_summary(counts, manifest_path):
    out = ["", "=" * 78, "DELETION SUMMARY", "=" * 78]
    order = [STATUS_DELETED, STATUS_ALREADY_GONE, STATUS_NO_ACCESS, STATUS_FAILED]
    labels = {
        STATUS_DELETED: "deleted",
        STATUS_ALREADY_GONE: "already gone (nothing to do)",
        STATUS_NO_ACCESS: "no permission in that channel",
        STATUS_FAILED: "FAILED - re-run to retry",
    }
    width = max(len(labels[s]) for s in order)
    for status in order:
        if counts[status]:
            out.append(f"  {labels[status]:<{width}}  {counts[status]:>7,}")
    out.append("-" * 78)
    out.append(f"  Record of what was removed: {manifest_path}")
    out.append("=" * 78)
    return out


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Delete every logged message by one or more users. Intended for honouring an "
            "erasure request. Previews by default; --confirm actually deletes."
        )
    )
    parser.add_argument("logfile", help="JSONL log listing the messages to delete: plain .jsonl or zstd .jsonl.zst")
    parser.add_argument("user_ids", nargs="+", help="One or more author IDs to wipe")
    parser.add_argument(
        "--confirm",
        action="store_true",
        help="Actually delete. Without this, the run only reports what it would do.",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=DEFAULT_DELAY,
        help=(
            f"Seconds between deletions to start with (default: {DEFAULT_DELAY}). This is "
            "a floor: the run slows itself further whenever Discord rate limits it."
        ),
    )
    parser.add_argument(
        "--manifest",
        help=(
            "Record of what has been deleted, also used to resume (default: "
            "deleted_<user ids>.jsonl). Messages already recorded here are skipped "
            "without contacting Discord."
        ),
    )
    parser.add_argument(
        "--restart",
        action="store_true",
        help="Ignore the existing manifest and re-check every message from the beginning",
    )
    args = parser.parse_args()

    if args.delay < 0:
        logger.error("--delay cannot be negative")
        sys.exit(1)

    # Streamed, not loaded: only the targeted author's messages are kept, so a 1 GB log
    # does not become several GB of parsed dicts just to select a few hundred targets.
    total = 0

    def logged_messages():
        nonlocal total
        for message in iter_log(args.logfile):
            total += 1
            yield message

    targets = targets_from_log(logged_messages(), args.user_ids)
    if not total:
        logger.error(f"No usable messages found in {args.logfile}")
        sys.exit(1)
    logger.info(f"Log holds {total:,} messages; {len(targets):,} match the given user(s)")

    manifest_path = args.manifest or manifest_filename(args.user_ids)

    # Skipping settled messages is what makes an interrupted run cheap to continue: no
    # request, no rate limit, no waiting through work that is already done.
    done = set() if args.restart else already_done(manifest_path)
    if done:
        remaining = [m for m in targets if str(m["id"]) not in done]
        logger.info(f"{len(done):,} already settled in {manifest_path}; {len(remaining):,} left to delete")
        targets = remaining

    if not args.confirm:
        print("\n".join(build_preview(targets, args.user_ids)))
        return

    if not targets:
        logger.info("Nothing left to delete")
        return

    retriever.HTTPX_CLIENT = build_client(get_auth_token())

    try:
        counts, aborted = run_deletion(targets, args.delay, manifest_path)
    except KeyboardInterrupt:
        sys.exit(130)

    print("\n".join(build_summary(counts, manifest_path)))

    # Anything short of "every targeted message is gone" must exit non-zero: this tool
    # honours erasure requests, and a false success here means someone's messages quietly
    # continue to exist.
    if aborted:
        logger.error("Stopped early: the token was rejected. Fix DISCORD_TOKEN and re-run.")
        sys.exit(1)
    if counts[STATUS_FAILED]:
        logger.error(f"{counts[STATUS_FAILED]} deletion(s) failed; re-run to retry them")
        sys.exit(1)
    if counts[STATUS_NO_ACCESS]:
        logger.error(
            f"{counts[STATUS_NO_ACCESS]} message(s) could not be deleted for lack of "
            "permission. They still exist - re-run once access is restored."
        )
        sys.exit(1)


if __name__ == "__main__":
    main()
