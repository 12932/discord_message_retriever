"""Fetch everything posted since an existing log was taken.

Points at a JSONL log, works out the newest message already recorded for each channel,
and retrieves only what has appeared since. The log is its own state file: there is no
sidecar cursor to drift out of sync with what is actually on disk.

Grows that log in place, which is what makes "the log is its own state file" true: the
cursor only advances if the new messages land where the next run will read them. The
alternative, a separate dated file, is a snapshot rather than an archive - it records the
channels that had something new and says nothing at all about the ones that did not, so
topping up from it in turn would re-read every quiet channel from its creation. That is
`--no-append`, for when a snapshot is genuinely what you want.
"""

import argparse
import contextlib
import json
import sys
import threading
import time
from collections import Counter
from typing import NamedTuple

from alive_progress import alive_bar
from loguru import logger

from discord_message_retriever import attachments as attachments_module
from discord_message_retriever import emotes as emotes_module
from discord_message_retriever import exclude as exclude_module
from discord_message_retriever import retriever
from discord_message_retriever import spot as spot_module
from discord_message_retriever.backoff import DEFAULT_DATA_DIR, AccessBackoff, format_delay
from discord_message_retriever.dormancy import ThreadSchedule
from discord_message_retriever.logfile import ensure_trailing_newline, scan_log
from discord_message_retriever.retriever import (
    ChannelDescription,
    DiscordAccessError,
    DiscordApiError,
    build_client,
    collect_threads,
    get_auth_token,
    get_guild_channels,
    get_guild_id_from_channel_id,
    get_guild_name,
    get_message_count,
    iter_message_pages,
    log_filename,
    message_channel_ids,
    stop_writer,
    write_worker,
)

# Channel labels are padded so the counts line up. Capped, because one enormous channel
# name would otherwise indent every other row clean off the 78-column box.
MAX_LABEL_WIDTH = 52


class Discovery(NamedTuple):
    """What one discovery pass learned about the guild."""

    guild_id: str | None
    new_ids: list
    failures: list
    # Thread id -> newest message Discord reports for it (None when it did not say).
    threads: dict
    # Ids the exclusion filter resolved against the guild listing - the literal ones plus
    # every channel a name pattern matched, and every thread under an excluded parent. The
    # caller uses it to drop matching channels already in the log, not only new ones.
    excluded: set = frozenset()


class Deferral(NamedTuple):
    """A target this run did not ask about, and why.

    The reason lives on the record rather than in which list it landed in, because the
    summary has to report the two kinds separately - a channel we have lost access to
    and a thread that has simply gone quiet are very different news.
    """

    channel_id: str
    wait_seconds: float | None
    reason: str = "no-access"


def content_age_seconds(after_id, now=None):
    """How long ago the newest message logged for this channel was posted.

    The cursor is a snowflake and every Discord id carries its own creation time, so a
    thread's dormancy costs neither a request nor a sidecar - the log dates its own last
    word. Compared against time.time() rather than a naive datetime, which would be
    silently wrong by the local UTC offset.
    """
    now = now if now is not None else time.time()
    return now - retriever.timestamp_from_snowflake(after_id).timestamp()


def channel_label(name, channel_id, width=MAX_LABEL_WIDTH):
    """`#name (id)`, trimmed to `width` by shortening the name and never the id.

    The id is the part you would paste into a re-run, so it survives intact; a name long
    enough to need trimming is still recognisable from its first few characters.
    """
    label = f"#{name} ({channel_id})"
    if len(label) <= width:
        return label

    room = width - len(f"# ({channel_id})") - 1
    if room < 1:
        # The id alone already fills the column; nothing sensible left to trim.
        return label
    return f"#{name[:room]}… ({channel_id})"


def topup_channel(channel_id, after_id, bar=None, pipeline=None, emote_pipeline=None):
    """Queue every message in `channel_id` newer than `after_id`.

    Returns (count, status) where status is "ok", "no-access" or "truncated". A truncated
    channel has NOT been brought up to date, and the caller must say so.

    `pipeline` is a DownloadPool when attachments are wanted; their signed URLs are
    spent in the background as each page arrives, which matters doubly here - appending
    is the default, so the cursor moves past these messages for good.

    `emote_pipeline` is an EmotePool when emotes and stickers are wanted, and carries
    none of that urgency: those URLs never expire, and the log itself is a permanent
    record of every id in it, so anything missed here can be fetched later with
    `discord-emote-download` pointed at the log.
    """
    count = 0
    try:
        for page in iter_message_pages(channel_id, after_id):
            for message in page:
                # Written first, submitted second: the writer queue never blocks and the
                # pipeline can, so anything being fetched is already in the log.
                retriever.write_queue.put(json.dumps(message))
                if pipeline is not None:
                    pipeline.submit(attachments_module.collect_jobs(message))
                if emote_pipeline is not None:
                    emote_pipeline.submit(emotes_module.collect_jobs(message))
            count += len(page)
            if bar:
                bar(len(page))
            if pipeline is not None:
                pipeline.drain_results()
            if emote_pipeline is not None:
                emote_pipeline.drain_results()
    except DiscordAccessError as exc:
        logger.warning(f"Skipping channel {channel_id}: {exc}")
        return count, "no-access"
    except DiscordApiError as exc:
        logger.error(f"Channel {channel_id} stopped early after {count} new message(s): {exc}")
        return count, "truncated"

    return count, "ok"


def channel_is_idle(description, after_id):
    """True when the channel object says nothing was posted past our cursor.

    Discord moves last_message_id forward on every message create. It can point at a
    since-deleted message - overstating activity, which costs one search that answers
    0 - and, like the search index, it can briefly lag a message posted seconds ago.
    Either way it only skips the search call: the channel stays in the plan and the
    fetch remains the ground truth, so a stale verdict costs an estimate, never a
    message. Absent or unparsable reads as not idle, which is the old behavior.
    """
    return description is not None and description.last_message_id is not None and description.last_message_id <= after_id


def plan_targets(
    targets,
    backoff=None,
    recheck_all=False,
    schedule=None,
    threads=None,
    recheck_threads=False,
):
    """Resolve each channel's name and estimate how much is new, before fetching starts.

    Returns (plan, estimated_total, deferred) where plan is a list of
    (channel_id, after_id, note, name) in the order they will be read, and deferred is
    a list of Deferral for the targets this run did not ask about at all. `note` is the
    summary flag from absence_note, or None for a target the log already covers; it is
    carried through untouched and never steers what gets fetched.

    The estimate comes from the search endpoint bounded by the cursor the log already
    gives us, so it costs one extra request per channel and turns an unbounded progress
    bar into one that can show a percentage. It is only an estimate: search is indexed
    rather than live, so something posted moments ago may not be counted yet, and a
    channel whose search is restricted reports nothing at all. It sizes the bar and
    never decides what gets fetched.

    Channels whose own object shows nothing past the cursor are not searched at all -
    the search could only answer 0 there, and on a mostly quiet guild those calls were
    the bulk of the run's traffic against Discord's most rate-limited endpoint. The
    channel is still planned and fetched. `--recheck-all` forces the search everywhere.

    `backoff` skips channels that have refused us recently, which is what stops a guild's
    worth of hidden channels costing two rate-limited requests each on every single run.
    A refusal here is recorded before the second request is even attempted, so a lost
    channel costs one request rather than two.

    `schedule` and `threads` together skip threads that have gone quiet: `threads` says
    which targets are threads and what Discord last reported for them, and `schedule`
    says whether each is due. A skipped thread costs nothing at all, and its cursor is
    untouched, so the next check still fetches everything since the log.
    """
    plan = []
    estimated_total = 0
    unavailable = []
    deferred = []
    idle_skipped = 0
    searched = 0

    if backoff is not None and not recheck_all:
        due = {}
        for channel_id, target in targets.items():
            if backoff.due(channel_id):
                due[channel_id] = target
            else:
                deferred.append(Deferral(channel_id, backoff.wait_remaining(channel_id)))
        targets = due

    if deferred:
        logger.info(
            f"Skipping {len(deferred)} channel(s) that recently refused access; "
            f"they are re-checked on a widening schedule (--recheck-all overrides)"
        )

    # Second pre-pass, and deliberately before the describe loop below: a target dropped
    # here is never described, never enters the plan, and so is never fetched either.
    # Skipping only one of those two requests would save nothing worth having.
    if schedule is not None and threads and not (recheck_all or recheck_threads):
        now = time.time()
        checking = {}
        dormant = []
        for channel_id, target in targets.items():
            after_id = target[0]
            if channel_id not in threads:
                # Ordinary channels always get checked, and so does anything this run
                # could not positively identify as a thread. The safe answer is the
                # fallback, so a failed discovery degrades to today's behaviour.
                checking[channel_id] = target
                continue
            last_seen = threads[channel_id]
            if last_seen is not None and last_seen > after_id:
                # Discovery already told us, for free, that there is something past the
                # cursor. Revival outranks any schedule.
                checking[channel_id] = target
                continue
            age = content_age_seconds(after_id, now)
            if schedule.due(channel_id, age, now):
                checking[channel_id] = target
            else:
                wait = schedule.wait_remaining(channel_id, age, now)
                dormant.append(Deferral(channel_id, wait, "dormant"))
        targets = checking
        if dormant:
            logger.info(
                f"Not checking {len(dormant):,} thread(s) with nothing new for a long "
                f"time; they are on a slower schedule (--recheck-threads overrides)"
            )
        deferred.extend(dormant)

    if not targets:
        return plan, estimated_total, deferred

    # One request per channel to describe it, plus a search only for the ones that turn
    # out to have something new, so on a large guild this is a visible pause. Say what
    # it is doing and show it moving - and do not promise a search per channel, which is
    # exactly what this no longer does.
    logger.info(f"Checking {len(targets)} channel(s) for anything posted since the log")

    with alive_bar(total=len(targets), title="Checking") as bar:
        for channel_id, (after_id, note) in targets.items():
            description, status = retriever.try_describe_channel(channel_id)
            if status == "no-access":
                # An outright refusal, and the only thing that widens the schedule. A
                # rate limit or a transport error lands in "error" and is left alone:
                # backing off on those would stop reading channels we can still read.
                if backoff is not None:
                    wait = backoff.record_refusal(channel_id)
                    logger.warning(f"No access to channel {channel_id}; not asking again for {format_delay(wait)}")
                deferred.append(Deferral(channel_id, backoff.wait_remaining(channel_id) if backoff else 0))
                bar()
                continue

            if description is None:
                description = ChannelDescription("Unknown Channel", 0, None, None)
            name, is_dm, guild_id = description.name, description.is_dm, description.guild_id

            if status == "ok" and not recheck_all and channel_is_idle(description, after_id):
                # The channel object already answered "nothing past the cursor", so the
                # search could only say 0 - spend nothing asking. Only the estimate is
                # decided here; the channel is still planned and fetched below.
                idle_skipped += 1
                count = 0
            # Without a guild there is no search endpoint to ask, so do not invent a URL.
            elif status == "ok" and (is_dm or guild_id):
                searched += 1
                count = get_message_count(
                    channel_id,
                    "DM" if is_dm else "channel",
                    None if is_dm else guild_id,
                    min_id=after_id,
                )
            else:
                count = None

            # None is "could not ask"; 0 is a real answer and needs no apology.
            if count is None:
                unavailable.append(name)
            else:
                estimated_total += count
            plan.append((channel_id, after_id, note, name))
            bar()

    if idle_skipped:
        logger.info(
            f"{idle_skipped} channel(s) had nothing new since the log; the search "
            f"endpoint was asked about {searched} (--recheck-all forces all)"
        )
    if estimated_total:
        logger.info(f"About {estimated_total:,} new message(s) to fetch")
    if unavailable:
        # Partial coverage would let the bar finish early, so say why.
        shown = ", ".join(unavailable[:3]) + ("..." if len(unavailable) > 3 else "")
        logger.info(
            f"No estimate for {len(unavailable)} channel(s) ({shown}); search may be restricted there, so the total is a lower bound"
        )

    return plan, estimated_total, deferred


def _guild_probe_order(known_channel_ids, backoff):
    """Channel ids to try for the guild, the ones still answering first.

    Backed-off channels are moved to the back rather than dropped: if every channel in
    the log has gone quiet they are the only way left to learn the guild, and one
    request is a fair price for discovery still working at all. What this prevents is
    walking a hundred dead channels before reaching a live one.
    """
    if backoff is None:
        return list(known_channel_ids)
    due, deferred = [], []
    for channel_id in known_channel_ids:
        (due if backoff.due(channel_id) else deferred).append(channel_id)
    return due + deferred


def discover_new_channels(known_channel_ids, backoff=None, channel_filter=None):
    """Channel and thread ids in the guild that the log does not cover yet.

    The guild is inferred from a channel already in the log, so no extra argument is
    needed. Covers ordinary channels plus active and publicly archived threads. A
    channel that was unreadable when the log was taken counts as new too - which is
    exactly what picks it up again after permissions come back.

    Returns a Discovery. `failures` lists the listings that could not be completed; the
    caller reports them and refuses to call the run complete, since "the listing failed"
    and "nothing new exists" must not look alike.

    `threads` maps every id this pass could positively identify as a thread to the
    newest message Discord reports for it. Membership is what tells a thread from a
    channel later on, and the value is the free "there is something new here" signal -
    both taken from listings that were being walked anyway. It is empty whenever
    discovery could not run, which is what makes "check everything" the fallback.

    `channel_filter` skips excluded channels: this is where a name pattern is resolved to
    ids, against the guild listing, and excluded channels are dropped from discovery, have
    their threads left unlisted, and are collected into `Discovery.excluded` so the caller
    can also drop them from the log's existing targets. Excluding names needs this listing,
    so a run that cannot read it falls back to literal ids alone.

    Only one channel needs to answer for the guild to be known, so `backoff` is used to
    put the ones that have been answering first. A log whose first few channels have
    since been hidden would otherwise pay for them here on every run, having just been
    excused from paying for them in plan_targets.
    """
    channel_filter = channel_filter or exclude_module.ChannelFilter()
    for channel_id in _guild_probe_order(known_channel_ids, backoff):
        guild_id = get_guild_id_from_channel_id(channel_id)
        if not guild_id:
            continue

        logger.info("Discovering channels and threads not yet in the log...")
        failures = []
        candidates = []
        try:
            channels = get_guild_channels(guild_id)
        except DiscordAccessError as exc:
            # Lost access to the guild itself; its channels will all read as
            # no-access anyway, so this downgrades rather than fails the run.
            logger.warning(f"No access to guild {guild_id}'s channel listing ({exc})")
            channels = []
        except DiscordApiError as exc:
            failures.append(f"channel listing for guild {guild_id}: {exc}")
            channels = []

        # Names resolve to ids here, once, against the listing; every check after this is
        # an id test. A channel dropped here is never counted as new, never has its threads
        # listed, and lands in `excluded` so its counterpart already in the log goes too.
        excluded, matched = channel_filter.resolve(channels)
        exclude_module.report(matched, excluded)
        channels = [c for c in channels if str(c.get("id")) not in excluded]
        candidates.extend(message_channel_ids(channels))

        # One archived-thread listing per channel, so the channels already known to
        # refuse us are dropped first. Their threads are unreadable too, and this is the
        # third place a hidden channel would otherwise cost a rate-limited request on
        # every single run.
        listable = channels
        if backoff is not None:
            listable = [c for c in channels if backoff.due(c.get("id"))]
            if len(listable) != len(channels):
                logger.info(f"Not listing threads for {len(channels) - len(listable)} channel(s) under access backoff")

        threads, thread_failures = collect_threads(guild_id, listable)
        # A thread under an excluded parent is dropped and its id added to `excluded`, so a
        # forum channel's posts follow it out whether they were new or already in the log.
        threads, dropped = exclude_module.filter_threads(threads, excluded)
        excluded = excluded | set(dropped)
        candidates.extend(t.id for t in threads)
        failures.extend(thread_failures)

        known = set(known_channel_ids)
        new = [cid for cid in dict.fromkeys(candidates) if cid not in known]
        return Discovery(guild_id, new, failures, {t.id: t.last_message_id for t in threads if t.is_thread}, excluded)

    logger.warning("Could not determine a guild from the log; topping up only what it covers")
    # No listing was read, so no name could be resolved; literal ids still apply in main.
    return Discovery(None, [], [], {}, set(channel_filter.ids))


def soonest_wait(deferrals):
    """The nearest next-check among `deferrals`, in seconds.

    Tolerates an unknown wait: AccessBackoff.wait_remaining answers None for a channel
    it is not tracking, and one of those in the list used to take the whole summary down
    with a TypeError at the very end of a run.
    """
    known = [d.wait_seconds for d in deferrals if d.wait_seconds is not None]
    return min(known) if known else 0


def absence_note(channel_id, log_high_water, thread_ids):
    """Why a target absent from the log is absent, as a flag for the summary.

    "Absent from the log" and "created since the log was taken" are different facts, and
    only the second is news. A thread nobody ever posted in is absent from every log
    forever, so it is rediscovered on every re-check, and calling that a new channel was
    wrong twice over: an empty thread from 2022 is neither new nor a channel. It also
    buried the real thing - a channel that genuinely appeared since the log carries the
    same flag as one that has simply always been empty.

    Both halves of the comparison are free. Every Discord id is a snowflake encoding its
    own creation time, so comparing the target's id against the newest message id in the
    log compares their timestamps directly, and scan_log already has that high-water mark
    in hand. `thread_ids` is whatever discovery could positively identify as a thread,
    which is the same membership the dormancy schedule keys on.
    """
    noun = "THREAD" if channel_id in thread_ids else "CHANNEL"
    if int(channel_id) > log_high_water:
        return f"NEW {noun}"
    # Older than the log's newest message, yet nothing from it was ever recorded. Says
    # why the target is in the list without claiming it is news.
    return "no messages logged"


def build_summary(results, total_new, output_path, deferred=(), appending=False):
    """Human-readable wrap-up, ordered by how much each channel gained.

    `deferred` is the Deferrals for targets this run did not ask about, reported by
    reason and with their next check time: something that silently stops being read is
    the failure mode both skipping mechanisms could otherwise introduce.
    """
    out = ["", "=" * 78, "TOP-UP SUMMARY", "=" * 78]

    ordered = sorted(results, key=lambda r: (-r[2], r[0]))
    rows = [(channel_label(row[0], row[1]), row) for row in ordered]

    # Pad each column to its widest entry, so the counts form a straight edge.
    label_width = max((len(label) for label, _ in rows), default=0)
    count_width = max((len(f"{row[2]:,}") for _, row in rows), default=0)

    for label, (_, _, count, status, note) in rows:
        flags = []
        if note:
            flags.append(note)
        if status == "truncated":
            flags.append("INCOMPLETE - run again")
        if status == "no-access":
            flags.append("no access")
        suffix = f"   [{', '.join(flags)}]" if flags else ""
        out.append(f"  {label:<{label_width}}  {count:>{count_width},} new{suffix}")

    incomplete = [r for r in results if r[3] == "truncated"]
    skipped = [r for r in results if r[3] == "no-access"]

    out.append("-" * 78)
    out.append(f"  {total_new:,} new message(s) across {len(results)} channel(s)")
    if skipped:
        out.append(f"  {len(skipped)} channel(s) skipped for lack of access")
    no_access = [d for d in deferred if d.reason == "no-access"]
    dormant = [d for d in deferred if d.reason == "dormant"]
    if no_access:
        out.append(
            f"  {len(no_access)} channel(s) not asked about (no access recently); next check in {format_delay(soonest_wait(no_access))}"
        )
        out.append("    override the schedule with --recheck-all")
    if dormant:
        out.append(
            f"  {len(dormant):,} thread(s) not checked (nothing new for a long time); next check in {format_delay(soonest_wait(dormant))}"
        )
        out.append("    override the schedule with --recheck-threads")
    if incomplete:
        out.append(f"  {len(incomplete)} channel(s) INCOMPLETE - re-run to finish them")
    if total_new:
        out.append(f"  Written to: {output_path}")
    elif appending:
        # When appending, the "file" is the caller's own log, which very much exists.
        out.append("  Nothing new; the log is unchanged")
    else:
        out.append("  Nothing new; no file written")
    out.append("=" * 78)
    return out


def main():
    parser = argparse.ArgumentParser(description="Fetch Discord messages posted since an existing JSONL log was taken.")
    parser.add_argument("logfile", help="Existing log to top up from, and to grow in place: plain .jsonl or zstd .jsonl.zst")
    parser.add_argument(
        "--append",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "Append into the log rather than writing a separate dated file (default: "
            "on). --no-append gives a one-shot snapshot of what is new, leaving the log "
            "untouched - but that snapshot cannot be topped up from in turn, because it "
            "holds no record of the channels that had nothing new."
        ),
    )
    parser.add_argument(
        "--recheck-all",
        action="store_true",
        help=(
            "Ask about every channel, ignoring the access backoff, the dormancy "
            "schedule, and searching even channels that look idle. Use after regaining "
            "permissions rather than waiting for the schedule to come round."
        ),
    )
    parser.add_argument(
        "--recheck-threads",
        action="store_true",
        help=(
            "Check every thread this run, ignoring the dormancy schedule. Ordinary "
            "channels are always checked; this only affects threads quiet long enough "
            "to have been put on a slower cadence."
        ),
    )
    parser.add_argument(
        "--data-dir",
        default=DEFAULT_DATA_DIR,
        help=(
            f"Where the machine-local state lives - the request identity and cookies, the "
            f"access backoff, and the thread re-check schedule (default: {DEFAULT_DATA_DIR}). "
            f"Safe to delete; costs one slow run."
        ),
    )
    # Only for --no-append's separate file: an appended log always keeps its own format.
    retriever.add_zstd_argument(parser)
    attachments_module.add_arguments(parser)
    spot_module.add_spot_arguments(parser, with_log=False)
    emotes_module.add_arguments(parser)
    exclude_module.add_arguments(parser)
    args = parser.parse_args()
    attachments_module.validate_arguments(args)
    emotes_module.validate_arguments(args)
    if args.spot and not args.download_attachments:
        logger.error("--spot encodes downloaded attachments, so it needs --download-attachments")
        sys.exit(1)
    if args.spot and args.defer_compression:
        logger.error("--spot and --defer-compression contradict each other: one encodes now, the other later")
        sys.exit(1)

    channel_filter = exclude_module.from_args(args)

    # --data-dir moves every piece of machine-local state together: the identity and
    # cookies persisted by build_client alongside the access backoff and thread schedule
    # below, rather than leaving those two in the default .data while the rest relocates.
    retriever.HTTPX_CLIENT = build_client(get_auth_token(), args.data_dir)

    # What we learned last time about which channels refuse us, and when we last looked
    # at each thread. Both optimisations, never sources of truth: losing either costs a
    # slow run, not a failed one.
    backoff = AccessBackoff.load(args.data_dir)
    schedule = ThreadSchedule.load(args.data_dir)

    # Streamed: only the per-channel high-water marks are kept, not the messages.
    total_logged, latest = scan_log(args.logfile)
    logger.info(f"Log holds {total_logged:,} messages across {len(latest)} channel(s)")

    # channel id -> (cursor to resume from, summary flag for a target the log misses)
    targets = {cid: (after_id, None) for cid, after_id in latest.items()}

    # The newest message anywhere in the log, which dates the log itself. Every id is a
    # snowflake, so this is all absence_note needs to tell a target that appeared since
    # from one that predates the log and has simply never had anything recorded.
    log_high_water = max(latest.values(), default=0)

    discovery = discover_new_channels(list(latest), backoff, channel_filter)
    guild_id, discovery_failures = discovery.guild_id, discovery.failures

    # Drop excluded channels that are already in the log. Discovery kept them out of
    # new_ids; this takes out their counterparts the log already holds, so an excluded
    # channel is skipped whether it is new or long-standing. The literal ids are dropped
    # even when discovery could not read the listing to resolve names.
    excluded = set(channel_filter.ids) | discovery.excluded
    if excluded:
        dropped = [cid for cid in targets if cid in excluded]
        for cid in dropped:
            del targets[cid]
        if dropped:
            logger.info(f"Skipping {len(dropped)} excluded channel(s)/thread(s) already in the log")

    for channel_id in discovery.new_ids:
        # A channel or thread the log never saw is read from its own creation, which
        # the id itself encodes.
        targets[channel_id] = (
            int(channel_id) - 1,
            absence_note(channel_id, log_high_water, discovery.threads),
        )
    if discovery.new_ids:
        logger.info(f"Found {len(discovery.new_ids)} channel(s)/thread(s) not present in the log")
    for failure in discovery_failures:
        logger.warning(f"Discovery incomplete: {failure}")

    guild_name = get_guild_name(guild_id) if guild_id else "topup"
    if args.append:
        # The default, because the log being its own state file only works if the state
        # actually advances. A separate file holds the new messages and nothing else, so
        # the channels that were quiet this run leave no trace in it at all - and the
        # next top-up, pointed at that file, would read every one of them as a channel it
        # has never seen and fetch its whole history from creation. Appending is what
        # keeps a chain of top-ups a chain rather than a pile to merge by hand.
        output_path = args.logfile
        # An interrupted earlier run can leave the final line unterminated (or, in a zstd
        # log, a torn final frame); appending straight onto it would lose the new messages.
        # The writer then keeps the log's own format, plain or zstd, whatever its name.
        ensure_trailing_newline(output_path)
    else:
        output_path = log_filename("discord_topup", guild_id or "log", guild_name, retriever.jsonl_extension(args.no_zstd))

    writer_thread = threading.Thread(target=write_worker, args=[str(output_path)], daemon=True)
    writer_thread.start()

    # Downloads run in the background while messages are fetched, exactly as in the
    # retriever - the URLs these pages return are freshly signed and short-lived.
    pipeline = None
    if args.download_attachments:
        pipeline = attachments_module.DownloadPool(args.attachment_dir, attachments_module.settings_from_args(args))

    # Unlike the attachment pipeline above, this one is under no time pressure at all -
    # see topup_channel - and it is on by default. A top-up is the case that most wants
    # it: it sees only the handful of messages posted since last time, so the emotes in
    # them are nearly all already on disk from earlier runs and answered by one dict
    # lookup each, and the few genuinely new ones are exactly what a growing archive
    # would otherwise be quietly missing.
    emote_pipeline = None
    if args.download_emotes:
        emote_pipeline = emotes_module.EmotePool(
            args.emote_dir,
            args.sticker_dir,
            emotes_module.settings_from_args(args),
            workers=args.emote_workers,
        )

    results = []
    total_new = 0
    deferred = []
    interrupted = False
    try:
        # Inside the try: on a large guild planning is the long serial stretch, and a
        # Ctrl-C during it must still save what the backoff learned and print a summary.
        plan, estimated_total, deferred = plan_targets(
            targets,
            backoff,
            args.recheck_all,
            schedule=schedule,
            threads=discovery.threads,
            recheck_threads=args.recheck_threads,
        )

        # An estimate of zero means "unknown", not "nothing": a restricted search and an
        # idle channel look identical from here, so fall back to an unbounded bar.
        with (
            alive_bar(total=estimated_total or None, title="Messages") as bar,
            pipeline.report_to(bar) if pipeline else contextlib.nullcontext(),
            # One text slot per bar, so the attachment pool wins when both are running.
            emote_pipeline.report_to(bar, text=pipeline is None) if emote_pipeline else contextlib.nullcontext(),
        ):
            for channel_id, after_id, note, name in plan:
                count, status = topup_channel(channel_id, after_id, bar, pipeline=pipeline, emote_pipeline=emote_pipeline)
                results.append((name, channel_id, count, status, note))
                total_new += count
                # A channel can pass the planning probe and still refuse the messages
                # themselves, so the fetch is the other place the schedule learns. Only
                # an outright refusal counts; "truncated" is a rate limit or a blip.
                if status == "no-access":
                    wait = backoff.record_refusal(channel_id)
                    deferred.append(Deferral(channel_id, wait))
                elif status == "ok":
                    backoff.record_success(channel_id)
                    # Only a completed check counts. "truncated" means the thread was
                    # NOT brought up to date, and putting it to sleep for a month on the
                    # strength of a rate limit is how a delay becomes a loss.
                    if channel_id in discovery.threads:
                        schedule.record_check(channel_id)
    except KeyboardInterrupt:
        interrupted = True
        logger.info("Exiting because of CTRL-C - flushing what was already fetched")
    finally:
        stop_writer(writer_thread)
        # Saved even on an interrupt: what we learned about access and about which
        # threads are up to date is still true, and re-learning it is what costs the
        # slow run these exist to avoid.
        backoff.save()
        schedule.save()

    print("\n".join(build_summary(results, total_new, output_path, deferred, appending=args.append)))

    # The downloads ran alongside the fetch; only the in-flight tail is left. On an
    # interrupt the unresolved jobs are saved instead of dropped - the log has already
    # taken their messages and the cursor with them, so no later top-up will ever see
    # these URLs again, and dropping them here would lose the attachments for good.
    download_counts = Counter()
    compress_counts = Counter()
    if pipeline is not None:
        try:
            if interrupted:
                pipeline.abandon()
            else:
                pipeline.finish()
        except KeyboardInterrupt:
            interrupted = True
            logger.warning("Interrupted while downloads were draining")
            pipeline.abandon()
        finally:
            pipeline.close()

        download_counts = pipeline.counts
        if pipeline.submitted or pipeline.seen:
            logger.info(f"Attachment downloads: {attachments_module.summarise(download_counts)}")
        else:
            logger.info("No attachments found in the new messages")

        if not interrupted and not args.defer_compression:
            try:
                settings = attachments_module.settings_from_args(args)
                # The spool can hold leftovers from earlier runs as well as this one's, so
                # the spot phase looks for URLs in the log being topped up and, with
                # --no-append, in the snapshot just written. The writer has stopped by now,
                # so both are complete on disk.
                spot_logs = list(dict.fromkeys([str(args.logfile), str(output_path)]))
                # The top-up's own Discord session is live, so expired URLs can be re-signed.
                spot_module.run_best_effort(args.attachment_dir, settings, args, spot_logs, fetch_message=retriever.get_message)
                compress_counts = attachments_module.run_compress_phase(args.attachment_dir, settings)
            except KeyboardInterrupt:
                interrupted = True
                logger.warning("Compression interrupted - nothing is lost; resume any time with `discord-attachment-compress`")
            else:
                if compress_counts:
                    logger.info(f"Attachment compression: {attachments_module.summarise(compress_counts)}")

        remaining_spool = attachments_module.spooled_files(args.attachment_dir)
        if remaining_spool:
            logger.info(
                f"{len(remaining_spool)} downloaded attachment(s) await compression; run "
                f"`discord-attachment-compress` whenever convenient - the bytes are local, "
                f"so there is no deadline"
            )

    emote_counts = Counter()
    if emote_pipeline is not None:
        try:
            # No abandon() to mirror: nothing here can be stranded by an interrupt.
            if not interrupted:
                emote_pipeline.finish()
        except KeyboardInterrupt:
            interrupted = True
            logger.warning("Interrupted while emote downloads were draining - nothing is lost")
        finally:
            emote_pipeline.close()

        emote_counts = emote_pipeline.counts
        if emote_pipeline.submitted or emote_pipeline.seen:
            logger.info(f"Emotes and stickers: {emotes_module.summarise(emote_counts)}")
        else:
            logger.info("No emotes or stickers found in the new messages")

    if retriever.writer_failed.is_set():
        logger.error(f"Output was NOT written: the writer could not use {output_path}")
        sys.exit(1)
    if interrupted:
        sys.exit(130)
    if download_counts[attachments_module.STATUS_FAILED]:
        logger.error(
            f"{download_counts[attachments_module.STATUS_FAILED]} attachment download(s) failed. "
            "Re-run soon to retry them - CDN links expire about a day after they are issued."
        )
        sys.exit(1)
    if compress_counts[attachments_module.STATUS_FAILED]:
        logger.error(
            f"{compress_counts[attachments_module.STATUS_FAILED]} attachment(s) would not "
            "compress and stay spooled; retry with `discord-attachment-compress`."
        )
        sys.exit(1)
    # Only STATUS_FAILED: a deleted emote or an unknown sticker format answers the same
    # on every re-run, so failing for those would be an exit nobody could clear.
    if emote_counts[emotes_module.STATUS_FAILED]:
        logger.error(
            f"{emote_counts[emotes_module.STATUS_FAILED]} emote/sticker download(s) failed. "
            "Re-run whenever suits, or point `discord-emote-download` at the log."
        )
        sys.exit(1)
    if any(status == "truncated" for _, _, _, status, _ in results):
        logger.error("Some channels are incomplete; re-run to finish them")
        sys.exit(1)
    if discovery_failures:
        logger.error("Discovery was incomplete: channels or threads created since the log may be missing. Re-run to retry.")
        sys.exit(1)


if __name__ == "__main__":
    main()
