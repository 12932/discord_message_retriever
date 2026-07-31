"""Check threads that have gone quiet on a slower schedule.

A large guild accumulates threads without limit - a forum post from two years ago is a
thread, and once it is in the log it is in the top-up's target list forever. Each one
costs two requests on every run: `try_describe_channel` in `plan_targets`, then the
message walk. Five thousand dead threads is roughly ten thousand requests per top-up,
and the damage is the one `backoff.py` already describes - the volume pushes the whole
serial run into 429 territory, where a single request can cost
`MAX_ATTEMPTS * MAX_SERVER_DELAY`.

So a thread nobody has posted in for a year is checked monthly rather than every run,
and one quiet for a fortnight is checked weekly. Only the *cadence* changes: a deferred
thread's cursor is untouched, so the next check fetches everything since it. Deferral
delays retrieval and cannot lose a message.

Only one fact needs storing, and it is the one the log genuinely cannot answer:

  - HOW LONG a thread has been quiet needs no state at all. The log's cursor for a
    thread is a snowflake, and every Discord id carries its own creation time, so the
    log dates its own last word.
  - WHEN WE LAST CHECKED it cannot be derived from anything, because a thread we checked
    and found empty leaves no trace behind. That is the whole sidecar.

Two design decisions here look wrong at a glance and are not.

**A second file, rather than a field on `channel_access.json`.** The shapes are nearly
identical and the semantics are opposite. An archived thread is not refusing us: it
answers perfectly, with nothing. `AccessBackoff.record_success` *deletes* its entry, so
that regaining access costs one slow run rather than five; a successful dormancy check
must do the reverse and *write* one. Sharing a file would mean a successful read either
wiping the dormancy record or resurrecting the access record, depending on which
mechanism got there first.

**`last_checked` is stored; `next_due` is computed.** A thread that keeps ageing has to
migrate from the weekly tier to the monthly one *without being checked first* - and a
stored `next_due` can only widen at the moment a check happens, which is precisely the
moment this exists to avoid spending. `AccessBackoff` can legitimately cache `next_due`
because its interval is a function of `failures`, which lives in the same file; here the
interval is a function of the log cursor, which moves independently and behind this
file's back. `last_checked` is a fact, `next_due` is an opinion, and editing the tiers
below then takes effect on the next run with no migration and no version bump.

Like the access backoff, this file is an optimisation and never a source of truth:
deleting or corrupting it costs one slow run and nothing else, and every read path treats
damage as "start fresh". Concurrent top-ups share it; the atomic write keeps it
uncorrupted and last-writer-wins loses at most one run's records.
"""

import json
import os
import time

from loguru import logger

from discord_message_retriever.backoff import DEFAULT_DATA_DIR

STATE_FILENAME = "thread_dormancy.json"
STATE_VERSION = 1

# (quiet for longer than, check no more often than), slowest tier first: the first
# threshold a thread clears wins. Anything quieter than none of them falls through to
# zero, meaning "check on every run" - which is what an active thread should do.
RECHECK_TIERS = (
    (365 * 24 * 60 * 60, 30 * 24 * 60 * 60),  # over a year quiet -> monthly
    (14 * 24 * 60 * 60, 7 * 24 * 60 * 60),  # over a fortnight  -> weekly
)


def recheck_interval(content_age):
    """Minimum seconds between checks for a thread quiet for `content_age` seconds.

    Zero means every run, which is the answer for anything recently active.
    """
    for threshold, interval in RECHECK_TIERS:
        if content_age > threshold:
            return interval
    return 0


class ThreadSchedule:
    """When each thread was last checked, so quiet ones can be checked less often.

    Keyed flat by thread id, like the access backoff and for the same reason: snowflakes
    are globally unique, so one file serves every guild and every log.
    """

    def __init__(self, path, entries=None):
        self.path = path
        self._entries = entries or {}
        self._dirty = False

    # -- persistence -------------------------------------------------------------------

    @classmethod
    def load(cls, data_dir=DEFAULT_DATA_DIR):
        """Read the state, treating anything unreadable as an empty one.

        An optimisation, never a source of truth, so damage must cost a slow run rather
        than a failed one - every thread simply gets checked again.
        """
        path = os.path.join(data_dir, STATE_FILENAME)
        try:
            with open(path, encoding="utf-8") as handle:
                data = json.load(handle)
        except FileNotFoundError:
            return cls(path)
        except (OSError, json.JSONDecodeError) as exc:
            logger.warning(f"Ignoring unreadable {path} ({exc}); every thread will be re-checked")
            return cls(path)

        if not isinstance(data, dict) or data.get("version") != STATE_VERSION:
            logger.warning(f"Ignoring {path}: not a version {STATE_VERSION} state file")
            return cls(path)

        entries = {}
        for thread_id, entry in (data.get("threads") or {}).items():
            if isinstance(entry, dict) and isinstance(entry.get("last_checked"), int | float):
                entries[str(thread_id)] = entry
        return cls(path, entries)

    def save(self):
        """Write the state back, if anything changed. Failure to save is not fatal."""
        if not self._dirty:
            return
        try:
            parent = os.path.dirname(self.path)
            if parent:
                os.makedirs(parent, exist_ok=True)
            # Staged and renamed, so a crash mid-write cannot lose the whole record.
            partial = f"{self.path}.{os.getpid()}.part"
            with open(partial, "w", encoding="utf-8") as handle:
                json.dump({"version": STATE_VERSION, "threads": self._entries}, handle, indent=2)
            os.replace(partial, self.path)
            self._dirty = False
        except OSError as exc:
            logger.warning(f"Could not save {self.path}: {exc}")

    # -- the schedule ------------------------------------------------------------------

    def due(self, thread_id, content_age, now=None):
        """Whether `thread_id`, quiet for `content_age` seconds, is worth checking now."""
        entry = self._entries.get(str(thread_id))
        if not entry:
            # Never checked. Always worth one look, whatever the thread's age suggests.
            return True
        now = now if now is not None else time.time()
        last_checked = entry["last_checked"]
        if last_checked > now:
            # The clock moved backwards between runs. A check recorded in the future is
            # not a fact about the past, and trusting it would park the thread for a
            # month; re-checking costs two requests.
            return True
        return now - last_checked >= recheck_interval(content_age)

    def record_check(self, thread_id, now=None):
        """Note that `thread_id` was checked and brought up to date.

        Only ever call this for a check that actually completed. Recording a truncated
        or refused one would defer the thread on the strength of a rate limit, which is
        how a delay turns into a loss.
        """
        self._entries[str(thread_id)] = {"last_checked": now if now is not None else time.time()}
        self._dirty = True

    # -- reporting ---------------------------------------------------------------------

    def wait_remaining(self, thread_id, content_age, now=None):
        """Seconds until `thread_id` is next due, or None if it is not being deferred."""
        entry = self._entries.get(str(thread_id))
        if not entry:
            return None
        now = now if now is not None else time.time()
        return entry["last_checked"] + recheck_interval(content_age) - now

    def tracked(self):
        """Every thread id the schedule has a record for."""
        return set(self._entries)
