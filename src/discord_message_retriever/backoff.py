"""Remember which channels we cannot read, so a top-up stops asking about them.

A guild that hides or archives a batch of channels makes every subsequent top-up slow.
Those channels stay in the log forever, so they stay in the target list forever, and
every run pays for them again - two requests each in `plan_targets`, one of them against
the heavily rate-limited search endpoint. The 403s themselves are cheap; the damage is
that the extra volume pushes the whole run into 429 territory, where a single request can
cost `MAX_ATTEMPTS * MAX_SERVER_DELAY` - up to 75 minutes of sleeping - for a channel
that will never return anything.

So we write down what we learn. A channel that refuses us is not asked again until its
next check falls due, on a schedule that widens the longer it keeps refusing: an hour,
then three, then a day, then a week, then a month.

Two rules keep this from becoming a data-loss bug wearing a performance fix's clothing:

  - Only outright refusals count. A 429 is Discord rate-limiting us, not evidence that
    access is gone, and backing off on it would silently stop reading channels we can
    still read. The caller must pass only "no-access", never "error".
  - Success clears the entry outright rather than decrementing it, so regaining access
    costs one slow run rather than five.

This is one of two pieces of sidecar state in the project, against the grain of "the log
is its own state file". It earns the exception: a channel absent from the log is
indistinguishable from one that was never seen, so *when we last failed to read it*
genuinely cannot be derived from the log. Losing this file costs one wasted re-check cycle
and nothing else, which is what makes the sidecar acceptable - every read path here treats
corruption and absence as "start fresh" rather than as an error. `dormancy.py` is the
other, and clears the same bar for the same reasons; see its docstring for why the two are
separate files rather than two fields.
"""

import json
import os
import time

from loguru import logger

# Beside logs/, relative so it follows wherever the tool is run from.
DEFAULT_DATA_DIR = ".data"
STATE_FILENAME = "channel_access.json"

# How long to wait after the Nth consecutive refusal. The last entry is the cap: a
# channel that has been gone for a month is almost certainly gone for good, but "almost"
# is why the schedule tops out at a month rather than at never.
SCHEDULE_SECONDS = (
    60 * 60,  # 1 hour
    3 * 60 * 60,  # 3 hours
    24 * 60 * 60,  # 1 day
    7 * 24 * 60 * 60,  # 1 week
    30 * 24 * 60 * 60,  # 1 month
)

STATE_VERSION = 1


def format_delay(seconds):
    """A rough human interval: "3h", "2d", "in the past". Precision would be noise here."""
    seconds = int(seconds)
    if seconds <= 0:
        return "now"
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 60 * 60:
        return f"{seconds // 60}m"
    if seconds < 24 * 60 * 60:
        return f"{seconds // 3600}h"
    return f"{seconds // 86400}d"


class AccessBackoff:
    """Per-channel record of consecutive refusals and when each is next worth trying.

    Keyed flat by channel id: snowflakes are globally unique, so there is nothing to
    namespace by and one file serves every guild and every log - the same argument the
    flat attachments directory rests on.
    """

    def __init__(self, path, entries=None):
        self.path = path
        self._entries = entries or {}
        self._dirty = False

    # -- persistence -------------------------------------------------------------------

    @classmethod
    def load(cls, data_dir=DEFAULT_DATA_DIR):
        """Read the state, treating anything unreadable as an empty one.

        This file is an optimisation, never a source of truth, so a corrupt or missing
        one must cost a slow run rather than a failed one.
        """
        path = os.path.join(data_dir, STATE_FILENAME)
        try:
            with open(path, encoding="utf-8") as handle:
                data = json.load(handle)
        except FileNotFoundError:
            return cls(path)
        except (OSError, json.JSONDecodeError) as exc:
            logger.warning(f"Ignoring unreadable {path} ({exc}); every channel will be re-checked")
            return cls(path)

        if not isinstance(data, dict) or data.get("version") != STATE_VERSION:
            logger.warning(f"Ignoring {path}: not a version {STATE_VERSION} state file")
            return cls(path)

        entries = {}
        for channel_id, entry in (data.get("channels") or {}).items():
            if isinstance(entry, dict) and isinstance(entry.get("failures"), int):
                entries[str(channel_id)] = entry
        return cls(path, entries)

    def save(self):
        """Write the state back, if anything changed. Failure to save is not fatal."""
        if not self._dirty:
            return
        try:
            parent = os.path.dirname(self.path)
            if parent:
                os.makedirs(parent, exist_ok=True)
            # Staged and renamed: a half-written state file would be discarded on the
            # next load anyway, but silently losing the whole record to a crash mid-write
            # is a worse trade than one extra rename.
            partial = f"{self.path}.{os.getpid()}.part"
            with open(partial, "w", encoding="utf-8") as handle:
                json.dump({"version": STATE_VERSION, "channels": self._entries}, handle, indent=2)
            os.replace(partial, self.path)
            self._dirty = False
        except OSError as exc:
            logger.warning(f"Could not save {self.path}: {exc}")

    # -- the schedule ------------------------------------------------------------------

    def due(self, channel_id, now=None):
        """Whether `channel_id` is worth asking about on this run."""
        entry = self._entries.get(str(channel_id))
        if not entry:
            return True
        return (now if now is not None else time.time()) >= entry.get("next_due", 0)

    def record_refusal(self, channel_id, now=None):
        """Note that Discord refused us this channel, and widen its next check.

        Only ever call this for an outright refusal - a 403 or 404. Passing a rate limit
        or a transport error here is the one way this feature can lose data.
        """
        now = now if now is not None else time.time()
        channel_id = str(channel_id)
        failures = self._entries.get(channel_id, {}).get("failures", 0) + 1
        wait = SCHEDULE_SECONDS[min(failures, len(SCHEDULE_SECONDS)) - 1]
        self._entries[channel_id] = {
            "failures": failures,
            "last_tried": now,
            "next_due": now + wait,
        }
        self._dirty = True
        return wait

    def record_success(self, channel_id):
        """Forget a channel that answered. Regaining access costs one slow run, not five."""
        if str(channel_id) in self._entries:
            del self._entries[str(channel_id)]
            self._dirty = True

    # -- reporting ---------------------------------------------------------------------

    def wait_remaining(self, channel_id, now=None):
        """Seconds until `channel_id` is next due, or None if it is not being skipped."""
        entry = self._entries.get(str(channel_id))
        if not entry:
            return None
        # .get, not ["next_due"]: load() only checks `failures` is an int, so a truncated
        # or hand-edited entry can reach here without one - and this module's whole promise
        # is that a damaged state file costs a slow run, never a crashed one.
        return entry.get("next_due", 0) - (now if now is not None else time.time())

    def failures(self, channel_id):
        """How many consecutive refusals `channel_id` has recorded."""
        return self._entries.get(str(channel_id), {}).get("failures", 0)

    def tracked(self):
        """Every channel id currently under backoff."""
        return set(self._entries)
