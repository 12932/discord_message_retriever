"""Adaptive per-route request pacing, so a rate-limited endpoint stops drawing 429s.

The search endpoint (`/guilds/{id}/messages/search`, which sizes every channel's progress
bar) is limited far more tightly than the rest of the API, and firing one search after
another saturates its bucket: the run 429s on nearly every call, waits out the retry, and
crawls. The per-request retry in `request_api_data` is reactive - it cleans up after a 429
that already happened - so on its own it never prevents the *next* one.

This is the proactive half. It spaces requests per route and tunes that spacing by result:

  - **Multiplicative increase, at once.** A 429 means slow down now, so the spacing at
    least doubles, and never drops below the `retry-after` Discord just asked for. That
    second rule is also what lets this follow Discord if they change the limits: the number
    comes from them, not from a constant here.
  - **Gradual decrease, but not below what a 429 taught us.** A run of clean responses eases
    the spacing back down, so a route that was briefly hot does not stay throttled for the
    rest of a multi-hour walk - yet never below the largest `retry-after` Discord has handed
    back, since a spacing under that window will simply 429 again. That floor is what turns
    "converge, then keep probing back into 429s" into "converge once and hold": on the search
    endpoint, which always sends a retry-after, it means a single teaching 429 and then none.
  - **Only this route's own limit teaches it, and not for ever.** A 429 for the global limit
    says nothing about this route's bucket, so it is waited out once and changes nothing.
    A `shared` (per-resource) one still teaches: whether search's limit is reported that
    way is not known, and learning from search is the point. And a retry-after is one sample: after FLOOR_TTL without a 429 the route
    forgets what it learned, so a stray one cannot slow the rest of a multi-hour walk. A
    limit that is real just teaches it again, at one 429 per FLOOR_TTL.

That is AIMD, the shape TCP uses to find a link's capacity without being told it; here it
finds the fastest rate a route will tolerate. On an endpoint that gives no retry-after it
keeps the classic probe-and-back-off, converging after a handful of 429s; on one that does,
it settles on the first.

Keyed by route - the URL with its snowflakes blanked - so the search endpoint paces itself
without touching the message walk, which shares neither its bucket nor its spacing. A route
never gets a 429 keeps its spacing at zero, so the walk pays nothing. The caller is a single
serial loop, so there is no lock.
"""

import re
import time
from collections import defaultdict

from loguru import logger

# AIMD constants. Deliberately not exposed as flags: the whole point is that it tunes
# itself, so there is nothing to set. A 429 at least doubles the spacing (GROWTH) and is
# floored at MIN_STEP when no header steers it; DECAY eases it back after RECOVERY clean
# responses; MAX_DELAY bounds every wait here, so a garbage retry-after or reset-after
# cannot park a route for longer. (The retry in `request_api_data` sleeps Discord's own
# ask first, to its own larger cap, so a genuine long wait is still honoured.) FLOOR_TTL
# is how long a route must run without a 429 before what one taught it is forgotten.
GROWTH = 2.0
DECAY = 0.9
RECOVERY = 12
MIN_STEP = 0.5
MAX_DELAY = 60.0
FLOOR_TTL = 15 * 60.0

_SNOWFLAKE = re.compile(r"/\d{5,}")


def route_key(url):
    """The pacing key for `url`: its path with query and snowflakes stripped.

    `/guilds/226.../messages/search?channel_id=947...` and every other channel's search
    collapse to one key, which is right - they share the one bucket - while the message
    walk's `/channels/{id}/messages` is a different key and paces independently.
    """
    return _SNOWFLAKE.sub("/{id}", url.split("?", 1)[0])


def _header_float(headers, name):
    """The header as a non-negative number, or None if absent, unparseable, negative or NaN."""
    try:
        value = float(headers.get(name))
    except TypeError, ValueError:
        return None
    return value if value >= 0 else None


def retry_after_seconds(headers):
    """How long Discord asked us to wait, from its own headers, or 0 if it did not say."""
    for name in ("retry-after", "x-ratelimit-reset-after"):
        value = _header_float(headers, name)
        if value is not None:
            return value
    return 0.0


def bucket_exhausted_for(headers):
    """Seconds until the bucket refills when this response spent the last of it, else None.

    A successful response whose `x-ratelimit-remaining` is 0 is a free warning that the
    *next* request would 429; waiting `x-ratelimit-reset-after` first turns that into no
    429 at all. Absent or unparseable headers answer None, which just leaves the AIMD
    spacing to do the work.
    """
    remaining = _header_float(headers, "x-ratelimit-remaining")
    if remaining is None or remaining > 0:
        return None
    return _header_float(headers, "x-ratelimit-reset-after")


class AdaptiveThrottle:
    """Per-route spacing that converges on the fastest rate a route will accept.

    `clock` and `sleep` are injectable so the schedule can be driven by a fake clock in a
    test without wall-clock waits; production uses monotonic time, which cannot jump
    backwards the way wall-clock can. `min_delay` is a spacing no route is ever paced
    faster than, whatever it learns - for the deleter, whose requests must never burst.
    """

    def __init__(self, clock=time.monotonic, sleep=time.sleep, min_delay=0.0):
        self._clock = clock
        self._sleep = sleep
        self._min = min_delay
        self._delay = defaultdict(lambda: min_delay)  # route -> steady-state seconds between requests
        self._next_ok = defaultdict(float)  # route -> clock() time the next request may go
        self._streak = defaultdict(int)  # route -> consecutive clean responses
        self._floor = defaultdict(float)  # route -> largest retry-after seen; decay stops here
        self._taught = defaultdict(float)  # route -> clock() time of the last 429 it learned from
        self._announced = defaultdict(float)  # route -> highest spacing already logged

    def wait(self, url):
        """Sleep until this route's next request is due. Call before every attempt."""
        route = route_key(url)
        due = self._next_ok[route] - self._clock()
        if due > 0:
            self._sleep(due)
        # Spaced from the send, so a request that draws no response at all is still paced.
        self._next_ok[route] = self._clock() + self._delay[route]

    def observe(self, url, status_code, headers=None):
        """Record the outcome and schedule when this route may next be hit."""
        route = route_key(url)
        headers = headers if headers is not None else {}
        now = self._clock()

        if status_code == 429:
            server = min(retry_after_seconds(headers), MAX_DELAY)
            # The global limit is not this route's bucket: wait it out, learn nothing.
            if not headers.get("x-ratelimit-global") and headers.get("x-ratelimit-scope") != "global":
                self._streak[route] = 0
                self._taught[route] = now
                # Discord's own retry-after is roughly the bucket's window, so a spacing below
                # it will 429 again. Remember the largest seen as a floor the recovery decay
                # cannot cross: that is what turns "converge, then keep probing back into 429s"
                # into "converge once and hold". It ratchets up, so a tighter limit still climbs.
                self._floor[route] = max(self._floor[route], server)
                # At least double, never below Discord's own ask or the learned floor.
                widened = max(self._delay[route] * GROWTH, MIN_STEP, self._floor[route])
                self._delay[route] = max(min(widened, MAX_DELAY), self._min)
                self._announce(route)
            self._next_ok[route] = now + max(server, self._delay[route])
            return

        if self._floor[route] and now - self._taught[route] >= FLOOR_TTL:
            # One retry-after is a sample, not a law: forget the route, floor and spacing both,
            # so a limit that is real teaches it afresh and a stray one stops costing.
            for learned in (self._delay, self._floor, self._streak, self._announced):
                learned.pop(route, None)

        # Any non-429 means the bucket let us in. Schedule the next request by the current
        # spacing, then let Discord's own counter push it out further if the bucket is spent.
        self._next_ok[route] = now + self._delay[route]
        refill = bucket_exhausted_for(headers)
        if refill is not None:
            self._next_ok[route] = max(self._next_ok[route], now + min(refill, MAX_DELAY))

        if self._delay[route] > self._min:
            self._streak[route] += 1
            if self._streak[route] >= RECOVERY:
                self._streak[route] = 0
                # Ease off, but never below the floor a 429 taught us - so a route Discord
                # gave a retry-after for settles there and stops probing back into 429s.
                eased = max(self._delay[route] * DECAY, self._floor[route])
                # With no floor (no retry-after ever seen), a spacing below half a step is
                # close enough to unthrottled; drop it to zero so the route stops paying.
                if not self._floor[route] and eased < MIN_STEP / 2:
                    eased = 0.0
                self._delay[route] = max(eased, self._min)

    def spacing(self, url):
        """The current steady-state spacing for `url`'s route, in seconds. For tests."""
        return self._delay[route_key(url)]

    def _announce(self, route):
        """Say, once per new high, that a route is being paced - so a slow run explains itself."""
        delay = self._delay[route]
        if delay > self._announced[route]:
            self._announced[route] = delay
            logger.info(f"Rate limited on {route}; pacing it at {delay:.1f}s between requests to stop drawing 429s")
