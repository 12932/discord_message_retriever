"""Adaptive throttle: converge on a rate that avoids 429s, without being told the limit.

Driven by a fake clock so the AIMD schedule can be asserted exactly, with no real waiting.
"""

import pytest

from discord_message_retriever import throttle

# Real-length snowflakes, since route_key blanks 5+ digit runs and Discord ids are 17-19.
SEARCH = "https://discord.com/api/v9/guilds/600000000000000007/messages/search?channel_id=600000000000000008&include_nsfw=true"
MESSAGES = "https://discord.com/api/v9/channels/600000000000000008/messages?after=1&limit=100"


class FakeTime:
    """A clock that only moves when something sleeps, so schedules are exact."""

    def __init__(self):
        self.now = 1000.0
        self.slept = []

    def clock(self):
        return self.now

    def sleep(self, seconds):
        self.slept.append(seconds)
        self.now += seconds


def make(ft=None):
    ft = ft or FakeTime()
    return throttle.AdaptiveThrottle(clock=ft.clock, sleep=ft.sleep), ft


# --- route keys -----------------------------------------------------------------------


def test_route_key_blanks_snowflakes_and_drops_the_query():
    assert throttle.route_key(SEARCH) == "https://discord.com/api/v9/guilds/{id}/messages/search"


def test_every_channels_search_shares_one_route():
    a = throttle.route_key("https://discord.com/api/v9/guilds/1/messages/search?channel_id=2")
    b = throttle.route_key("https://discord.com/api/v9/guilds/1/messages/search?channel_id=3")
    assert a == b, "they share the bucket, so they must share the pacing"


def test_search_and_the_message_walk_are_different_routes():
    assert throttle.route_key(SEARCH) != throttle.route_key(MESSAGES)


# --- header parsing -------------------------------------------------------------------


def test_retry_after_prefers_retry_after_then_reset_after():
    assert throttle.retry_after_seconds({"retry-after": "3.2"}) == 3.2
    assert throttle.retry_after_seconds({"x-ratelimit-reset-after": "5"}) == 5.0
    assert throttle.retry_after_seconds({}) == 0.0
    assert throttle.retry_after_seconds({"retry-after": "garbage"}) == 0.0


@pytest.mark.parametrize("value", ["-1", "nan", "-inf"])
def test_a_wait_that_is_not_a_duration_is_ignored(value):
    """time.sleep raises on a negative or NaN, so these must never reach it."""
    assert throttle.retry_after_seconds({"retry-after": value}) == 0.0
    assert throttle.bucket_exhausted_for({"x-ratelimit-remaining": "0", "x-ratelimit-reset-after": value}) is None


def test_bucket_exhausted_only_fires_when_remaining_is_zero():
    assert throttle.bucket_exhausted_for({"x-ratelimit-remaining": "0", "x-ratelimit-reset-after": "4"}) == 4.0
    assert throttle.bucket_exhausted_for({"x-ratelimit-remaining": "5", "x-ratelimit-reset-after": "4"}) is None
    assert throttle.bucket_exhausted_for({}) is None


# --- the schedule ---------------------------------------------------------------------


def test_a_quiet_route_never_waits():
    t, ft = make()
    t.wait(MESSAGES)
    t.observe(MESSAGES, 200, {})
    t.wait(MESSAGES)
    assert ft.slept == [], "a route that never 429s pays nothing"
    assert t.spacing(MESSAGES) == 0.0


def test_a_429_starts_pacing_the_route_and_honours_retry_after():
    t, ft = make()
    t.observe(SEARCH, 429, {"retry-after": "3"})
    assert t.spacing(SEARCH) == 3.0, "spacing seeds from Discord's own number"
    t.wait(SEARCH)
    assert ft.slept == [3.0], "the next request waits out the pacing"


def test_the_floor_applies_when_no_header_steers_it():
    t, _ = make()
    t.observe(SEARCH, 429, {})
    assert t.spacing(SEARCH) == throttle.MIN_STEP


def test_repeated_429s_multiply_the_spacing_up_to_the_cap():
    t, _ = make()
    seen = []
    for _ in range(10):
        t.observe(SEARCH, 429, {})
        seen.append(t.spacing(SEARCH))
    assert seen[0] == throttle.MIN_STEP
    assert seen[1] == throttle.MIN_STEP * throttle.GROWTH
    assert seen[-1] == throttle.MAX_DELAY, "a route that keeps refusing is capped, not unbounded"


def test_a_clean_streak_eases_a_headerless_spacing_back_down():
    """With no retry-after to floor it, a route that has gone quiet speeds back up."""
    t, _ = make()
    t.observe(SEARCH, 429, {})  # 0.5
    t.observe(SEARCH, 429, {})  # 1.0, floor still 0 (no header)
    assert t.spacing(SEARCH) == throttle.MIN_STEP * throttle.GROWTH

    for _ in range(throttle.RECOVERY - 1):
        t.observe(SEARCH, 200, {})
    assert t.spacing(SEARCH) == 1.0, "not yet - recovery is gradual, not on the first clean call"

    t.observe(SEARCH, 200, {})
    assert t.spacing(SEARCH) == pytest.approx(1.0 * throttle.DECAY)


def test_a_retry_after_floor_stops_the_recovery_from_probing_back_into_429s():
    """The search endpoint's win: one teaching 429 pins the pace, then a clean streak
    cannot ease it below that window, so it never 429s again for probing."""
    t, _ = make()
    t.observe(SEARCH, 429, {"retry-after": "4"})
    assert t.spacing(SEARCH) == 4.0

    for _ in range(throttle.RECOVERY * 3):
        t.observe(SEARCH, 200, {})
    assert t.spacing(SEARCH) == 4.0, "decay must not cross the retry-after floor"


def test_the_floor_only_ratchets_up_as_discord_tightens():
    t, _ = make()
    t.observe(SEARCH, 429, {"retry-after": "3"})
    t.observe(SEARCH, 429, {"retry-after": "6"})  # a tighter limit
    for _ in range(throttle.RECOVERY):
        t.observe(SEARCH, 200, {})
    assert t.spacing(SEARCH) == 6.0, "the floor holds at the larger window, never the smaller"


def test_recovery_drops_a_small_spacing_to_zero(monkeypatch):
    """Below half a step the route is effectively unthrottled, so it stops paying entirely."""
    monkeypatch.setattr(throttle, "RECOVERY", 1)
    monkeypatch.setattr(throttle, "DECAY", 0.4)
    t, _ = make()
    t.observe(SEARCH, 429, {})  # spacing -> MIN_STEP (0.5)
    t.observe(SEARCH, 200, {})  # 0.5 * 0.4 = 0.2, below MIN_STEP/2 -> 0
    assert t.spacing(SEARCH) == 0.0


def test_one_route_being_throttled_does_not_slow_another():
    t, ft = make()
    t.observe(SEARCH, 429, {"retry-after": "5"})
    t.wait(MESSAGES)  # the message walk shares nothing with search
    assert ft.slept == [], "the message walk must not inherit the search endpoint's pacing"
    assert t.spacing(MESSAGES) == 0.0


def test_an_exhausted_bucket_on_a_success_preempts_the_next_request():
    """remaining==0 on a 200 says the next call would 429; wait the reset out instead."""
    t, ft = make()
    t.observe(MESSAGES, 200, {"x-ratelimit-remaining": "0", "x-ratelimit-reset-after": "6"})
    t.wait(MESSAGES)
    assert ft.slept == [6.0]


def test_the_wait_after_a_429_is_at_least_what_the_server_asked():
    t, ft = make()
    # A large retry-after with no prior spacing: the wait is the server's number, not the floor.
    t.observe(SEARCH, 429, {"retry-after": "20"})
    t.wait(SEARCH)
    assert ft.slept == [20.0]


@pytest.mark.parametrize(
    ("status", "headers"),
    [
        (429, {"retry-after": "86400"}),
        (429, {"retry-after": "inf"}),
        (200, {"x-ratelimit-remaining": "0", "x-ratelimit-reset-after": "86400"}),
    ],
)
def test_a_huge_server_wait_cannot_park_the_route(status, headers):
    """A day-long retry-after or reset-after used to be slept in full by the next wait."""
    t, ft = make()
    t.observe(SEARCH, status, headers)
    t.wait(SEARCH)
    assert ft.slept == [throttle.MAX_DELAY]


# --- what a 429 is allowed to teach ---------------------------------------------------


@pytest.mark.parametrize(
    "not_ours",
    [{"x-ratelimit-global": "true"}, {"x-ratelimit-scope": "global"}, {"x-ratelimit-scope": "shared"}],
)
def test_a_global_or_shared_429_is_waited_out_once_and_teaches_nothing(not_ours):
    """It is not this route's bucket, so it must not slow every later page of the walk."""
    t, ft = make()
    t.observe(MESSAGES, 429, {"retry-after": "45", **not_ours})
    t.wait(MESSAGES)
    assert ft.slept == [45.0], "the limit itself is still honoured"

    t.observe(MESSAGES, 200, {})
    t.wait(MESSAGES)
    assert ft.slept == [45.0], "and then the route is back to paying nothing"
    assert t.spacing(MESSAGES) == 0.0


def test_a_global_429_does_not_move_a_floor_the_route_already_learned():
    t, _ = make()
    t.observe(SEARCH, 429, {"retry-after": "3", "x-ratelimit-scope": "user"})
    t.observe(SEARCH, 429, {"retry-after": "30", "x-ratelimit-scope": "global"})
    for _ in range(throttle.RECOVERY):
        t.observe(SEARCH, 200, {})
    assert t.spacing(SEARCH) == 3.0


def test_a_floor_expires_once_the_route_has_run_clean_for_long_enough():
    """One stray retry-after used to pin the route for the rest of the run."""
    t, ft = make()
    t.observe(SEARCH, 429, {"retry-after": "4"})

    ft.now += throttle.FLOOR_TTL - 1
    t.observe(SEARCH, 200, {})
    assert t.spacing(SEARCH) == 4.0, "not yet: until then it holds, which is what keeps search clear"

    ft.now += 1
    t.observe(SEARCH, 200, {})
    t.wait(SEARCH)
    assert t.spacing(SEARCH) == 0.0
    assert ft.slept == []

    t.observe(SEARCH, 429, {"retry-after": "4"})
    assert t.spacing(SEARCH) == 4.0, "a limit that is real simply teaches it again"


def test_a_minimum_spacing_holds_from_the_first_request_with_nothing_observed():
    """The deleter's floor: paced from the send, so a request that got no response counts."""
    ft = FakeTime()
    t = throttle.AdaptiveThrottle(clock=ft.clock, sleep=ft.sleep, min_delay=2.5)
    t.wait(MESSAGES)
    t.wait(MESSAGES)
    assert ft.slept == [2.5]
    assert t.spacing(MESSAGES) == 2.5


def test_a_fresh_429_restarts_the_expiry():
    t, ft = make()
    t.observe(SEARCH, 429, {"retry-after": "4"})
    ft.now += throttle.FLOOR_TTL - 1
    t.observe(SEARCH, 429, {"retry-after": "4"})
    ft.now += throttle.FLOOR_TTL - 1
    t.observe(SEARCH, 200, {})
    assert t.spacing(SEARCH) >= 4.0
