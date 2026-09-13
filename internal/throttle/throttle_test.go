package throttle

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// Real-length snowflakes, since RouteKey blanks 5+ digit runs and Discord ids are 17-19.
const (
	search   = "https://discord.com/api/v9/guilds/600000000000000007/messages/search?channel_id=600000000000000008&include_nsfw=true"
	messages = "https://discord.com/api/v9/channels/600000000000000008/messages?after=1&limit=100"
)

// fakeTime only moves when something sleeps, so schedules are exact.
type fakeTime struct {
	now   float64
	slept []float64
}

func (f *fakeTime) clock() float64 { return f.now }
func (f *fakeTime) sleep(seconds float64) {
	f.slept = append(f.slept, seconds)
	f.now += seconds
}

func make() (*Adaptive, *fakeTime) {
	ft := &fakeTime{now: 1000}
	return NewWithClock(ft.clock, ft.sleep), ft
}

// --- route keys -------------------------------------------------------------------------

func TestRouteKeyBlanksSnowflakesAndDropsTheQuery(t *testing.T) {
	assert.Equal(t, "https://discord.com/api/v9/guilds/{id}/messages/search", RouteKey(search))
}

func TestEveryChannelsSearchSharesOneRoute(t *testing.T) {
	a := RouteKey("https://discord.com/api/v9/guilds/1/messages/search?channel_id=2")
	b := RouteKey("https://discord.com/api/v9/guilds/1/messages/search?channel_id=3")
	assert.Equal(t, a, b, "they share the bucket, so they must share the pacing")
}

func TestSearchAndTheMessageWalkAreDifferentRoutes(t *testing.T) {
	assert.NotEqual(t, RouteKey(search), RouteKey(messages))
}

// --- header parsing ---------------------------------------------------------------------

func TestRetryAfterPrefersRetryAfterThenResetAfter(t *testing.T) {
	assert.Equal(t, 3.2, RetryAfterSeconds(Headers{"retry-after": "3.2"}))
	assert.Equal(t, 5.0, RetryAfterSeconds(Headers{"x-ratelimit-reset-after": "5"}))
	assert.Equal(t, 0.0, RetryAfterSeconds(Headers{}))
	assert.Equal(t, 0.0, RetryAfterSeconds(Headers{"retry-after": "garbage"}))
	assert.Equal(t, 3.0, RetryAfterSeconds(Headers{"Retry-After": "3"}), "canonical casing is tolerated")
}

func TestBucketExhaustedOnlyFiresWhenRemainingIsZero(t *testing.T) {
	v, ok := BucketExhaustedFor(Headers{"x-ratelimit-remaining": "0", "x-ratelimit-reset-after": "4"})
	assert.True(t, ok)
	assert.Equal(t, 4.0, v)
	_, ok = BucketExhaustedFor(Headers{"x-ratelimit-remaining": "5", "x-ratelimit-reset-after": "4"})
	assert.False(t, ok)
	_, ok = BucketExhaustedFor(Headers{})
	assert.False(t, ok)
}

// --- the schedule -----------------------------------------------------------------------

func TestAQuietRouteNeverWaits(t *testing.T) {
	th, ft := make()
	th.Wait(messages)
	th.Observe(messages, 200, Headers{})
	th.Wait(messages)
	assert.Empty(t, ft.slept, "a route that never 429s pays nothing")
	assert.Equal(t, 0.0, th.Spacing(messages))
}

func TestA429StartsPacingTheRouteAndHonoursRetryAfter(t *testing.T) {
	th, ft := make()
	th.Observe(search, 429, Headers{"retry-after": "3"})
	assert.Equal(t, 3.0, th.Spacing(search), "spacing seeds from Discord's own number")
	th.Wait(search)
	assert.Equal(t, []float64{3.0}, ft.slept, "the next request waits out the pacing")
}

func TestTheFloorAppliesWhenNoHeaderSteersIt(t *testing.T) {
	th, _ := make()
	th.Observe(search, 429, Headers{})
	assert.Equal(t, MinStep, th.Spacing(search))
}

func TestRepeated429sMultiplyTheSpacingUpToTheCap(t *testing.T) {
	th, _ := make()
	var seen []float64
	for range 10 {
		th.Observe(search, 429, Headers{})
		seen = append(seen, th.Spacing(search))
	}
	assert.Equal(t, MinStep, seen[0])
	assert.Equal(t, MinStep*Growth, seen[1])
	assert.Equal(t, MaxDelay, seen[len(seen)-1], "a route that keeps refusing is capped, not unbounded")
}

func TestACleanStreakEasesAHeaderlessSpacingBackDown(t *testing.T) {
	// With no retry-after to floor it, a route that has gone quiet speeds back up.
	th, _ := make()
	th.Observe(search, 429, Headers{}) // 0.5
	th.Observe(search, 429, Headers{}) // 1.0, floor still 0 (no header)
	assert.Equal(t, MinStep*Growth, th.Spacing(search))

	for range Recovery - 1 {
		th.Observe(search, 200, Headers{})
	}
	assert.Equal(t, 1.0, th.Spacing(search), "not yet - recovery is gradual, not on the first clean call")

	th.Observe(search, 200, Headers{})
	assert.InDelta(t, 1.0*Decay, th.Spacing(search), 1e-9)
}

func TestARetryAfterFloorStopsTheRecoveryFromProbingBackInto429s(t *testing.T) {
	// The search endpoint's win: one teaching 429 pins the pace, then a clean streak cannot
	// ease it below that window, so it never 429s again for probing.
	th, _ := make()
	th.Observe(search, 429, Headers{"retry-after": "4"})
	assert.Equal(t, 4.0, th.Spacing(search))

	for range Recovery * 3 {
		th.Observe(search, 200, Headers{})
	}
	assert.Equal(t, 4.0, th.Spacing(search), "decay must not cross the retry-after floor")
}

func TestTheFloorOnlyRatchetsUpAsDiscordTightens(t *testing.T) {
	th, _ := make()
	th.Observe(search, 429, Headers{"retry-after": "3"})
	th.Observe(search, 429, Headers{"retry-after": "6"}) // a tighter limit
	for range Recovery {
		th.Observe(search, 200, Headers{})
	}
	assert.Equal(t, 6.0, th.Spacing(search), "the floor holds at the larger window, never the smaller")
}

func TestRecoveryDropsASmallSpacingToZero(t *testing.T) {
	// Below half a step the route is effectively unthrottled, so it stops paying entirely.
	oldRecovery, oldDecay := Recovery, Decay
	Recovery, Decay = 1, 0.4
	t.Cleanup(func() { Recovery, Decay = oldRecovery, oldDecay })

	th, _ := make()
	th.Observe(search, 429, Headers{}) // spacing -> MinStep (0.5)
	th.Observe(search, 200, Headers{}) // 0.5 * 0.4 = 0.2, below MinStep/2 -> 0
	assert.Equal(t, 0.0, th.Spacing(search))
}

func TestOneRouteBeingThrottledDoesNotSlowAnother(t *testing.T) {
	th, ft := make()
	th.Observe(search, 429, Headers{"retry-after": "5"})
	th.Wait(messages) // the message walk shares nothing with search
	assert.Empty(t, ft.slept, "the message walk must not inherit the search endpoint's pacing")
	assert.Equal(t, 0.0, th.Spacing(messages))
}

func TestAnExhaustedBucketOnASuccessPreemptsTheNextRequest(t *testing.T) {
	// remaining==0 on a 200 says the next call would 429; wait the reset out instead.
	th, ft := make()
	th.Observe(messages, 200, Headers{"x-ratelimit-remaining": "0", "x-ratelimit-reset-after": "6"})
	th.Wait(messages)
	assert.Equal(t, []float64{6.0}, ft.slept)
}

func TestTheWaitAfterA429IsAtLeastWhatTheServerAsked(t *testing.T) {
	th, ft := make()
	// A large retry-after with no prior spacing: the wait is the server's number, not the floor.
	th.Observe(search, 429, Headers{"retry-after": "20"})
	th.Wait(search)
	assert.Equal(t, []float64{20.0}, ft.slept)
}

func TestRealClockConstructorWorks(t *testing.T) {
	th := New()
	th.Wait(messages) // nothing scheduled: returns at once
	th.Observe(messages, 200, nil)
	assert.Equal(t, 0.0, th.Spacing(messages))
}
