// Package throttle paces requests per route so a rate-limited endpoint stops drawing 429s.
//
// The search endpoint (`/guilds/{id}/messages/search`, which sizes every channel's progress
// bar) is limited far more tightly than the rest of the API, and firing one search after
// another saturates its bucket: the run 429s on nearly every call, waits out the retry, and
// crawls. The per-request retry is reactive - it cleans up after a 429 that already
// happened - so on its own it never prevents the *next* one.
//
// This is the proactive half. It spaces requests per route and tunes that spacing by result:
//
//   - Multiplicative increase, at once. A 429 means slow down now, so the spacing at least
//     doubles, and never drops below the `retry-after` Discord just asked for. That second
//     rule is also what lets this follow Discord if they change the limits: the number comes
//     from them, not from a constant here.
//   - Gradual decrease, but not below what a 429 taught us. A run of clean responses eases
//     the spacing back down, so a route that was briefly hot does not stay throttled for the
//     rest of a multi-hour walk - yet never below the largest `retry-after` Discord has
//     handed back, since a spacing under that window will simply 429 again.
//
// That is AIMD, the shape TCP uses to find a link's capacity without being told it. Keyed by
// route - the URL with its snowflakes blanked - so the search endpoint paces itself without
// touching the message walk, which shares neither its bucket nor its spacing.
package throttle

import (
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// AIMD constants. Deliberately not flags: the whole point is that it tunes itself. A 429 at
// least doubles the spacing (Growth) and is floored at MinStep when no header steers it;
// Decay eases it back after Recovery clean responses; MaxDelay bounds a garbage retry-after
// from parking a route for minutes. Variables rather than constants so tests can shorten
// the recovery, as the Python suite did with monkeypatch.
var (
	Growth   = 2.0
	Decay    = 0.9
	Recovery = 12
	MinStep  = 0.5
	MaxDelay = 60.0
)

var snowflakeInPath = regexp.MustCompile(`/\d{5,}`)

// RouteKey is the pacing key for url: its path with query and snowflakes stripped.
//
// `/guilds/226.../messages/search?channel_id=947...` and every other channel's search
// collapse to one key, which is right - they share the one bucket - while the message
// walk's `/channels/{id}/messages` is a different key and paces independently.
func RouteKey(url string) string {
	path, _, _ := strings.Cut(url, "?")
	return snowflakeInPath.ReplaceAllString(path, "/{id}")
}

// Headers is the response-header lookup the throttle needs. Keys are matched
// case-insensitively by callers that build it from a real response; the fake in tests
// passes lower-case keys directly.
type Headers map[string]string

func (h Headers) float(name string) (float64, bool) {
	value, ok := h[name]
	if !ok {
		// Tolerate canonical casing from net/http-shaped callers.
		for k, v := range h {
			if strings.EqualFold(k, name) {
				value, ok = v, true
				break
			}
		}
	}
	if !ok {
		return 0, false
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
	if err != nil {
		return 0, false
	}
	return f, true
}

// RetryAfterSeconds is how long Discord asked us to wait, from its own headers, or 0.
func RetryAfterSeconds(h Headers) float64 {
	for _, name := range []string{"retry-after", "x-ratelimit-reset-after"} {
		if v, ok := h.float(name); ok {
			return v
		}
	}
	return 0
}

// BucketExhaustedFor is the seconds until the bucket refills when this response spent the
// last of it, and false otherwise.
//
// A successful response whose `x-ratelimit-remaining` is 0 is a free warning that the *next*
// request would 429; waiting `x-ratelimit-reset-after` first turns that into no 429 at all.
func BucketExhaustedFor(h Headers) (float64, bool) {
	remaining, ok := h.float("x-ratelimit-remaining")
	if !ok || remaining > 0 {
		return 0, false
	}
	return h.float("x-ratelimit-reset-after")
}

// Adaptive is per-route spacing that converges on the fastest rate a route will accept.
//
// The clock and sleep are injectable so the schedule can be driven by a fake clock in a
// test without wall-clock waits; production uses a monotonic clock, which cannot jump
// backwards the way wall-clock can.
type Adaptive struct {
	clock func() float64
	sleep func(seconds float64)

	mu        sync.Mutex
	delay     map[string]float64 // route -> steady-state seconds between requests
	nextOK    map[string]float64 // route -> clock() time the next request may go
	streak    map[string]int     // route -> consecutive clean responses
	floor     map[string]float64 // route -> largest retry-after seen; decay stops here
	announced map[string]float64 // route -> highest spacing already logged
}

// New returns a throttle driven by the real clock.
func New() *Adaptive {
	start := time.Now()
	return NewWithClock(
		func() float64 { return time.Since(start).Seconds() },
		func(seconds float64) { time.Sleep(time.Duration(seconds * float64(time.Second))) },
	)
}

// NewWithClock returns a throttle whose time is under the caller's control.
func NewWithClock(clock func() float64, sleep func(float64)) *Adaptive {
	return &Adaptive{
		clock:     clock,
		sleep:     sleep,
		delay:     map[string]float64{},
		nextOK:    map[string]float64{},
		streak:    map[string]int{},
		floor:     map[string]float64{},
		announced: map[string]float64{},
	}
}

// Wait sleeps until this route's next request is due. Call before every attempt.
func (a *Adaptive) Wait(url string) {
	route := RouteKey(url)
	a.mu.Lock()
	due := a.nextOK[route] - a.clock()
	a.mu.Unlock()
	if due > 0 {
		a.sleep(due)
	}
}

// Observe records the outcome and schedules when this route may next be hit.
func (a *Adaptive) Observe(url string, status int, headers Headers) {
	route := RouteKey(url)
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.clock()

	if status == 429 {
		a.streak[route] = 0
		server := RetryAfterSeconds(headers)
		// Discord's own retry-after is roughly the bucket's window, so a spacing below it
		// will 429 again. Remember the largest seen as a floor the recovery decay cannot
		// cross. It only ratchets up, so a tighter limit still climbs.
		a.floor[route] = min(max(a.floor[route], server), MaxDelay)
		// At least double, never below Discord's own ask or the learned floor.
		widened := max(a.delay[route]*Growth, MinStep, a.floor[route])
		a.delay[route] = min(widened, MaxDelay)
		// The retry itself waits at least what the server asked; spacing covers the rest.
		a.nextOK[route] = now + max(server, a.delay[route])
		a.announce(route)
		return
	}

	// Any non-429 means the bucket let us in. Schedule the next request by the current
	// spacing, then let Discord's own counter push it out further if the bucket is spent.
	a.nextOK[route] = now + a.delay[route]
	if refill, ok := BucketExhaustedFor(headers); ok {
		a.nextOK[route] = max(a.nextOK[route], now+refill)
	}

	if a.delay[route] > 0 {
		a.streak[route]++
		if a.streak[route] >= Recovery {
			a.streak[route] = 0
			// Ease off, but never below the floor a 429 taught us.
			eased := max(a.delay[route]*Decay, a.floor[route])
			// With no floor (no retry-after ever seen), a spacing below half a step is
			// close enough to unthrottled; drop it to zero so the route stops paying.
			if a.floor[route] == 0 && eased < MinStep/2 {
				eased = 0
			}
			a.delay[route] = eased
		}
	}
}

// Spacing is the current steady-state spacing for url's route, in seconds.
func (a *Adaptive) Spacing(url string) float64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.delay[RouteKey(url)]
}

// announce says, once per new high, that a route is being paced - so a slow run explains
// itself. Caller holds the lock.
func (a *Adaptive) announce(route string) {
	delay := a.delay[route]
	if delay > a.announced[route] {
		a.announced[route] = delay
		slog.Info(fmt.Sprintf("Rate limited on %s; pacing it at %.1fs between requests to stop drawing 429s", route, delay))
	}
}
