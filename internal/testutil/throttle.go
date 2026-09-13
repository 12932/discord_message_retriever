package testutil

import (
	"time"

	"github.com/12932/discord_message_retriever/internal/throttle"
)

// NoSleepThrottle still learns from 429s so the request path is exercised, but never waits
// out real spacing.
func NoSleepThrottle() *throttle.Adaptive {
	start := time.Now()
	return throttle.NewWithClock(
		func() float64 { return time.Since(start).Seconds() },
		func(float64) {},
	)
}
