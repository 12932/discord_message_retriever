// Package backoff remembers which channels refuse us, so a top-up stops asking about them.
//
// A guild that hides or archives a batch of channels makes every subsequent top-up slow.
// Those channels stay in the log forever, so they stay in the target list forever, and
// every run pays for them again - two requests each in the planning probe, one of them
// against the heavily rate-limited search endpoint. The 403s themselves are cheap; the
// damage is that the extra volume pushes the whole run into 429 territory.
//
// So we write down what we learn. A channel that refuses us is not asked again until its
// next check falls due, on a schedule that widens the longer it keeps refusing: an hour,
// then three, then a day, then a week, then a month.
//
// Two rules keep this from becoming a data-loss bug wearing a performance fix's clothing:
//
//   - Only outright refusals count. A 429 is Discord rate-limiting us, not evidence that
//     access is gone. The caller must pass only refusals, never rate limits or transport
//     errors.
//   - Success clears the entry outright rather than decrementing it, so regaining access
//     costs one slow run rather than five.
//
// The file is an optimisation, never a source of truth: every read path treats corruption
// and absence as "start fresh".
package backoff

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"path/filepath"
	"time"

	"github.com/12932/discord_message_retriever/internal/fsutil"
)

// DefaultDataDir is where machine-local state lives, beside logs/, relative so it follows
// wherever the tool is run from.
const DefaultDataDir = ".data"

// StateFilename is the access backoff file within the data dir.
const StateFilename = "channel_access.json"

// StateVersion is bumped only for an incompatible shape; older files are ignored.
const StateVersion = 1

// Schedule is how long to wait after the Nth consecutive refusal, in seconds. The last
// entry is the cap: a channel that has been gone for a month is almost certainly gone for
// good, but "almost" is why the schedule tops out at a month rather than at never.
var Schedule = []float64{
	60 * 60,           // 1 hour
	3 * 60 * 60,       // 3 hours
	24 * 60 * 60,      // 1 day
	7 * 24 * 60 * 60,  // 1 week
	30 * 24 * 60 * 60, // 1 month
}

// Now is the current time as Unix seconds, the unit every state file stores.
func Now() float64 { return float64(time.Now().UnixNano()) / 1e9 }

// FormatDelay renders a rough human interval: "3h", "2d", "now". Precision would be noise.
func FormatDelay(seconds float64) string {
	s := int64(seconds)
	switch {
	case s <= 0:
		return "now"
	case s < 60:
		return fmt.Sprintf("%ds", s)
	case s < 60*60:
		return fmt.Sprintf("%dm", s/60)
	case s < 24*60*60:
		return fmt.Sprintf("%dh", s/3600)
	default:
		return fmt.Sprintf("%dd", s/86400)
	}
}

// entry is one channel's record. The on-disk shape is the Python tool's.
type entry struct {
	Failures  int     `json:"failures"`
	LastTried float64 `json:"last_tried"`
	NextDue   float64 `json:"next_due"`
}

type fileShape struct {
	Version  int                        `json:"version"`
	Channels map[string]json.RawMessage `json:"channels"`
}

// AccessBackoff is the per-channel record of consecutive refusals and when each is next
// worth trying. Keyed flat by channel id: snowflakes are globally unique, so there is
// nothing to namespace by and one file serves every guild and every log.
type AccessBackoff struct {
	path    string
	entries map[string]entry
	dirty   bool
}

// New returns an empty backoff that will save to path.
func New(path string) *AccessBackoff {
	return &AccessBackoff{path: path, entries: map[string]entry{}}
}

// Load reads the state from dataDir, treating anything unreadable as empty. A corrupt or
// missing file must cost a slow run rather than a failed one.
func Load(dataDir string) *AccessBackoff {
	path := filepath.Join(dataDir, StateFilename)
	state := New(path)

	var raw fileShape
	found, err := fsutil.ReadJSON(path, &raw)
	if !found {
		return state
	}
	if err != nil {
		slog.Warn(fmt.Sprintf("Ignoring unreadable %s (%v); every channel will be re-checked", path, err))
		return state
	}
	if raw.Version != StateVersion {
		slog.Warn(fmt.Sprintf("Ignoring %s: not a version %d state file", path, StateVersion))
		return state
	}
	for id, blob := range raw.Channels {
		// Only `failures` is vetted, as an integer. A truncated or hand-edited entry can
		// therefore lack next_due; every reader below tolerates that.
		var probe struct {
			Failures *json.Number `json:"failures"`
		}
		if json.Unmarshal(blob, &probe) != nil || probe.Failures == nil {
			continue
		}
		failures, err := probe.Failures.Int64()
		if err != nil {
			continue
		}
		var e entry
		_ = json.Unmarshal(blob, &e)
		e.Failures = int(failures)
		state.entries[id] = e
	}
	return state
}

// Save writes the state back if anything changed. Failure to save is never fatal.
func (b *AccessBackoff) Save() {
	if !b.dirty {
		return
	}
	payload := fileShape{Version: StateVersion, Channels: map[string]json.RawMessage{}}
	for id, e := range b.entries {
		blob, _ := json.Marshal(e)
		payload.Channels[id] = blob
	}
	if err := fsutil.WriteJSONAtomic(b.path, payload); err != nil {
		slog.Warn(fmt.Sprintf("Could not save %s: %v", b.path, err))
		return
	}
	b.dirty = false
}

// Due reports whether channelID is worth asking about on this run.
func (b *AccessBackoff) Due(channelID string, now float64) bool {
	e, ok := b.entries[channelID]
	if !ok {
		return true
	}
	return now >= e.NextDue
}

// RecordRefusal notes that Discord refused us this channel and widens its next check,
// returning the wait in seconds.
//
// Only ever call this for an outright refusal - a 403 or 404. Passing a rate limit or a
// transport error here is the one way this feature can lose data.
func (b *AccessBackoff) RecordRefusal(channelID string, now float64) float64 {
	failures := b.entries[channelID].Failures + 1
	wait := Schedule[min(failures, len(Schedule))-1]
	b.entries[channelID] = entry{Failures: failures, LastTried: now, NextDue: now + wait}
	b.dirty = true
	return wait
}

// RecordSuccess forgets a channel that answered. Regaining access costs one slow run.
func (b *AccessBackoff) RecordSuccess(channelID string) {
	if _, ok := b.entries[channelID]; ok {
		delete(b.entries, channelID)
		b.dirty = true
	}
}

// WaitRemaining is the seconds until channelID is next due, and false if it is not being
// skipped at all.
func (b *AccessBackoff) WaitRemaining(channelID string, now float64) (float64, bool) {
	e, ok := b.entries[channelID]
	if !ok {
		return 0, false
	}
	return e.NextDue - now, true
}

// Failures is how many consecutive refusals channelID has recorded.
func (b *AccessBackoff) Failures(channelID string) int { return b.entries[channelID].Failures }

// Tracked is every channel id currently under backoff.
func (b *AccessBackoff) Tracked() map[string]bool {
	out := make(map[string]bool, len(b.entries))
	for id := range b.entries {
		out[id] = true
	}
	return out
}

// Path is the file this state saves to.
func (b *AccessBackoff) Path() string { return b.path }
