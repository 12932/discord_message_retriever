// Package dormancy checks threads that have gone quiet on a slower schedule.
//
// A large guild accumulates threads without limit - a forum post from two years ago is a
// thread, and once it is in the log it is in the top-up's target list forever. Each one
// costs two requests on every run. So a thread nobody has posted in for a year is checked
// monthly rather than every run, and one quiet for a fortnight is checked weekly. Only the
// cadence changes: a deferred thread's cursor is untouched, so the next check fetches
// everything since it. Deferral delays retrieval and cannot lose a message.
//
// Only one fact is stored, and it is the one the log cannot answer: when we last checked.
// How long a thread has been quiet needs no state - its cursor is a snowflake, and every
// Discord id carries its own creation time.
//
// `last_checked` is stored; the due time is computed. A thread that keeps ageing has to
// migrate from the weekly tier to the monthly one *without being checked first*, and a
// stored due time could only widen at the moment a check happens, which is precisely the
// moment this exists to avoid spending.
//
// A second file rather than a field on channel_access.json, because the semantics are
// opposite: an archived thread is not refusing us, and a successful read must *write* an
// entry here where it *deletes* one there.
package dormancy

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"path/filepath"

	"github.com/12932/discord_message_retriever/internal/fsutil"
)

// StateFilename is the dormancy file within the data dir.
const StateFilename = "thread_dormancy.json"

// StateVersion is bumped only for an incompatible shape.
const StateVersion = 1

// Tier pairs "quiet for longer than" with "check no more often than", in seconds.
type Tier struct {
	QuietFor float64
	Interval float64
}

const day = 24 * 60 * 60

// Tiers, slowest first: the first threshold a thread clears wins. Anything quieter than
// none of them falls through to zero, meaning "check on every run". A variable so tests can
// show that editing it takes effect with no migration.
var Tiers = []Tier{
	{QuietFor: 365 * day, Interval: 30 * day}, // over a year quiet -> monthly
	{QuietFor: 14 * day, Interval: 7 * day},   // over a fortnight  -> weekly
}

// RecheckInterval is the minimum seconds between checks for a thread quiet for contentAge
// seconds. Zero means every run, which is the answer for anything recently active.
func RecheckInterval(contentAge float64) float64 {
	for _, t := range Tiers {
		if contentAge > t.QuietFor {
			return t.Interval
		}
	}
	return 0
}

type entry struct {
	LastChecked float64 `json:"last_checked"`
}

type fileShape struct {
	Version int                        `json:"version"`
	Threads map[string]json.RawMessage `json:"threads"`
}

// ThreadSchedule records when each thread was last checked, so quiet ones can be checked
// less often. Keyed flat by thread id, like the access backoff and for the same reason.
type ThreadSchedule struct {
	path    string
	entries map[string]entry
	dirty   bool
}

// New returns an empty schedule that will save to path.
func New(path string) *ThreadSchedule {
	return &ThreadSchedule{path: path, entries: map[string]entry{}}
}

// Load reads the state from dataDir, treating anything unreadable as empty.
func Load(dataDir string) *ThreadSchedule {
	path := filepath.Join(dataDir, StateFilename)
	state := New(path)

	var raw fileShape
	found, err := fsutil.ReadJSON(path, &raw)
	if !found {
		return state
	}
	if err != nil {
		slog.Warn(fmt.Sprintf("Ignoring unreadable %s (%v); every thread will be re-checked", path, err))
		return state
	}
	if raw.Version != StateVersion {
		slog.Warn(fmt.Sprintf("Ignoring %s: not a version %d state file", path, StateVersion))
		return state
	}
	for id, blob := range raw.Threads {
		var probe struct {
			LastChecked *json.Number `json:"last_checked"`
		}
		if json.Unmarshal(blob, &probe) != nil || probe.LastChecked == nil {
			continue
		}
		last, err := probe.LastChecked.Float64()
		if err != nil {
			continue
		}
		state.entries[id] = entry{LastChecked: last}
	}
	return state
}

// Save writes the state back if anything changed. Failure to save is never fatal.
func (s *ThreadSchedule) Save() {
	if !s.dirty {
		return
	}
	payload := fileShape{Version: StateVersion, Threads: map[string]json.RawMessage{}}
	for id, e := range s.entries {
		blob, _ := json.Marshal(e)
		payload.Threads[id] = blob
	}
	if err := fsutil.WriteJSONAtomic(s.path, payload); err != nil {
		slog.Warn(fmt.Sprintf("Could not save %s: %v", s.path, err))
		return
	}
	s.dirty = false
}

// Due reports whether threadID, quiet for contentAge seconds, is worth checking now.
func (s *ThreadSchedule) Due(threadID string, contentAge, now float64) bool {
	e, ok := s.entries[threadID]
	if !ok {
		// Never checked. Always worth one look, whatever the thread's age suggests.
		return true
	}
	if e.LastChecked > now {
		// The clock moved backwards between runs. A check recorded in the future is not a
		// fact about the past, and trusting it would park the thread for a month.
		return true
	}
	return now-e.LastChecked >= RecheckInterval(contentAge)
}

// RecordCheck notes that threadID was checked and brought up to date.
//
// Only ever call this for a check that actually completed. Recording a truncated or refused
// one would defer the thread on the strength of a rate limit, which is how a delay turns
// into a loss.
func (s *ThreadSchedule) RecordCheck(threadID string, now float64) {
	s.entries[threadID] = entry{LastChecked: now}
	s.dirty = true
}

// WaitRemaining is the seconds until threadID is next due, and false if it is not being
// deferred at all.
func (s *ThreadSchedule) WaitRemaining(threadID string, contentAge, now float64) (float64, bool) {
	e, ok := s.entries[threadID]
	if !ok {
		return 0, false
	}
	return e.LastChecked + RecheckInterval(contentAge) - now, true
}

// Tracked is every thread id the schedule has a record for.
func (s *ThreadSchedule) Tracked() map[string]bool {
	out := make(map[string]bool, len(s.entries))
	for id := range s.entries {
		out[id] = true
	}
	return out
}

// Path is the file this state saves to.
func (s *ThreadSchedule) Path() string { return s.path }
