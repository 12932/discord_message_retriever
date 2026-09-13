package dormancy

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/12932/discord_message_retriever/internal/backoff"
)

const DAY = 24 * 60 * 60

func TestAThreadTheScheduleHasNeverSeenIsDue(t *testing.T) {
	// Never checked is always worth one look, whatever its age suggests.
	state := New(filepath.Join(t.TempDir(), "s.json"))
	assert.True(t, state.Due("900", 400*DAY, backoff.Now()))
	_, deferred := state.WaitRemaining("900", 400*DAY, backoff.Now())
	assert.False(t, deferred)
}

func TestTheTierFollowsTheContentAge(t *testing.T) {
	cases := []struct{ age, expected float64 }{
		{0, 0},
		{13 * DAY, 0},
		{14 * DAY, 0}, // "over 14 days" is strict: exactly 14 is still every run
		{14*DAY + 1, 7 * DAY},
		{200 * DAY, 7 * DAY},
		{365 * DAY, 7 * DAY}, // likewise "over a year"
		{365*DAY + 1, 30 * DAY},
		{10 * 365 * DAY, 30 * DAY},
	}
	for _, c := range cases {
		assert.Equal(t, c.expected, RecheckInterval(c.age), "age=%v", c.age)
	}
}

func TestACheckedThreadIsNotDueUntilItsIntervalElapses(t *testing.T) {
	state := New(filepath.Join(t.TempDir(), "s.json"))
	state.RecordCheck("900", 1000)
	quietAMonth := 30.0 * DAY
	assert.False(t, state.Due("900", quietAMonth, 1000+7*DAY-1))
	assert.True(t, state.Due("900", quietAMonth, 1000+7*DAY), "due exactly on time")
}

func TestAgeingMigratesAThreadToASlowerTierWithoutACheck(t *testing.T) {
	// The reason last_checked is stored and next_due is not: a thread checked while just
	// under a year quiet must widen to the monthly tier as it crosses that line.
	state := New(filepath.Join(t.TempDir(), "s.json"))
	state.RecordCheck("900", 0)
	// Eight days later it would be due on the weekly tier it was checked under...
	assert.True(t, state.Due("900", 364*DAY, 8*DAY))
	// ...but by then it has been quiet over a year, so the monthly tier applies instead.
	assert.False(t, state.Due("900", 372*DAY, 8*DAY))
	assert.True(t, state.Due("900", 395*DAY, 30*DAY))
}

func TestChangingTheTiersTakesEffectWithoutAMigration(t *testing.T) {
	// Storing the input rather than the opinion means the file never needs a version bump.
	state := New(filepath.Join(t.TempDir(), "s.json"))
	state.RecordCheck("900", 1000)
	assert.False(t, state.Due("900", 30*DAY, 1000+2*DAY))

	old := Tiers
	Tiers = []Tier{{QuietFor: 14 * DAY, Interval: DAY}}
	t.Cleanup(func() { Tiers = old })
	assert.True(t, state.Due("900", 30*DAY, 1000+2*DAY))
}

func TestALastCheckedInTheFutureReadsAsDue(t *testing.T) {
	// A clock that moved backwards must not park a thread for a month.
	state := New(filepath.Join(t.TempDir(), "s.json"))
	state.RecordCheck("900", 10_000)
	assert.True(t, state.Due("900", 400*DAY, 5_000))
}

func TestAnActiveThreadIsDueOnEveryRun(t *testing.T) {
	state := New(filepath.Join(t.TempDir(), "s.json"))
	state.RecordCheck("900", 1000)
	assert.True(t, state.Due("900", DAY, 1000))
}

func TestWaitRemainingCountsDown(t *testing.T) {
	state := New(filepath.Join(t.TempDir(), "s.json"))
	state.RecordCheck("900", 1000)
	remaining, deferred := state.WaitRemaining("900", 30*DAY, 1000+DAY)
	assert.True(t, deferred)
	assert.InDelta(t, 6*DAY, remaining, 1e-6)
}

func TestStateRoundTripsThroughDisk(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	state := New(filepath.Join(dir, StateFilename))
	state.RecordCheck("900", 1000)
	state.RecordCheck("901", 1000)
	state.Save()

	reloaded := Load(dir)
	assert.Equal(t, map[string]bool{"900": true, "901": true}, reloaded.Tracked())
	assert.False(t, reloaded.Due("900", 30*DAY, 1000+DAY))
	assert.True(t, reloaded.Due("900", 30*DAY, 1000+8*DAY))
}

func TestSavingIsAtomicAndLeavesNoStagingFile(t *testing.T) {
	dir := t.TempDir()
	state := New(filepath.Join(dir, "s.json"))
	state.RecordCheck("900", backoff.Now())
	state.Save()
	entries, _ := os.ReadDir(dir)
	require.Len(t, entries, 1)
	assert.Equal(t, "s.json", entries[0].Name())
}

func TestACleanStateWritesNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.json")
	New(path).Save()
	_, err := os.Stat(path)
	assert.True(t, os.IsNotExist(err))
}

func TestAnUnusableStateFileCostsASlowRunNotAFailedOne(t *testing.T) {
	for _, contents := range []string{
		"not json at all",
		`{"version": 999, "threads": {}}`,
		`["a list, not an object"]`,
		`{"version": 1, "threads": {"900": "not an entry"}}`,
		`{"version": 1, "threads": {"900": {"last_checked": "soon"}}}`,
	} {
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, StateFilename), []byte(contents), 0o644))
		state := Load(dir)
		assert.Empty(t, state.Tracked(), contents)
		assert.True(t, state.Due("900", 400*DAY, backoff.Now()), "unusable state re-checks everything")
	}
}

func TestMissingStateDirectoryIsNotAnError(t *testing.T) {
	state := Load(filepath.Join(t.TempDir(), "never-created"))
	assert.True(t, state.Due("900", 400*DAY, backoff.Now()))
}

func TestSavedStateIsReadableJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.json")
	state := New(path)
	state.RecordCheck("900", 1000)
	state.Save()

	var data struct {
		Version int `json:"version"`
		Threads map[string]struct {
			LastChecked float64 `json:"last_checked"`
		} `json:"threads"`
	}
	raw, _ := os.ReadFile(path)
	require.NoError(t, json.Unmarshal(raw, &data))
	assert.Equal(t, StateVersion, data.Version)
	assert.Equal(t, 1000.0, data.Threads["900"].LastChecked)
}

func TestReadsAPythonWrittenStateFile(t *testing.T) {
	state := Load(filepath.Join("..", "..", "testdata", "data"))
	assert.Equal(t, map[string]bool{"400000000000000001": true, "400000000000000002": true}, state.Tracked())
	// Checked at 1_700_000_100.25; a month-quiet thread is weekly, so due a week later.
	assert.False(t, state.Due("400000000000000002", 30*DAY, 1_700_000_100.25+7*DAY-1))
	assert.True(t, state.Due("400000000000000002", 30*DAY, 1_700_000_100.25+7*DAY))
}
