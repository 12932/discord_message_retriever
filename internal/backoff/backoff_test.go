package backoff

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAnUnknownChannelIsAlwaysDue(t *testing.T) {
	state := New(filepath.Join(t.TempDir(), "s.json"))
	assert.True(t, state.Due("100", Now()))
	_, skipped := state.WaitRemaining("100", Now())
	assert.False(t, skipped)
}

func TestTheScheduleWidensThenCaps(t *testing.T) {
	cases := []struct {
		refusals int
		wait     float64
	}{
		{1, 60 * 60},
		{2, 3 * 60 * 60},
		{3, 24 * 60 * 60},
		{4, 7 * 24 * 60 * 60},
		{5, 30 * 24 * 60 * 60},
		// The last entry is a cap, not a step: refusing forever must not overflow it.
		{6, 30 * 24 * 60 * 60},
		{50, 30 * 24 * 60 * 60},
	}
	for _, c := range cases {
		state := New(filepath.Join(t.TempDir(), "s.json"))
		var wait float64
		for range c.refusals {
			wait = state.RecordRefusal("100", 1000)
		}
		assert.Equal(t, c.wait, wait, "refusals=%d", c.refusals)
		assert.Equal(t, c.refusals, state.Failures("100"))
	}
}

func TestARefusedChannelIsSkippedUntilItsNextCheck(t *testing.T) {
	state := New(filepath.Join(t.TempDir(), "s.json"))
	state.RecordRefusal("100", 1000)
	assert.False(t, state.Due("100", 1000+60))
	assert.False(t, state.Due("100", 1000+3599))
	assert.True(t, state.Due("100", 1000+3600), "due exactly on the hour")
}

func TestSuccessForgetsTheChannelOutright(t *testing.T) {
	// Decrementing would make regaining access cost five slow runs instead of one.
	state := New(filepath.Join(t.TempDir(), "s.json"))
	for range 4 {
		state.RecordRefusal("100", 1000)
	}
	assert.Equal(t, 4, state.Failures("100"))

	state.RecordSuccess("100")

	assert.Equal(t, 0, state.Failures("100"))
	assert.True(t, state.Due("100", 1000))
	assert.NotContains(t, state.Tracked(), "100")
}

func TestSuccessOnAnUntrackedChannelIsHarmless(t *testing.T) {
	state := New(filepath.Join(t.TempDir(), "s.json"))
	state.RecordSuccess("999")
	assert.Empty(t, state.Tracked())
}

func TestStateRoundTripsThroughDisk(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	state := New(filepath.Join(dir, StateFilename))
	state.RecordRefusal("100", 1000)
	state.RecordRefusal("100", 1000)
	state.RecordRefusal("200", 1000)
	state.Save()

	reloaded := Load(dir)
	assert.Equal(t, 2, reloaded.Failures("100"))
	assert.Equal(t, 1, reloaded.Failures("200"))
	assert.False(t, reloaded.Due("100", 1000))
	assert.True(t, reloaded.Due("100", 1000+3*3600))
}

func TestSavingIsAtomicAndLeavesNoStagingFile(t *testing.T) {
	dir := t.TempDir()
	state := New(filepath.Join(dir, "s.json"))
	state.RecordRefusal("100", Now())
	state.Save()
	entries, _ := os.ReadDir(dir)
	names := []string{}
	for _, e := range entries {
		names = append(names, e.Name())
	}
	assert.Equal(t, []string{"s.json"}, names)
}

func TestACleanStateWritesNothing(t *testing.T) {
	// Nothing learned, nothing to persist - a read-only run leaves no file behind.
	path := filepath.Join(t.TempDir(), "s.json")
	New(path).Save()
	_, err := os.Stat(path)
	assert.True(t, os.IsNotExist(err))
}

func TestAnUnusableStateFileCostsASlowRunNotAFailedOne(t *testing.T) {
	for _, contents := range []string{
		"not json at all",
		`{"version": 999, "channels": {}}`,
		`["a list, not an object"]`,
		`{"version": 1, "channels": {"100": "not an entry"}}`,
		`{"version": 1, "channels": {"100": {"failures": "two"}}}`,
		`{"version": 1, "channels": {"100": {"failures": 1.5}}}`,
	} {
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, StateFilename), []byte(contents), 0o644))
		state := Load(dir)
		assert.Empty(t, state.Tracked(), contents)
		assert.True(t, state.Due("100", Now()), "every channel is re-checked when state is unusable")
	}
}

func TestMissingStateDirectoryIsNotAnError(t *testing.T) {
	state := Load(filepath.Join(t.TempDir(), "never-created"))
	assert.True(t, state.Due("100", Now()))
}

func TestAnEntryMissingNextDueDoesNotCrashReporting(t *testing.T) {
	// Load only vets `failures`, so a truncated entry can reach WaitRemaining without a
	// next_due - and reporting it must cost a slow run, not a crash at summary time.
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, StateFilename), []byte(`{"version": 1, "channels": {"100": {"failures": 1}}}`), 0o644))
	state := Load(dir)
	assert.True(t, state.Due("100", 1000), "no next_due reads as due")
	remaining, skipped := state.WaitRemaining("100", 1000)
	assert.True(t, skipped)
	assert.Equal(t, -1000.0, remaining)
}

func TestSavedStateIsReadableJSON(t *testing.T) {
	// Machine-local, but a human debugging a stuck channel should be able to read it.
	path := filepath.Join(t.TempDir(), "s.json")
	state := New(path)
	state.RecordRefusal("100", 1000)
	state.Save()

	var data struct {
		Version  int `json:"version"`
		Channels map[string]struct {
			Failures int     `json:"failures"`
			NextDue  float64 `json:"next_due"`
		} `json:"channels"`
	}
	raw, _ := os.ReadFile(path)
	require.NoError(t, json.Unmarshal(raw, &data))
	assert.Equal(t, StateVersion, data.Version)
	assert.Equal(t, 1, data.Channels["100"].Failures)
	assert.Equal(t, 1000.0+3600, data.Channels["100"].NextDue)
}

func TestReadsAPythonWrittenStateFile(t *testing.T) {
	state := Load(filepath.Join("..", "..", "testdata", "data"))
	assert.Equal(t, 2, state.Failures("100000000000000003"))
	assert.Equal(t, 1, state.Failures("100000000000000004"))
	assert.False(t, state.Due("100000000000000003", 1_700_014_399))
	assert.True(t, state.Due("100000000000000003", 1_700_014_400))
	remaining, skipped := state.WaitRemaining("100000000000000004", 1_700_000_000.5)
	assert.True(t, skipped)
	assert.Equal(t, 3600.0, remaining)
}

func TestFormatDelayIsReadable(t *testing.T) {
	cases := map[float64]string{0: "now", -5: "now", 30: "30s", 90: "1m", 3600: "1h", 86400: "1d", 700000: "8d"}
	for seconds, expected := range cases {
		assert.Equal(t, expected, FormatDelay(seconds), "%v", seconds)
	}
}
