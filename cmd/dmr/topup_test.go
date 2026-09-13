package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/12932/discord_message_retriever/internal/logfile"
	"github.com/12932/discord_message_retriever/internal/testutil"
)

func writeTestLog(t *testing.T, path string, messages []map[string]any) {
	t.Helper()
	w := logfile.NewWriter(path)
	for _, m := range messages {
		raw, _ := json.Marshal(m)
		require.NoError(t, w.WriteLine(raw))
	}
	require.NoError(t, w.Close())
}

func TestTopupAppendsThenLeavesTheLogAlone(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "log.jsonl.zst")
	writeTestLog(t, log, liveMessages("100", 1000, 1050))
	withFakeDiscord(t, testutil.NewPaging(liveMessages("100", 1000, 1080), testutil.Options{}))
	withFakeCDN(t, nil)
	dataDir := filepath.Join(dir, ".data")

	var out, errOut bytes.Buffer
	code := run([]string{"topup", log, "--data-dir", dataDir}, &out, &errOut)
	require.Equal(t, 0, code, errOut.String())
	assert.Contains(t, out.String(), "30 new message(s) across 1 channel(s)")
	assert.Contains(t, errOut.String(), "Log written (")
	count, _, err := logfile.Scan(log)
	require.NoError(t, err)
	assert.Equal(t, 80, count)
	before, _ := os.ReadFile(log)

	// Second run: nothing new, byte-for-byte unchanged, exit 0.
	withFakeDiscord(t, testutil.NewPaging(liveMessages("100", 1000, 1080), testutil.Options{}))
	out.Reset()
	require.Equal(t, 0, run([]string{"topup", log, "--data-dir", dataDir}, &out, &errOut))
	after, _ := os.ReadFile(log)
	assert.Equal(t, sha256.Sum256(before), sha256.Sum256(after))
	assert.Contains(t, out.String(), "Nothing new; the log is unchanged")
}

func TestTopupExitsOneWhenAChannelIsTruncated(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "log.jsonl")
	writeTestLog(t, log, liveMessages("100", 1000, 1050))
	withFakeDiscord(t, testutil.NewPaging(liveMessages("100", 1000, 1400), testutil.Options{DieAfterPages: 1}))
	withFakeCDN(t, nil)
	var out, errOut bytes.Buffer
	assert.Equal(t, 1, run([]string{"topup", log, "--data-dir", filepath.Join(dir, ".data"), "--no-download-emotes"}, &out, &errOut))
	assert.Contains(t, errOut.String(), "some channels are incomplete")
	assert.Contains(t, out.String(), "INCOMPLETE")
}

func TestTopupRejectsAnUnusableLog(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "junk.jsonl")
	require.NoError(t, os.WriteFile(log, []byte("junk\n"), 0o644))
	withFakeDiscord(t, testutil.NewPaging(nil, testutil.Options{}))
	var errOut bytes.Buffer
	assert.Equal(t, 1, run([]string{"topup", log, "--data-dir", filepath.Join(dir, ".data")}, &bytes.Buffer{}, &errOut))
	assert.Contains(t, errOut.String(), "no usable messages")
}
