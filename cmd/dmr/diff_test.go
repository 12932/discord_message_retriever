package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/12932/discord_message_retriever/internal/testutil"
)

func TestDiffReportsDeletionsAndExitsOne(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "log.jsonl.zst")
	writeTestLog(t, log, liveMessages("100", 1000, 1020))
	live := append(liveMessages("100", 1000, 1005), liveMessages("100", 1007, 1020)...) // 1005, 1006 gone
	for _, m := range live {
		if m["id"] == "1010" {
			m["content"] = "edited"
		}
	}
	withFakeDiscord(t, testutil.NewPaging(live, testutil.Options{}))

	report := filepath.Join(dir, "missing-report.txt")
	var out, errOut bytes.Buffer
	code := run([]string{"diff", log, "--output", report}, &out, &errOut)
	assert.Equal(t, 1, code, "something is genuinely missing")
	assert.Contains(t, out.String(), "2 MISSING  ·  1 edited")
	assert.Contains(t, out.String(), "was: hello")
	data, err := os.ReadFile(report)
	require.NoError(t, err)
	assert.Contains(t, string(data), "Discord log diff")
	assert.Contains(t, errOut.String(), "Report written to")
}

func TestDiffExitsZeroWhenNothingIsMissing(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "log.jsonl")
	writeTestLog(t, log, liveMessages("100", 1000, 1020))
	withFakeDiscord(t, testutil.NewPaging(liveMessages("100", 1000, 1020), testutil.Options{}))
	var out bytes.Buffer
	assert.Equal(t, 0, run([]string{"diff", log}, &out, &bytes.Buffer{}))
	assert.Contains(t, out.String(), "no changes")
}

func TestDiffOnAMissingFile(t *testing.T) {
	var errOut bytes.Buffer
	assert.Equal(t, 1, run([]string{"diff", filepath.Join(t.TempDir(), "nope.jsonl")}, &bytes.Buffer{}, &errOut))
	assert.Contains(t, errOut.String(), "no such file")
}
