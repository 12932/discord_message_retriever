package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/12932/discord_message_retriever/internal/discord"
	"github.com/12932/discord_message_retriever/internal/testutil"
)

// withFakeDiscord points the retrieve command at a fake for the duration of the test.
func withFakeDiscord(t *testing.T, server *testutil.Paging) *discord.Fake {
	t.Helper()
	client, fake := server.NewClient()
	old := connectFunc
	connectFunc = func(string) (*discord.Client, error) { return client, nil }
	t.Cleanup(func() { connectFunc = old })
	return fake
}

func liveMessages(channel string, from, to int64) []map[string]any {
	var out []map[string]any
	for i := from; i < to; i++ {
		out = append(out, testutil.Message(i, channel, "hello", "alice"))
	}
	return out
}

func TestANonNumericIDIsRejectedBeforeAnyRequest(t *testing.T) {
	// A typo'd id fails with one clear line, before a client is ever built.
	old := connectFunc
	connectFunc = func(string) (*discord.Client, error) {
		t.Fatal("the guard must fire before the client is built")
		return nil, nil
	}
	t.Cleanup(func() { connectFunc = old })
	for _, bad := range []string{"not-an-id", "12ab34", "1234 5678", ""} {
		var out, errOut bytes.Buffer
		code := run([]string{"retrieve", bad, "channel"}, &out, &errOut)
		assert.Equal(t, 1, code, bad)
		assert.Contains(t, errOut.String(), "not a valid Discord id")
	}
	var errOut bytes.Buffer
	assert.Equal(t, 1, run([]string{"retrieve", "123", "server"}, &bytes.Buffer{}, &errOut))
	assert.Contains(t, errOut.String(), "invalid id type")
}

func TestAnIDWithSurroundingWhitespaceIsAccepted(t *testing.T) {
	// Copy-paste picks up stray spaces; stripping them beats rejecting a real id.
	withFakeDiscord(t, testutil.NewPaging(liveMessages("10", 1000, 1003), testutil.Options{}))
	dir := t.TempDir()
	var errOut bytes.Buffer
	code := run([]string{"retrieve", "  600000000000000005 ", "guild", "--output-dir", dir}, &bytes.Buffer{}, &errOut)
	assert.Equal(t, 0, code, errOut.String())
	assert.Contains(t, errOut.String(), "Log written (")
}

func TestRetrieveThenExportText(t *testing.T) {
	// The demo: a compressed log from the fake, rendered as text.
	withFakeDiscord(t, testutil.NewPaging(liveMessages("10", 1000, 1003), testutil.Options{}))
	dir := t.TempDir()
	var errOut bytes.Buffer
	require.Equal(t, 0, run([]string{"retrieve", "10", "channel", "--output-dir", dir}, &bytes.Buffer{}, &errOut), errOut.String())
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.True(t, strings.HasSuffix(entries[0].Name(), ".jsonl.zst"), "compressed by default")

	var out bytes.Buffer
	require.Equal(t, 0, run([]string{"export", "text", filepath.Join(dir, entries[0].Name())}, &out, &bytes.Buffer{}))
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	assert.Len(t, lines, 3)
	assert.Contains(t, lines[0], "#10 <999> alice#0: hello")
}

func TestNoCompressWritesPlainJSONL(t *testing.T) {
	withFakeDiscord(t, testutil.NewPaging(liveMessages("10", 1000, 1003), testutil.Options{}))
	dir := t.TempDir()
	require.Equal(t, 0, run([]string{"retrieve", "10", "channel", "--output-dir", dir, "--no-compress"}, &bytes.Buffer{}, &bytes.Buffer{}))
	entries, _ := os.ReadDir(dir)
	require.Len(t, entries, 1)
	assert.True(t, strings.HasSuffix(entries[0].Name(), ".jsonl"))
	assert.False(t, strings.HasSuffix(entries[0].Name(), ".zst"))
}

func TestAFailedListingExitsOneWithoutOutput(t *testing.T) {
	fake := discord.NewFake(func(discord.Request) (discord.Response, error) { return discord.Status(500), nil })
	client := testutil.InstantClient(fake)
	old := connectFunc
	connectFunc = func(string) (*discord.Client, error) { return client, nil }
	t.Cleanup(func() { connectFunc = old })
	dir := t.TempDir()
	var errOut bytes.Buffer
	assert.Equal(t, 1, run([]string{"retrieve", "1", "guild", "--output-dir", dir}, &bytes.Buffer{}, &errOut))
	assert.Contains(t, errOut.String(), "could not list channels")
	entries, _ := os.ReadDir(dir)
	assert.Empty(t, entries)
}

func TestAnIncompleteRunExitsOneButStillReportsTheLog(t *testing.T) {
	withFakeDiscord(t, testutil.NewPaging(liveMessages("100", 1000, 1250), testutil.Options{DieAfterPages: 2}))
	dir := t.TempDir()
	var errOut bytes.Buffer
	assert.Equal(t, 1, run([]string{"retrieve", "100", "channel", "--output-dir", dir}, &bytes.Buffer{}, &errOut))
	assert.Contains(t, errOut.String(), "Log written (", "the report is printed even when the run exits non-zero")
	assert.Contains(t, errOut.String(), "INCOMPLETE")
}

func TestAFailedThreadListingExitsOne(t *testing.T) {
	withFakeDiscord(t, testutil.NewPaging(liveMessages("10", 1000, 1003), testutil.Options{
		Override: map[string]discord.Handler{"/threads/": func(discord.Request) (discord.Response, error) { return discord.Status(500), nil }},
	}))
	var errOut bytes.Buffer
	assert.Equal(t, 1, run([]string{"retrieve", "1", "guild", "--output-dir", t.TempDir()}, &bytes.Buffer{}, &errOut))
	assert.Contains(t, errOut.String(), "thread listing(s) failed")
}

func TestABadAfterValueIsRejected(t *testing.T) {
	withFakeDiscord(t, testutil.NewPaging(nil, testutil.Options{}))
	var errOut bytes.Buffer
	assert.Equal(t, 1, run([]string{"retrieve", "10", "channel", "--after", "whenever"}, &bytes.Buffer{}, &errOut))
	assert.Contains(t, errOut.String(), "2 months ago")
}

func TestMissingTokenIsAClearError(t *testing.T) {
	t.Setenv("DISCORD_TOKEN", "")
	var errOut bytes.Buffer
	assert.Equal(t, 1, run([]string{"retrieve", "10", "channel", "--output-dir", t.TempDir()}, &bytes.Buffer{}, &errOut))
	assert.Contains(t, errOut.String(), "DISCORD_TOKEN")
}
