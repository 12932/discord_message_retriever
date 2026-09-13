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

func authoredBy(id int64, author string) map[string]any {
	m := testutil.Message(id, "100", "hello", "u"+author)
	m["author"] = map[string]any{"id": author, "username": "u" + author}
	return m
}

func deleteFake(t *testing.T, handler discord.Handler) *discord.Fake {
	t.Helper()
	fake := discord.NewFake(handler)
	client := testutil.InstantClient(fake)
	old := connectFunc
	connectFunc = func(string) (*discord.Client, error) { return client, nil }
	t.Cleanup(func() { connectFunc = old })
	return fake
}

func TestDeletePreviewsByDefaultAndTouchesNothing(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "log.jsonl")
	writeTestLog(t, log, []map[string]any{authoredBy(1000, "111"), authoredBy(1001, "222"), authoredBy(1002, "111")})
	fake := deleteFake(t, func(discord.Request) (discord.Response, error) { return discord.Status(204), nil })
	var out bytes.Buffer
	require.Equal(t, 0, run([]string{"delete", log, "111", "--manifest", filepath.Join(dir, "m.jsonl")}, &out, &bytes.Buffer{}))
	assert.Contains(t, out.String(), "DELETION PREVIEW")
	assert.Contains(t, out.String(), "2 message(s) would be deleted")
	assert.Empty(t, fake.Requests(), "nothing is deleted without --confirm")
}

func TestDeleteConfirmedThenResumedWithoutRecontactingDiscord(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "log.jsonl")
	writeTestLog(t, log, []map[string]any{authoredBy(1000, "111"), authoredBy(1001, "222"), authoredBy(1002, "111")})
	fake := deleteFake(t, func(discord.Request) (discord.Response, error) { return discord.Status(204), nil })
	manifest := filepath.Join(dir, "m.jsonl")
	args := []string{"delete", log, "111", "--confirm", "--delay", "0", "--manifest", manifest}

	var out, errOut bytes.Buffer
	require.Equal(t, 0, run(args, &out, &errOut), errOut.String())
	assert.Len(t, fake.Requests(), 2)
	assert.Contains(t, out.String(), "DELETION SUMMARY")
	data, _ := os.ReadFile(manifest)
	assert.Len(t, strings.Split(strings.TrimSpace(string(data)), "\n"), 2)

	// A completed wipe costs no further requests.
	require.Equal(t, 0, run(args, &bytes.Buffer{}, &errOut))
	assert.Len(t, fake.Requests(), 2)
	assert.Contains(t, errOut.String(), "Nothing left to delete")

	// --restart re-checks everything; Discord says they are already gone, which is fine.
	fake.Handler = func(discord.Request) (discord.Response, error) { return discord.Status(404), nil }
	require.Equal(t, 0, run(append(args, "--restart"), &out, &errOut))
	assert.Len(t, fake.Requests(), 4)
}

func TestDeleteExitsOneOnFailureOrMissingPermission(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "log.jsonl")
	writeTestLog(t, log, []map[string]any{authoredBy(1000, "111"), authoredBy(1002, "111")})
	deleteFake(t, func(req discord.Request) (discord.Response, error) {
		if strings.HasSuffix(req.URL, "/1000") {
			return discord.Status(403), nil
		}
		return discord.Status(204), nil
	})
	var errOut bytes.Buffer
	assert.Equal(t, 1, run([]string{"delete", log, "111", "--confirm", "--delay", "0", "--manifest", filepath.Join(dir, "m.jsonl")}, &bytes.Buffer{}, &errOut))
	assert.Contains(t, errOut.String(), "lack of permission")
}

func TestDeleteAbortsOnARejectedToken(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "log.jsonl")
	writeTestLog(t, log, []map[string]any{authoredBy(1000, "111"), authoredBy(1002, "111")})
	fake := deleteFake(t, func(discord.Request) (discord.Response, error) { return discord.Status(401), nil })
	var errOut bytes.Buffer
	assert.Equal(t, 1, run([]string{"delete", log, "111", "--confirm", "--delay", "0", "--manifest", filepath.Join(dir, "m.jsonl")}, &bytes.Buffer{}, &errOut))
	assert.Contains(t, errOut.String(), "token was rejected")
	assert.Len(t, fake.Requests(), 1, "stops rather than grinding through with a dead token")
}

func TestDeleteRejectsANegativeDelayAndAnUnusableLog(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "junk.jsonl")
	require.NoError(t, os.WriteFile(log, []byte("junk\n"), 0o644))
	var errOut bytes.Buffer
	assert.Equal(t, 1, run([]string{"delete", log, "111", "--delay", "-1"}, &bytes.Buffer{}, &errOut))
	assert.Contains(t, errOut.String(), "--delay")
	errOut.Reset()
	assert.Equal(t, 1, run([]string{"delete", log, "111"}, &bytes.Buffer{}, &errOut))
	assert.Contains(t, errOut.String(), "no usable messages")
}
