package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/12932/discord_message_retriever/internal/emotes"
	"github.com/12932/discord_message_retriever/internal/testutil"
)

// cdnFake answers emote URLs from a map; anything else is a 404.
type cdnFake struct {
	mu       sync.Mutex
	payloads map[string]any
	calls    []string
}

func (c *cdnFake) Fetch(_ context.Context, url string, _ int64) ([]byte, int, error) {
	c.mu.Lock()
	c.calls = append(c.calls, url)
	p, ok := c.payloads[url]
	c.mu.Unlock()
	if !ok {
		return nil, 404, nil
	}
	if err, isErr := p.(error); isErr {
		return nil, 0, err
	}
	return p.([]byte), 0, nil
}

func (c *cdnFake) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.calls)
}

func withFakeCDN(t *testing.T, payloads map[string]any) *cdnFake {
	t.Helper()
	fake := &cdnFake{payloads: payloads}
	old := emoteFetcher
	emoteFetcher = fake
	t.Cleanup(func() { emoteFetcher = old })
	return fake
}

const (
	emoteID = "1053336389900582952"
	pngBody = "\x89PNG\r\n\x1a\npayload"
)

func TestEmotesDownloadFillsTheDirectoriesAndIsIdempotent(t *testing.T) {
	cdn := withFakeCDN(t, map[string]any{
		emotes.EmojiCDN + "/" + emoteID + ".png":       png([]byte(pngBody)),
		emotes.EmojiCDN + "/400000000000000001.gif":    png([]byte("GIF89a")),
		emotes.StickerCDN + "/749054660769218631.json": png([]byte(`{"v":"5"}`)),
	})
	dir := t.TempDir()
	log := filepath.Join("..", "..", "testdata", "logs", "sample.jsonl.zst")
	args := []string{"emotes", "download", log, "--emote-dir", filepath.Join(dir, "emotes"), "--sticker-dir", filepath.Join(dir, "stickers")}

	var errOut bytes.Buffer
	require.Equal(t, 0, run(args, &bytes.Buffer{}, &errOut), errOut.String())
	assert.FileExists(t, filepath.Join(dir, "emotes", "forsenScoots_"+emoteID+".png"))
	assert.FileExists(t, filepath.Join(dir, "emotes", "pepeD_400000000000000001.gif"))
	assert.FileExists(t, filepath.Join(dir, "stickers", "Wave_749054660769218631.json"))
	assert.Equal(t, 3, cdn.count())
	assert.Contains(t, errOut.String(), "ok=3")

	// Re-run: every id is found on disk, so the CDN is never touched.
	errOut.Reset()
	require.Equal(t, 0, run(args, &bytes.Buffer{}, &errOut))
	assert.Equal(t, 3, cdn.count(), "a second run makes no CDN requests")
	assert.Contains(t, errOut.String(), "skipped-exists=3")
}

func png(b []byte) []byte { return b }

func TestEmotesDownloadExitsOneOnFailures(t *testing.T) {
	withFakeCDN(t, map[string]any{emotes.EmojiCDN + "/" + emoteID + ".png": errors.New("boom")})
	dir := t.TempDir()
	log := filepath.Join("..", "..", "testdata", "logs", "sample.jsonl")
	var errOut bytes.Buffer
	code := run([]string{"emotes", "download", log, "--emote-dir", filepath.Join(dir, "emotes"), "--sticker-dir", filepath.Join(dir, "stickers")}, &bytes.Buffer{}, &errOut)
	assert.Equal(t, 1, code)
	assert.Contains(t, errOut.String(), "download(s) failed")
	assert.FileExists(t, filepath.Join(dir, "emotes.failed.jsonl"))
}

func TestEmotesDownloadRejectsBadWorkerCount(t *testing.T) {
	var errOut bytes.Buffer
	assert.Equal(t, 1, run([]string{"emotes", "download", "x.jsonl", "--emote-workers", "0"}, &bytes.Buffer{}, &errOut))
	assert.Contains(t, errOut.String(), "--emote-workers")
}

func TestRetrieveCollectsEmotesByDefaultAndCanBeTurnedOff(t *testing.T) {
	live := []map[string]any{testutil.Message(1000, "10", "hi <:kek:"+emoteID+">", "alice")}
	withFakeDiscord(t, testutil.NewPaging(live, testutil.Options{}))
	cdn := withFakeCDN(t, map[string]any{emotes.EmojiCDN + "/" + emoteID + ".png": []byte(pngBody)})

	dir := t.TempDir()
	var errOut bytes.Buffer
	require.Equal(t, 0, run([]string{"retrieve", "10", "channel", "--output-dir", filepath.Join(dir, "logs"),
		"--emote-dir", filepath.Join(dir, "emotes"), "--sticker-dir", filepath.Join(dir, "stickers")}, &bytes.Buffer{}, &errOut), errOut.String())
	assert.FileExists(t, filepath.Join(dir, "emotes", "kek_"+emoteID+".png"))
	assert.Contains(t, errOut.String(), "Emotes and stickers: ok=1")
	assert.Contains(t, errOut.String(), "Attachments (1 file(s))", "the emote directory is reported as an output")
	assert.Equal(t, 1, cdn.count())

	off := t.TempDir()
	require.Equal(t, 0, run([]string{"retrieve", "10", "channel", "--output-dir", filepath.Join(off, "logs"), "--no-download-emotes",
		"--emote-dir", filepath.Join(off, "emotes")}, &bytes.Buffer{}, &bytes.Buffer{}))
	_, err := os.Stat(filepath.Join(off, "emotes"))
	assert.True(t, os.IsNotExist(err))
	assert.Equal(t, 1, cdn.count(), "no further CDN traffic with emotes off")
}

func TestRetrieveWithNoEmotesInTheMessagesCreatesNoDirectory(t *testing.T) {
	withFakeDiscord(t, testutil.NewPaging(liveMessages("10", 1000, 1003), testutil.Options{}))
	withFakeCDN(t, nil)
	dir := t.TempDir()
	var errOut bytes.Buffer
	require.Equal(t, 0, run([]string{"retrieve", "10", "channel", "--output-dir", filepath.Join(dir, "logs"), "--emote-dir", filepath.Join(dir, "emotes")}, &bytes.Buffer{}, &errOut))
	_, err := os.Stat(filepath.Join(dir, "emotes"))
	assert.True(t, os.IsNotExist(err), "a run that meets no emotes leaves no empty emotes/ behind")
	assert.Contains(t, errOut.String(), "No emotes or stickers found")
}
