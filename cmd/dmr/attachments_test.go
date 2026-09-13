package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/12932/discord_message_retriever/internal/attachments"
	"github.com/12932/discord_message_retriever/internal/testutil"
)

type attachmentCDN struct {
	mu       sync.Mutex
	payloads map[string][]byte
	calls    []string
}

func (c *attachmentCDN) Download(_ context.Context, url string, _ int64) ([]byte, error) {
	c.mu.Lock()
	c.calls = append(c.calls, url)
	p, ok := c.payloads[url]
	c.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("HTTP 404")
	}
	return p, nil
}

type noFrames struct{}

func (noFrames) FirstFramePNG(context.Context, string, []byte) ([]byte, error) {
	return nil, fmt.Errorf("no ffmpeg in tests")
}

func withFakeAttachmentCDN(t *testing.T, payloads map[string][]byte) *attachmentCDN {
	t.Helper()
	cdn := &attachmentCDN{payloads: payloads}
	old := attachmentDeps
	attachmentDeps = attachments.Deps{Downloader: cdn, Frames: noFrames{}}
	t.Cleanup(func() { attachmentDeps = old })
	return cdn
}

func smallPNG() []byte {
	img := image.NewRGBA(image.Rect(0, 0, 4, 4))
	img.Set(1, 1, color.RGBA{255, 0, 0, 255})
	var buf bytes.Buffer
	_ = png.Encode(&buf, img)
	return buf.Bytes()
}

func messageWithAttachment(id int64, attachmentID, url, filename string) map[string]any {
	m := testutil.Message(id, "10", "photo", "alice")
	m["attachments"] = []map[string]any{{"id": attachmentID, "url": url, "filename": filename, "content_type": "image/png", "size": 100}}
	return m
}

func TestRetrieveWithAttachmentsSpoolsAndIndexes(t *testing.T) {
	url := "https://cdn.discordapp.com/attachments/10/300/a.png?ex=1"
	live := []map[string]any{messageWithAttachment(1000, "300", url, "a.png"), testutil.Message(1001, "10", "plain", "bob")}
	withFakeDiscord(t, testutil.NewPaging(live, testutil.Options{}))
	cdn := withFakeAttachmentCDN(t, map[string][]byte{url: smallPNG()})
	withFakeCDN(t, nil)

	dir := t.TempDir()
	store := filepath.Join(dir, "attachments")
	var errOut bytes.Buffer
	code := run([]string{"retrieve", "10", "channel", "--output-dir", filepath.Join(dir, "logs"), "--download-attachments", "--defer-compression",
		"--attachment-dir", store, "--emote-dir", filepath.Join(dir, "emotes"), "--sticker-dir", filepath.Join(dir, "stickers")}, &bytes.Buffer{}, &errOut)
	require.Equal(t, 0, code, errOut.String())

	assert.Len(t, cdn.calls, 1)
	assert.Len(t, attachments.SpooledFiles(store), 1, "the original waits in the spool")
	var records []attachments.IndexRecord
	attachments.IterIndex(store, func(r attachments.IndexRecord) { records = append(records, r) })
	require.Len(t, records, 1)
	assert.Equal(t, "300", records[0].AttachmentID)
	assert.Equal(t, attachments.DigestOf(smallPNG()), records[0].SHA256)
	assert.Contains(t, errOut.String(), "Attachment downloads: downloaded=1")
	assert.Contains(t, errOut.String(), "await compression")

	// A second run skips it by index without spending the URL.
	errOut.Reset()
	require.Equal(t, 0, run([]string{"retrieve", "10", "channel", "--output-dir", filepath.Join(dir, "logs"), "--download-attachments", "--defer-compression",
		"--attachment-dir", store, "--no-download-emotes"}, &bytes.Buffer{}, &errOut))
	assert.Len(t, cdn.calls, 1)
	assert.Contains(t, errOut.String(), "skipped-exists=1")
}

func TestRetrieveWithAFailedDownloadExitsOneAndRecordsIt(t *testing.T) {
	url := "https://cdn.discordapp.com/attachments/10/300/gone.png"
	live := []map[string]any{messageWithAttachment(1000, "300", url, "gone.png")}
	withFakeDiscord(t, testutil.NewPaging(live, testutil.Options{}))
	withFakeAttachmentCDN(t, nil)
	dir := t.TempDir()
	store := filepath.Join(dir, "attachments")
	var errOut bytes.Buffer
	code := run([]string{"retrieve", "10", "channel", "--output-dir", filepath.Join(dir, "logs"), "--download-attachments", "--attachment-dir", store, "--no-download-emotes"}, &bytes.Buffer{}, &errOut)
	assert.Equal(t, 1, code)
	assert.Contains(t, errOut.String(), "attachment download(s) failed")
	assert.FileExists(t, attachments.FailuresPath(store))
	assert.Contains(t, errOut.String(), "Log written (", "the log is still reported")
}

func TestAttachmentsRescueFetchesAFailedFile(t *testing.T) {
	url := "https://cdn.discordapp.com/attachments/10/300/a.png?ex=1"
	cdn := withFakeAttachmentCDN(t, map[string][]byte{url: smallPNG()})
	dir := t.TempDir()
	store := filepath.Join(dir, "attachments")
	jobfile := filepath.Join(dir, "rescue.jsonl")
	job := attachments.Job{MessageID: "1000", AttachmentID: "300", ChannelID: "10", URL: url, Filename: "a.png", Kind: attachments.KindImage}
	line, _ := json.Marshal(job)
	require.NoError(t, os.WriteFile(jobfile, append(line, '\n'), 0o644))
	t.Setenv("DISCORD_TOKEN", "")

	var errOut bytes.Buffer
	code := run([]string{"attachments", "rescue", jobfile, "--attachment-dir", store, "--defer-compression"}, &bytes.Buffer{}, &errOut)
	require.Equal(t, 0, code, errOut.String())
	assert.Len(t, cdn.calls, 1)
	assert.Len(t, attachments.SpooledFiles(store), 1)
	assert.Contains(t, errOut.String(), "no longer needed")
	assert.Contains(t, errOut.String(), "No DISCORD_TOKEN set")

	// Re-running is a no-op: the index already covers the job.
	errOut.Reset()
	require.Equal(t, 0, run([]string{"attachments", "rescue", jobfile, "--attachment-dir", store, "--defer-compression"}, &bytes.Buffer{}, &errOut))
	assert.Len(t, cdn.calls, 1)
	assert.Contains(t, errOut.String(), "skipped-exists=1")
}

func TestAttachmentsRescueExitsOneWhenALinkIsDead(t *testing.T) {
	withFakeAttachmentCDN(t, nil)
	dir := t.TempDir()
	jobfile := filepath.Join(dir, "rescue.jsonl")
	require.NoError(t, os.WriteFile(jobfile, []byte(`{"message_id":"1","attachment_id":"300","url":"https://cdn/dead.png","kind":"image"}`+"\n"), 0o644))
	t.Setenv("DISCORD_TOKEN", "")
	var errOut bytes.Buffer
	assert.Equal(t, 1, run([]string{"attachments", "rescue", jobfile, "--attachment-dir", filepath.Join(dir, "a")}, &bytes.Buffer{}, &errOut))
	assert.Contains(t, errOut.String(), "1 attachment(s) failed")
}

func TestAttachmentsRescueRejectsAnEmptyOrMissingFile(t *testing.T) {
	dir := t.TempDir()
	empty := filepath.Join(dir, "empty.jsonl")
	require.NoError(t, os.WriteFile(empty, []byte("junk\n"), 0o644))
	var errOut bytes.Buffer
	assert.Equal(t, 1, run([]string{"attachments", "rescue", empty}, &bytes.Buffer{}, &errOut))
	assert.Contains(t, errOut.String(), "no usable attachment jobs")
	assert.Equal(t, 1, run([]string{"attachments", "rescue", filepath.Join(dir, "missing.jsonl")}, &bytes.Buffer{}, &errOut))
}

func TestAttachmentFlagValidation(t *testing.T) {
	for _, args := range [][]string{
		{"retrieve", "10", "channel", "--attachment-quality", "101"},
		{"retrieve", "10", "channel", "--attachment-effort", "11"},
		{"attachments", "rescue", "x", "--avif-encoder", "magick"},
	} {
		var errOut bytes.Buffer
		assert.Equal(t, 1, run(args, &bytes.Buffer{}, &errOut), strings.Join(args, " "))
		assert.Contains(t, errOut.String(), "--a")
	}
}
