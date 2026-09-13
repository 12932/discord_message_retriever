package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/12932/discord_message_retriever/internal/attachments"
	"github.com/12932/discord_message_retriever/internal/testutil"
)

// fastEncoder keeps the command tests quick: the built-in encoder at its fastest speed. The
// encoder itself is covered in internal/attachments.
func withFastCompression(t *testing.T) {
	t.Helper()
	old := compressDeps
	compressDeps = attachments.CompressDeps{Frames: noFrames{}}
	t.Cleanup(func() { compressDeps = old })
}

func TestAttachmentsCompressConvergesToAnEmptySpool(t *testing.T) {
	withFastCompression(t)
	dir := t.TempDir()
	store := filepath.Join(dir, "attachments")
	raw := smallPNG()
	_, err := attachments.WriteBytes(raw, attachments.SpoolPath(attachments.DigestOf(raw), store))
	require.NoError(t, err)
	_, err = attachments.WriteBytes([]byte("not an image"), attachments.SpoolPath(attachments.DigestOf([]byte("not an image")), store))
	require.NoError(t, err)

	var errOut bytes.Buffer
	code := run([]string{"attachments", "compress", "--attachment-dir", store, "--attachment-effort", "0", "--attachment-workers", "2"}, &bytes.Buffer{}, &errOut)
	require.Equal(t, 0, code, errOut.String())
	assert.Contains(t, errOut.String(), "Compression: ok=1, kept-original=1")
	assert.Contains(t, errOut.String(), "would not convert")
	assert.Empty(t, attachments.SpooledFiles(store))
	_, ok := attachments.ResolveBlob(attachments.DigestOf(raw), ".png", store)
	assert.True(t, ok)

	// A second run has nothing to do and says so.
	errOut.Reset()
	require.Equal(t, 0, run([]string{"attachments", "compress", "--attachment-dir", store}, &bytes.Buffer{}, &errOut))
	assert.Contains(t, errOut.String(), "Nothing awaiting compression")
}

func TestRetrieveCompressesAfterTheWalkUnlessDeferred(t *testing.T) {
	withFastCompression(t)
	url := "https://cdn.discordapp.com/attachments/10/300/a.png?ex=1"
	live := []map[string]any{messageWithAttachment(1000, "300", url, "a.png")}
	withFakeDiscord(t, testutil.NewPaging(live, testutil.Options{}))
	withFakeAttachmentCDN(t, map[string][]byte{url: smallPNG()})
	dir := t.TempDir()
	store := filepath.Join(dir, "attachments")
	var errOut bytes.Buffer
	code := run([]string{"retrieve", "10", "channel", "--output-dir", filepath.Join(dir, "logs"), "--download-attachments", "--attachment-effort", "0",
		"--attachment-dir", store, "--no-download-emotes"}, &bytes.Buffer{}, &errOut)
	require.Equal(t, 0, code, errOut.String())
	assert.Contains(t, errOut.String(), "Attachment compression: ok=1")
	assert.Empty(t, attachments.SpooledFiles(store))
	_, ok := attachments.ResolveBlob(attachments.DigestOf(smallPNG()), ".png", store)
	assert.True(t, ok, "the blob is under its final AVIF name")
	assert.Contains(t, errOut.String(), "Attachments (", "the store directory is reported as an output")
	_, err := os.Stat(attachments.SpoolDir(store))
	assert.True(t, os.IsNotExist(err))
}

func TestCompressRejectsAnUnknownEncoder(t *testing.T) {
	var errOut bytes.Buffer
	assert.Equal(t, 1, run([]string{"attachments", "compress", "--avif-encoder", "nope"}, &bytes.Buffer{}, &errOut))
}

func TestReindexThenVerifyOnALegacyStore(t *testing.T) {
	dir := t.TempDir()
	store := filepath.Join(dir, "attachments")
	require.NoError(t, os.MkdirAll(store, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(store, "1000_300.avif"), []byte("avif"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(store, "1001_301.avif"), []byte("avif"), 0o644))

	var errOut bytes.Buffer
	require.Equal(t, 0, run([]string{"attachments", "reindex", "--attachment-dir", store}, &bytes.Buffer{}, &errOut))
	assert.Contains(t, errOut.String(), "Recorded 2 pre-existing attachment(s)")
	errOut.Reset()
	require.Equal(t, 0, run([]string{"attachments", "verify", "--attachment-dir", store}, &bytes.Buffer{}, &errOut))
	assert.Contains(t, errOut.String(), "Index and store agree")

	// Plant an orphan blob: verify exits 1 and --list names it.
	_, err := attachments.WriteBytes([]byte("orphan"), attachments.BlobPath(attachments.DigestOf([]byte("orphan")), ".bin", store))
	require.NoError(t, err)
	errOut.Reset()
	assert.Equal(t, 1, run([]string{"attachments", "verify", "--attachment-dir", store, "--list"}, &bytes.Buffer{}, &errOut))
	assert.Contains(t, errOut.String(), "Orphan blob (no index entry)")
	assert.Contains(t, errOut.String(), "1 blob(s) have no index entry")
}
