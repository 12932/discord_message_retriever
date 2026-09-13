package attachments

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func legacyStore(t *testing.T) string {
	t.Helper()
	store := filepath.Join(t.TempDir(), "attachments")
	require.NoError(t, os.MkdirAll(filepath.Join(store, "blobs"), 0o755))
	for _, name := range []string{"1000_300.avif", "1001_301.png", "1002_302.mp3", "notes.txt", ".DS_Store", "1003_303.avif.4242.part", "abc_def.avif"} {
		require.NoError(t, os.WriteFile(filepath.Join(store, name), []byte(name), 0o644))
	}
	return store
}

func TestLegacyFilesFindsOnlyTheExactShape(t *testing.T) {
	store := legacyStore(t)
	files := LegacyFiles(store)
	require.Len(t, files, 3)
	assert.Equal(t, LegacyFile{Name: "1000_300.avif", MessageID: "1000", AttachmentID: "300"}, files[0])
	assert.Equal(t, "302", files[2].AttachmentID)
	assert.Nil(t, LegacyFiles(filepath.Join(t.TempDir(), "nowhere")))
}

func TestReindexIsIdempotentAndMovesNothing(t *testing.T) {
	store := legacyStore(t)
	added, err := ReindexLegacy(store)
	require.NoError(t, err)
	assert.Equal(t, 3, added)
	records := refsIn(t, store)
	require.Len(t, records, 3)
	assert.True(t, records[0].Legacy)
	assert.Equal(t, "1000_300.avif", records[0].StoredAs)
	assert.Empty(t, records[0].SHA256, "legacy files are never hashed")
	assert.FileExists(t, filepath.Join(store, "1000_300.avif"), "nothing is moved")

	added, err = ReindexLegacy(store)
	require.NoError(t, err)
	assert.Equal(t, 0, added)
	assert.Len(t, refsIn(t, store), 3)

	// A later run sees these ids as already stored.
	idx := LoadIndex(store)
	assert.True(t, idx.Contains("300"))
	assert.True(t, idx.Contains("302"))
}

func TestReindexOnAnEmptyDirectoryIsANoOp(t *testing.T) {
	store := filepath.Join(t.TempDir(), "empty")
	added, err := ReindexLegacy(store)
	require.NoError(t, err)
	assert.Equal(t, 0, added)
	_, err = os.Stat(IndexPath(store))
	assert.True(t, os.IsNotExist(err))
}

func TestVerifyAgreesOnAConsistentStore(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	payload := pngBytes(3, 3)
	res := fetchAndSettle(t, job(KindImage, "300", "https://cdn/a.png"), store, payload, Deps{})
	idx := LoadIndex(store)
	require.NoError(t, idx.Append(*res.Record))
	idx.Close()
	// Spooled, not yet compressed: pending, not dangling.
	report := VerifyStore(store)
	assert.True(t, report.Consistent())
	assert.Equal(t, 1, report.Entries)
	assert.Equal(t, 1, report.Pending)
	assert.Equal(t, 1, report.Spooled)

	// Compress it, and the entry resolves to a blob.
	RunCompressPhase(ctx, store, compressSettings(), CompressDeps{}, nil)
	report = VerifyStore(store)
	assert.True(t, report.Consistent())
	assert.Equal(t, 1, report.Blobs)
	assert.Equal(t, 0, report.Pending)
}

func TestVerifyReportsOrphansAndDanglingEntries(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	// An orphan: a blob nobody claims (the residue of a crash between storing and recording).
	_, err := WriteBytes([]byte("orphan"), BlobPath(DigestOf([]byte("orphan")), ".bin", store))
	require.NoError(t, err)
	// A staging file in the blob tree is not a blob.
	require.NoError(t, os.WriteFile(filepath.Join(BlobDirOf(store), DigestOf([]byte("orphan"))[:2], "x.part"), []byte("t"), 0o644))
	// Dangling entries: a digest with no blob, a legacy record whose file is gone, a record
	// with no digest at all.
	idx := LoadIndex(store)
	require.NoError(t, idx.Append(StoredRecord{MessageID: "1", AttachmentID: "300", SHA256: "ff" + DigestOf([]byte("x"))[2:], SourceExt: ".png"}))
	require.NoError(t, idx.Append(LegacyRecord{MessageID: "2", AttachmentID: "301", Legacy: true, StoredAs: "2_301.avif"}))
	require.NoError(t, idx.Append(map[string]any{"message_id": "3", "attachment_id": "302"}))
	idx.Close()

	report := VerifyStore(store)
	assert.False(t, report.Consistent())
	assert.Equal(t, 3, report.Entries)
	assert.Equal(t, 1, report.Legacy)
	assert.Equal(t, 1, report.Blobs)
	require.Len(t, report.Orphans, 1)
	assert.Contains(t, report.Orphans[0], DigestOf([]byte("orphan")))
	assert.Len(t, report.Dangling, 3)
}

func TestVerifyOnTheLegacyStore(t *testing.T) {
	store := legacyStore(t)
	_, err := ReindexLegacy(store)
	require.NoError(t, err)
	report := VerifyStore(store)
	assert.True(t, report.Consistent())
	assert.Equal(t, 3, report.Legacy)
	require.NoError(t, os.Remove(filepath.Join(store, "1001_301.png")))
	report = VerifyStore(store)
	require.Len(t, report.Dangling, 1)
	assert.Equal(t, "301", report.Dangling[0].AttachmentID)
}

func TestVerifyOnAMissingStoreIsEmptyAndConsistent(t *testing.T) {
	report := VerifyStore(filepath.Join(t.TempDir(), "nowhere"))
	assert.True(t, report.Consistent())
	assert.Equal(t, 0, report.Entries)
}
