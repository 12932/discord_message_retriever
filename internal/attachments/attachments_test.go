package attachments

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/12932/discord_message_retriever/internal/testutil"
)

var ctx = context.Background()

func init() {
	// Keep the retry logic exercised but stop it sleeping through the suite.
	DownloadRetryBase = time.Millisecond
	DownloadRetryCap = time.Millisecond
	DownloadAbandonGrace = 200 * time.Millisecond
}

// fakeDownloader answers from a map: bytes are served, an error is returned. Absent URLs 404.
type fakeDownloader struct {
	mu       sync.Mutex
	payloads map[string]any
	calls    []string
}

func newDownloader(payloads map[string]any) *fakeDownloader {
	return &fakeDownloader{payloads: payloads}
}

func (d *fakeDownloader) Download(_ context.Context, url string, maxBytes int64) ([]byte, error) {
	d.mu.Lock()
	d.calls = append(d.calls, url)
	p, ok := d.payloads[url]
	d.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("HTTP 404")
	}
	switch v := p.(type) {
	case error:
		return nil, v
	case []byte:
		if int64(len(v)) > maxBytes {
			return nil, ErrTooLarge
		}
		return v, nil
	}
	panic("bad payload")
}

func (d *fakeDownloader) Calls() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.calls...)
}

type fakeFrames struct {
	frame []byte
	err   error
	calls int
}

func (f *fakeFrames) FirstFramePNG(context.Context, string, []byte) ([]byte, error) {
	f.calls++
	return f.frame, f.err
}

func pngBytes(w, h int) []byte {
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			img.Set(x, y, color.RGBA{200, 40, 40, 255})
		}
	}
	var buf bytes.Buffer
	_ = png.Encode(&buf, img)
	return buf.Bytes()
}

func job(kind Kind, id string, url string) Job {
	return Job{MessageID: "1000", AttachmentID: id, ChannelID: "100", URL: url, Filename: "file" + string(kind), Kind: kind}
}

func fetchAndSettle(t *testing.T, j Job, outdir string, payload []byte, deps Deps) Result {
	t.Helper()
	if deps.Downloader == nil {
		deps.Downloader = newDownloader(map[string]any{j.URL: payload})
	}
	if deps.Frames == nil {
		deps.Frames = &fakeFrames{}
	}
	return DownloadAttachment(ctx, j, outdir, Settings{MaxBytes: DefaultMaxBytes, HaveFFmpeg: true}, deps)
}

func refsIn(t *testing.T, outdir string) []IndexRecord {
	t.Helper()
	var out []IndexRecord
	IterIndex(outdir, func(r IndexRecord) { out = append(out, r) })
	return out
}

// --- classification -------------------------------------------------------------------------

func TestClassify(t *testing.T) {
	assert.Equal(t, KindImage, Classify("image/png", "x.bin"))
	assert.Equal(t, KindVideo, Classify("video/mp4; codecs=avc1", "x"))
	assert.Equal(t, KindOther, Classify("audio/mpeg", "x.png"), "a useful content type wins over the extension")
	assert.Equal(t, KindVideo, Classify("", "clip.MOV"), "a null content type falls back to the extension")
	assert.Equal(t, KindImage, Classify("application/octet-stream", "photo.jpeg"))
	assert.Equal(t, KindOther, Classify("", "archive.zip"))
	assert.Equal(t, KindOther, Classify("", ""))
}

func TestCollectJobs(t *testing.T) {
	m := testutil.Message(1000, "100", "photo", "alice")
	m["attachments"] = []map[string]any{
		{"id": "300", "filename": "IMG.jpg", "size": 5, "url": "https://cdn/a.jpg", "content_type": "image/jpeg"},
		{"id": "301", "filename": "clip.mp4", "url": "https://cdn/b.mp4"},
		{"id": "302", "url": ""},   // no url
		{"filename": "orphan.bin"}, // no id
	}
	raw, _ := json.Marshal(m)
	jobs := CollectJobs(raw)
	require.Len(t, jobs, 2)
	assert.Equal(t, Job{MessageID: "1000", AttachmentID: "300", ChannelID: "100", URL: "https://cdn/a.jpg", Filename: "IMG.jpg", Size: 5, Kind: KindImage}, jobs[0])
	assert.Equal(t, KindVideo, jobs[1].Kind)
	assert.Empty(t, CollectJobs(json.RawMessage(`{"channel_id": "1", "attachments": [{"id": "1", "url": "u"}]}`)), "a message without an id yields nothing")
	assert.Empty(t, CollectJobs(json.RawMessage(`garbage`)))
}

func TestChannelIDFromURL(t *testing.T) {
	assert.Equal(t, "100000000000000002", ChannelIDFromURL("https://cdn.discordapp.com/attachments/100000000000000002/300000000000000001/IMG_0001.jpg?ex=1"))
	assert.Empty(t, ChannelIDFromURL("https://cdn.discordapp.com/emojis/1.png"))
	assert.Empty(t, ChannelIDFromURL(""))
}

func TestVerbatimExtension(t *testing.T) {
	assert.Equal(t, ".mp3", VerbatimExtension("song.MP3"))
	assert.Equal(t, ".bin", VerbatimExtension("noext"))
	assert.Equal(t, ".bin", VerbatimExtension("x.this-is-odd"))
	assert.Equal(t, ".bin", VerbatimExtension("x."+strings.Repeat("a", 12)))
	assert.Equal(t, ".bin", VerbatimExtension(""))
}

// --- store layout and sniffing ------------------------------------------------------------

func TestStoreLayout(t *testing.T) {
	digest := DigestOf([]byte("hello"))
	assert.Equal(t, "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824", digest)
	assert.Equal(t, filepath.Join("store", "blobs", "2c", digest+".avif"), BlobPath(digest, ".avif", "store"))
	assert.Equal(t, "store_to_be_compressed", SpoolDir("store/"))
	assert.Equal(t, "store.index.jsonl", IndexPath("store"))
	assert.Equal(t, "store.rescue.jsonl", RescuePath("store"))
	assert.Equal(t, "store.failed.jsonl", FailuresPath("store"))
	assert.Equal(t, filepath.Join("store_to_be_compressed", digest), SpoolPath(digest, "store"))
}

func TestSniffExtension(t *testing.T) {
	assert.Equal(t, ".png", SniffExtension(pngBytes(4, 4)))
	assert.Equal(t, ".jpg", SniffExtension([]byte("\xff\xd8\xff\xe0\x00\x10JFIF\x00")))
	assert.Equal(t, ".gif", SniffExtension([]byte("GIF89a\x01\x00\x01\x00")))
	assert.Equal(t, ".webp", SniffExtension([]byte("RIFF\x00\x00\x00\x00WEBPVP8 ")))
	assert.Equal(t, ".bin", SniffExtension([]byte("ID3\x03\x00\x00\x00")), "audio is not an image the compress stage could handle")
	assert.Equal(t, ".bin", SniffExtension([]byte("just text")))
	assert.Equal(t, ".bin", SniffExtension(nil))
}

func TestSpooledFilesSkipsStagingAndDotfiles(t *testing.T) {
	dir := t.TempDir()
	spool := SpoolDir(filepath.Join(dir, "store"))
	require.NoError(t, os.MkdirAll(spool, 0o755))
	for _, name := range []string{"bbb", "aaa", "ccc.part", ".DS_Store"} {
		require.NoError(t, os.WriteFile(filepath.Join(spool, name), []byte("x"), 0o644))
	}
	files := SpooledFiles(filepath.Join(dir, "store"))
	assert.Equal(t, []string{filepath.Join(spool, "aaa"), filepath.Join(spool, "bbb")}, files)
	assert.Nil(t, SpooledFiles(filepath.Join(dir, "nowhere")))
}

func TestCommitFirstWriterWins(t *testing.T) {
	dir := t.TempDir()
	dest := filepath.Join(dir, "blobs", "ab", "abcd.avif")
	created, err := WriteBytes([]byte("one"), dest)
	require.NoError(t, err)
	assert.True(t, created)
	created, err = WriteBytes([]byte("one"), dest)
	require.NoError(t, err)
	assert.False(t, created, "an equal blob already there is observed as a duplicate")
	entries, _ := os.ReadDir(filepath.Dir(dest))
	assert.Len(t, entries, 1, "no staging file is left behind")
	data, _ := os.ReadFile(dest)
	assert.Equal(t, "one", string(data))
}

func TestUniquePartialsDoNotCollide(t *testing.T) {
	a, b := uniquePartial("x"), uniquePartial("x")
	assert.NotEqual(t, a, b)
	assert.True(t, strings.HasSuffix(a, ".part"))
}

// --- the index --------------------------------------------------------------------------------

func TestIndexRoundTrip(t *testing.T) {
	dir := t.TempDir()
	store := filepath.Join(dir, "store")
	idx := LoadIndex(store)
	assert.Equal(t, 0, idx.Len())
	assert.False(t, idx.Contains("300"))
	require.NoError(t, idx.Append(StoredRecord{MessageID: "1", AttachmentID: "300", SHA256: "ab", SourceExt: ".png", Bytes: 3}))
	require.NoError(t, idx.Append(LegacyRecord{MessageID: "2", AttachmentID: "200", Legacy: true, StoredAs: "2_200.avif"}))
	assert.True(t, idx.Contains("300"))
	assert.True(t, idx.Contains("200"))
	assert.False(t, idx.Contains("not-an-id"))
	idx.Close()

	reloaded := LoadIndex(store)
	assert.Equal(t, 2, reloaded.Len())
	assert.True(t, reloaded.Contains("300"))
	assert.True(t, reloaded.Contains("200"))
	assert.False(t, reloaded.Contains("299"))

	records := refsIn(t, store)
	require.Len(t, records, 2)
	assert.Equal(t, "ab", records[0].SHA256)
	assert.Equal(t, int64(3), *records[0].Bytes)
	assert.True(t, records[1].Legacy)
	assert.Equal(t, "2_200.avif", records[1].StoredAs)

	data, _ := os.ReadFile(IndexPath(store))
	assert.Equal(t, `{"message_id":"1","attachment_id":"300","sha256":"ab","source_ext":".png","bytes":3}`, strings.Split(string(data), "\n")[0], "the Python field order")
}

func TestIndexToleratesTornLines(t *testing.T) {
	dir := t.TempDir()
	store := filepath.Join(dir, "store")
	require.NoError(t, os.WriteFile(IndexPath(store), []byte(`{"message_id":"1","attachment_id":"300","sha256":"ab"}`+"\n"+`{"message_id":"1","attach`), 0o644))
	idx := LoadIndex(store)
	assert.Equal(t, 1, idx.Len())
	assert.True(t, idx.Contains("300"))
}

func TestIndexReadsThePythonFixture(t *testing.T) {
	store := filepath.Join("..", "..", "testdata", "attachments", "store")
	idx := LoadIndex(store)
	assert.Equal(t, 3, idx.Len())
	assert.True(t, idx.Contains("300000000000000001"))
	assert.True(t, idx.Contains("300000000000000003"), "legacy entries count")
	records := refsIn(t, store)
	require.Len(t, records, 3)
	assert.Equal(t, ".jpg", records[0].SourceExt)
	assert.Equal(t, int64(0), *records[1].Bytes, "a zero byte count is present, not omitted")
	assert.True(t, records[2].Legacy)
}

// --- download outcomes ------------------------------------------------------------------------

func TestAnImageIsSpooledAndRecorded(t *testing.T) {
	dir := t.TempDir()
	store := filepath.Join(dir, "store")
	payload := pngBytes(8, 8)
	j := job(KindImage, "300", "https://cdn/a.png")
	res := fetchAndSettle(t, j, store, payload, Deps{})
	assert.Equal(t, StatusDownloaded, res.Status)
	require.NotNil(t, res.Record)
	assert.Equal(t, DigestOf(payload), res.Record.SHA256)
	assert.Equal(t, ".png", res.Record.SourceExt)
	assert.Equal(t, int64(len(payload)), res.Record.Bytes)
	spooled, _ := os.ReadFile(SpoolPath(DigestOf(payload), store))
	assert.Equal(t, payload, spooled)
	_, err := os.Stat(BlobDirOf(store))
	assert.True(t, os.IsNotExist(err), "nothing is stored under a final name until compressed")
}

func TestAnOtherFileGoesStraightToTheBlobStore(t *testing.T) {
	dir := t.TempDir()
	store := filepath.Join(dir, "store")
	payload := []byte("ID3 not really an mp3 but bytes")
	j := job(KindOther, "300", "https://cdn/song.mp3")
	j.Filename = "song.mp3"
	res := fetchAndSettle(t, j, store, payload, Deps{})
	assert.Equal(t, StatusOK, res.Status)
	assert.Equal(t, ".mp3", res.Record.SourceExt, "the filename is trusted for verbatim files")
	path, ok := ResolveBlob(DigestOf(payload), ".mp3", store)
	assert.True(t, ok)
	stored, _ := os.ReadFile(path)
	assert.Equal(t, payload, stored)
	assert.Nil(t, SpooledFiles(store))
}

func TestAVideoIsReducedToItsFirstFrameWithoutDownloading(t *testing.T) {
	dir := t.TempDir()
	store := filepath.Join(dir, "store")
	frame := pngBytes(2, 2)
	frames := &fakeFrames{frame: frame}
	downloader := newDownloader(nil)
	res := fetchAndSettle(t, job(KindVideo, "300", "https://cdn/clip.mp4"), store, nil, Deps{Downloader: downloader, Frames: frames})
	assert.Equal(t, StatusDownloaded, res.Status)
	assert.Equal(t, 1, frames.calls)
	assert.Empty(t, downloader.Calls(), "the video itself is never downloaded")
	assert.Equal(t, DigestOf(frame), res.Record.SHA256)
	assert.Equal(t, ".png", res.Record.SourceExt)
}

func TestAVideoWithoutFFmpegIsSkippedNotFailed(t *testing.T) {
	res := DownloadAttachment(ctx, job(KindVideo, "300", "u"), t.TempDir(), Settings{HaveFFmpeg: false}, Deps{Downloader: newDownloader(nil), Frames: &fakeFrames{}})
	assert.Equal(t, StatusNoFFmpeg, res.Status)
	assert.Nil(t, res.Record, "a skip must not be indexed, or installing ffmpeg would never fetch it")
}

func TestAVideoWhoseFrameCannotBeReadFails(t *testing.T) {
	res := fetchAndSettle(t, job(KindVideo, "300", "u"), t.TempDir(), nil, Deps{Downloader: newDownloader(nil), Frames: &fakeFrames{err: errors.New("moov atom not found")}})
	assert.Equal(t, StatusFailed, res.Status)
	assert.Contains(t, res.Detail, "moov")
}

func TestOversizedAttachmentsAreSkippedBeforeAndDuringDownload(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	big := job(KindImage, "300", "https://cdn/big.png")
	big.Size = DefaultMaxBytes + 1
	d := newDownloader(map[string]any{big.URL: pngBytes(1, 1)})
	res := DownloadAttachment(ctx, big, store, Settings{MaxBytes: DefaultMaxBytes, HaveFFmpeg: true}, Deps{Downloader: d, Frames: &fakeFrames{}})
	assert.Equal(t, StatusTooLarge, res.Status)
	assert.Empty(t, d.Calls(), "skipped before a single byte moves")

	// Size unknown, the stream runs past the cap.
	unknown := job(KindImage, "301", "https://cdn/unknown.png")
	res = DownloadAttachment(ctx, unknown, store, Settings{MaxBytes: 10, HaveFFmpeg: true}, Deps{Downloader: newDownloader(map[string]any{unknown.URL: pngBytes(4, 4)}), Frames: &fakeFrames{}})
	assert.Equal(t, StatusTooLarge, res.Status)
	assert.Contains(t, res.Detail, "while streaming")
	assert.Nil(t, res.Record)
}

func TestADuplicateCostsTheTransferButNotTheWrite(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	payload := pngBytes(3, 3)
	first := fetchAndSettle(t, job(KindImage, "300", "https://cdn/a.png"), store, payload, Deps{})
	assert.Equal(t, StatusDownloaded, first.Status)
	second := fetchAndSettle(t, job(KindImage, "301", "https://cdn/b.png"), store, payload, Deps{})
	assert.Equal(t, StatusDeduped, second.Status)
	require.NotNil(t, second.Record, "the duplicate still gets its own index entry")
	assert.Equal(t, "301", second.Record.AttachmentID)
	assert.Equal(t, first.Record.SHA256, second.Record.SHA256)
	assert.Len(t, SpooledFiles(store), 1)

	// And a blob already compressed under its final name is a duplicate too.
	other := []byte("verbatim bytes")
	j := job(KindOther, "302", "https://cdn/c.bin")
	j.Filename = "c.bin"
	fetchAndSettle(t, j, store, other, Deps{})
	j2 := job(KindOther, "303", "https://cdn/d.bin")
	j2.Filename = "d.bin"
	assert.Equal(t, StatusDeduped, fetchAndSettle(t, j2, store, other, Deps{}).Status)
}

func TestADeadURLFailsWithoutRetryButATransportBlipIsRetried(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	dead := newDownloader(nil) // everything 404s
	res := DownloadAttachment(ctx, job(KindImage, "300", "u"), store, Settings{MaxBytes: DefaultMaxBytes}, Deps{Downloader: dead, Frames: &fakeFrames{}})
	assert.Equal(t, StatusFailed, res.Status)
	assert.Contains(t, res.Detail, "HTTP 404")
	assert.Len(t, dead.Calls(), 1, "an HTTP error is not retried: only a fresh URL can fix it")

	attempts := 0
	flaky := &funcDownloader{func(string) ([]byte, error) {
		attempts++
		if attempts < 3 {
			return nil, &transportError{errors.New("connection reset")}
		}
		return pngBytes(1, 1), nil
	}}
	res = DownloadAttachment(ctx, job(KindImage, "301", "u"), store, Settings{MaxBytes: DefaultMaxBytes}, Deps{Downloader: flaky, Frames: &fakeFrames{}})
	assert.Equal(t, StatusDownloaded, res.Status)
	assert.Equal(t, 3, attempts)

	attempts = 0
	always := &funcDownloader{func(string) ([]byte, error) {
		attempts++
		return nil, &transportError{errors.New("connection reset")}
	}}
	res = DownloadAttachment(ctx, job(KindImage, "302", "u"), store, Settings{MaxBytes: DefaultMaxBytes}, Deps{Downloader: always, Frames: &fakeFrames{}})
	assert.Equal(t, StatusFailed, res.Status)
	assert.Equal(t, DownloadMaxAttempts, attempts)
}

type funcDownloader struct {
	fn func(url string) ([]byte, error)
}

func (f *funcDownloader) Download(_ context.Context, url string, _ int64) ([]byte, error) {
	return f.fn(url)
}

// --- the pool ---------------------------------------------------------------------------------

func runPool(t *testing.T, store string, jobs []Job, deps Deps, settings Settings) *Pool {
	t.Helper()
	pool := NewPool(store, settings, 0, 0, deps)
	defer pool.Close()
	pool.Submit(jobs)
	pool.Finish(nil)
	return pool
}

func settings() Settings { return Settings{MaxBytes: DefaultMaxBytes, HaveFFmpeg: true} }

func TestPoolStoresRecordsAndSkipsWhatTheIndexKnows(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	payload := pngBytes(5, 5)
	d := newDownloader(map[string]any{"https://cdn/a.png": payload})
	deps := Deps{Downloader: d, Frames: &fakeFrames{}}
	pool := runPool(t, store, []Job{job(KindImage, "300", "https://cdn/a.png")}, deps, settings())
	assert.Equal(t, 1, pool.Counts[StatusDownloaded])
	assert.Equal(t, 1, pool.Submitted)
	records := refsIn(t, store)
	require.Len(t, records, 1)
	assert.Equal(t, "300", records[0].AttachmentID)

	// A second run finds the id in the index and never spends the URL.
	second := runPool(t, store, []Job{job(KindImage, "300", "https://cdn/a.png")}, deps, settings())
	assert.Equal(t, 1, second.Counts[StatusExists])
	assert.Equal(t, 0, second.Submitted)
	assert.Equal(t, 1, second.Seen)
	assert.Len(t, d.Calls(), 1)
}

func TestPoolRecordsFailuresAsTheyHappen(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	deps := Deps{Downloader: newDownloader(nil), Frames: &fakeFrames{}}
	pool := runPool(t, store, []Job{job(KindImage, "300", "https://cdn/gone.png")}, deps, settings())
	assert.Equal(t, 1, pool.Counts[StatusFailed])
	data, err := os.ReadFile(FailuresPath(store))
	require.NoError(t, err)
	var rec map[string]any
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(string(data))), &rec))
	assert.Equal(t, "300", rec["attachment_id"])
	assert.Contains(t, rec["error"], "HTTP 404")
	assert.Empty(t, refsIn(t, store), "a failure is never indexed")
}

func TestPoolCreatesNothingWhenNothingIsSubmitted(t *testing.T) {
	dir := t.TempDir()
	pool := NewPool(filepath.Join(dir, "store"), settings(), 0, 0, Deps{Downloader: newDownloader(nil)})
	pool.Finish(nil)
	pool.Close()
	entries, _ := os.ReadDir(dir)
	assert.Empty(t, entries)
}

func TestPoolRefreshesAnExpiredURLOnce(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	payload := pngBytes(2, 2)
	d := newDownloader(map[string]any{"https://cdn/fresh.png": payload}) // the stale URL 404s
	refreshed := 0
	fetch := func(channelID, messageID string) json.RawMessage {
		refreshed++
		assert.Equal(t, "100", channelID)
		return json.RawMessage(`{"id": "1000", "attachments": [{"id": "300", "url": "https://cdn/fresh.png"}]}`)
	}
	pool := runPool(t, store, []Job{job(KindImage, "300", "https://cdn/stale.png")}, Deps{Downloader: d, Frames: &fakeFrames{}, FetchMessage: fetch}, settings())
	assert.Equal(t, 1, refreshed)
	assert.Equal(t, 1, pool.Counts[StatusDownloaded])
	assert.Equal(t, 0, pool.Counts[StatusFailed])
	assert.Equal(t, []string{"https://cdn/stale.png", "https://cdn/fresh.png"}, d.Calls())

	// A job whose refreshed URL also fails is recorded failed, with no second refresh.
	refreshed = 0
	pool = runPool(t, store, []Job{job(KindImage, "301", "https://cdn/stale2.png")}, Deps{Downloader: newDownloader(nil), Frames: &fakeFrames{}, FetchMessage: func(string, string) json.RawMessage {
		refreshed++
		return json.RawMessage(`{"id": "1000", "attachments": [{"id": "301", "url": "https://cdn/also-dead.png"}]}`)
	}}, settings())
	assert.Equal(t, 1, refreshed, "one refresh attempt per attachment")
	assert.Equal(t, 1, pool.Counts[StatusFailed])
}

func TestRefreshJobURLOutcomes(t *testing.T) {
	j := job(KindImage, "300", "https://cdn.discordapp.com/attachments/100/300/a.png?ex=1")
	j.ChannelID = ""
	got, ok := RefreshJobURL(j, func(channelID, messageID string) json.RawMessage {
		assert.Equal(t, "100", channelID, "the channel is read off the URL when the job lacks it")
		return json.RawMessage(`{"attachments": [{"id": "300", "url": "https://fresh"}]}`)
	})
	assert.True(t, ok)
	assert.Equal(t, "https://fresh", got.URL)
	assert.Equal(t, "100", got.ChannelID)

	_, ok = RefreshJobURL(j, func(string, string) json.RawMessage { return nil })
	assert.False(t, ok, "a deleted message cannot be refreshed")
	_, ok = RefreshJobURL(j, func(string, string) json.RawMessage { return json.RawMessage(`{"attachments": []}`) })
	assert.False(t, ok, "an edit dropped the attachment")
	j.URL = "https://elsewhere/x"
	_, ok = RefreshJobURL(j, func(string, string) json.RawMessage { t.Fatal("no channel, no request"); return nil })
	assert.False(t, ok)
}

type blockingDownloader struct {
	release chan struct{}
	started chan struct{}
	payload []byte
}

func (b *blockingDownloader) Download(ctx context.Context, _ string, _ int64) ([]byte, error) {
	b.started <- struct{}{}
	select {
	case <-b.release:
		return b.payload, nil
	case <-ctx.Done():
		return nil, &transportError{ctx.Err()}
	}
}

func TestAbandonWritesTheRescueFileAndLetsLandedDownloadsBeIndexed(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	payload := pngBytes(2, 2)
	d := &blockingDownloader{release: make(chan struct{}), started: make(chan struct{}, 10), payload: payload}
	pool := NewPool(store, settings(), 1, 4, Deps{Downloader: d, Frames: &fakeFrames{}})
	jobs := []Job{job(KindImage, "300", "https://cdn/a.png"), job(KindImage, "301", "https://cdn/b.png"), job(KindImage, "302", "https://cdn/c.png")}
	pool.Submit(jobs)
	<-d.started // one worker, one download in flight, two queued

	// Release the in-flight download just after abandon starts waiting, so it lands in grace.
	go func() {
		time.Sleep(20 * time.Millisecond)
		close(d.release)
	}()
	rescue := pool.Abandon()
	pool.Close()

	require.NotEmpty(t, rescue)
	rescued, err := LoadJobs(rescue)
	require.NoError(t, err)
	ids := map[string]bool{}
	for _, j := range rescued {
		ids[j.AttachmentID] = true
	}
	assert.Equal(t, map[string]bool{"300": true, "301": true, "302": true}, ids, "everything unresolved at the moment of abandon is rescued")

	// The in-flight download that landed during grace is indexed; the queued ones never ran.
	records := refsIn(t, store)
	require.Len(t, records, 1)
	assert.Equal(t, "300", records[0].AttachmentID)
	assert.Equal(t, 1, pool.Counts[StatusDownloaded])
	assert.Equal(t, 0, pool.Counts[StatusFailed], "cancelled jobs are not failures")
	_, err = os.Stat(FailuresPath(store))
	assert.True(t, os.IsNotExist(err))
}

func TestAbandonRecordsOrphansSubmittedAfterIt(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	pool := NewPool(store, settings(), 1, 4, Deps{Downloader: newDownloader(nil), Frames: &fakeFrames{}})
	pool.Abandon()
	pool.Submit([]Job{job(KindImage, "300", "u")})
	unresolved := pool.UnresolvedJobs()
	require.Len(t, unresolved, 1)
	assert.Equal(t, "300", unresolved[0].AttachmentID)
	pool.Close()
}

func TestAbandonWithNothingPendingWritesNoRescue(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	pool := NewPool(store, settings(), 1, 4, Deps{Downloader: newDownloader(map[string]any{"u": pngBytes(1, 1)}), Frames: &fakeFrames{}})
	pool.Submit([]Job{job(KindImage, "300", "u")})
	pool.Finish(nil)
	assert.Empty(t, pool.Abandon())
	pool.Close()
	_, err := os.Stat(RescuePath(store))
	assert.True(t, os.IsNotExist(err))
}

// --- job files ----------------------------------------------------------------------------------

func TestLoadJobsDedupesAndSkipsJunk(t *testing.T) {
	path := filepath.Join(t.TempDir(), "r.jsonl")
	lines := []string{
		`{"message_id": "1", "attachment_id": "300", "url": "u", "filename": "a.png", "size": 5, "kind": "image", "channel_id": "100"}`,
		`{"message_id": "1", "attachment_id": "300", "url": "u"}`, // duplicate
		`not json`,
		`{"message_id": "1", "attachment_id": "301"}`,         // no url
		`{"message_id": 2, "attachment_id": 302, "url": "v"}`, // numeric ids, no kind
	}
	require.NoError(t, os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o644))
	jobs, err := LoadJobs(path)
	require.NoError(t, err)
	require.Len(t, jobs, 2)
	assert.Equal(t, Job{MessageID: "1", AttachmentID: "300", ChannelID: "100", URL: "u", Filename: "a.png", Size: 5, Kind: KindImage}, jobs[0])
	assert.Equal(t, Job{MessageID: "2", AttachmentID: "302", URL: "v", Kind: KindOther}, jobs[1])
	_, err = LoadJobs(filepath.Join(t.TempDir(), "missing"))
	assert.Error(t, err)
}

func TestLoadJobsReadsThePythonRescueAndFailedFiles(t *testing.T) {
	base := filepath.Join("..", "..", "testdata", "attachments", "store")
	rescued, err := LoadJobs(base + ".rescue.jsonl")
	require.NoError(t, err)
	require.Len(t, rescued, 1)
	assert.Equal(t, "300000000000000001", rescued[0].AttachmentID)
	assert.Equal(t, KindImage, rescued[0].Kind)
	assert.Equal(t, int64(123456), rescued[0].Size)

	failed, err := LoadJobs(base + ".failed.jsonl")
	require.NoError(t, err)
	require.Len(t, failed, 2)
	assert.Empty(t, failed[1].ChannelID, "an old-format line has no channel_id")
	assert.Equal(t, "100000000000000002", ChannelIDFromURL(failed[1].URL), "but the URL still names it")
}

func TestRescueFileRoundTrip(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	j := job(KindImage, "300", "https://cdn/a.png")
	path, ok := WriteRescueFile([]Job{j}, store)
	assert.True(t, ok)
	jobs, err := LoadJobs(path)
	require.NoError(t, err)
	assert.Equal(t, []Job{j}, jobs)
	data, _ := os.ReadFile(path)
	assert.Contains(t, string(data), `"message_id":"1000","attachment_id":"300","channel_id":"100","url":`, "the Python field order")
	_, ok = WriteRescueFile(nil, store)
	assert.False(t, ok)
}

func TestSummarise(t *testing.T) {
	assert.Equal(t, "nothing to do", Summarise(nil))
	assert.Equal(t, "ok=1, duplicate=2, failed=3", Summarise(map[Status]int{StatusFailed: 3, StatusOK: 1, StatusDeduped: 2}))
}
