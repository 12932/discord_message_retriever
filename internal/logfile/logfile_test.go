package logfile

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/12932/discord_message_retriever/internal/snowflake"
)

func fixture(name string) string { return filepath.Join("..", "..", "testdata", "logs", name) }

const (
	general = "100000000000000001"
	random  = "100000000000000002"
)

func ids(messages []Message) []snowflake.ID {
	out := make([]snowflake.ID, len(messages))
	for i, m := range messages {
		out[i] = m.ID
	}
	return out
}

// --- reading what Python wrote -----------------------------------------------------------

func TestLoadsAPythonWrittenPlainLog(t *testing.T) {
	messages, err := Load(fixture("sample.jsonl"))
	require.NoError(t, err)
	require.Len(t, messages, 7)
	assert.Equal(t, general, messages[0].ChannelID)
	assert.Equal(t, random, messages[1].ChannelID)

	// Raw is the line exactly as stored: Python's spacing survives untouched.
	assert.True(t, bytes.HasPrefix(messages[0].Raw, []byte(`{"type": 0, "content": "hello world"`)))
	assert.False(t, bytes.HasSuffix(messages[0].Raw, []byte("\n")))

	var view struct {
		Author struct {
			Username string `json:"username"`
		} `json:"author"`
	}
	require.NoError(t, messages[4].View(&view))
	assert.Equal(t, "Ünïcødé 名前", view.Author.Username, "ensure_ascii escapes decode back to the original")
}

func TestReadsAPythonWrittenZstdLogTransparently(t *testing.T) {
	plain, err := Load(fixture("sample.jsonl"))
	require.NoError(t, err)
	compressed, err := Load(fixture("sample.jsonl.zst"))
	require.NoError(t, err)
	assert.Equal(t, plain, compressed)
}

func TestReadsAcrossFrames(t *testing.T) {
	// A run plus a top-up writes two frames; readers see one stream.
	messages, err := Load(fixture("two_frames.jsonl.zst"))
	require.NoError(t, err)
	assert.Len(t, messages, 7)
}

func TestATornFinalFrameKeepsEverythingBeforeIt(t *testing.T) {
	messages, err := Load(fixture("truncated.jsonl.zst"))
	require.NoError(t, err, "a torn frame is a warning, not a failure")
	assert.GreaterOrEqual(t, len(messages), 4, "the complete first frame is always readable")
	assert.Less(t, len(messages), 7, "the tear really did cost something")
}

func TestJunkLinesAreSkippedNotFatal(t *testing.T) {
	messages, err := Load(fixture("junk.jsonl"))
	require.NoError(t, err)
	// Two good lines survive: a non-JSON line, a blank, a list, a dict without channel_id,
	// a dict with a non-integer id, and a torn final line are all dropped.
	assert.Len(t, messages, 2)
}

func TestScanReturnsCountAndHighWaterMarks(t *testing.T) {
	count, latest, err := Scan(fixture("sample.jsonl.zst"))
	require.NoError(t, err)
	assert.Equal(t, 7, count)
	messages, _ := Load(fixture("sample.jsonl"))
	assert.Equal(t, messages[5].ID, latest[general])
	assert.Equal(t, messages[6].ID, latest[random])
}

func TestDetectCompression(t *testing.T) {
	format, err := DetectCompression(fixture("sample.jsonl"))
	require.NoError(t, err)
	assert.Equal(t, FormatPlain, format)

	format, err = DetectCompression(fixture("sample.jsonl.zst"))
	require.NoError(t, err)
	assert.Equal(t, FormatZstd, format)

	dir := t.TempDir()
	for name, head := range map[string][]byte{
		"a.7z":  {0x37, 0x7a, 0xbc, 0xaf, 0x27, 0x1c},
		"a.gz":  {0x1f, 0x8b, 0x08, 0x00},
		"a.zip": []byte("PK\x03\x04junk"),
		"empty": {},
	} {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, head, 0o644))
		format, err := DetectCompression(path)
		require.NoError(t, err)
		if name == "empty" {
			assert.Equal(t, FormatPlain, format)
		} else {
			assert.NotEqual(t, FormatPlain, format, name)
			assert.NotEqual(t, FormatZstd, format, name)
		}
	}
}

func TestArchiveContainersAreRejectedWithAClearMessage(t *testing.T) {
	// The extension lies: 7-Zip wrote a .7z container under a .zstd name.
	path := filepath.Join(t.TempDir(), "log.jsonl.zstd")
	require.NoError(t, os.WriteFile(path, []byte{0x37, 0x7a, 0xbc, 0xaf, 0x27, 0x1c, 0, 0}, 0o644))
	_, err := Load(path)
	require.ErrorIs(t, err, ErrUnreadableArchive)
	assert.Contains(t, err.Error(), "7-Zip")
}

func TestEmptyAndAllJunkLogsReportNoMessages(t *testing.T) {
	path := filepath.Join(t.TempDir(), "empty.jsonl")
	require.NoError(t, os.WriteFile(path, nil, 0o644))
	_, _, err := Scan(path)
	require.ErrorIs(t, err, ErrNoMessages)
	_, err = Load(path)
	require.ErrorIs(t, err, ErrNoMessages)
}

func TestNumericIDsAreAcceptedLikePythonsInt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "n.jsonl")
	require.NoError(t, os.WriteFile(path, []byte(`{"id": 1234567890, "channel_id": 42}`+"\n"), 0o644))
	messages, err := Load(path)
	require.NoError(t, err)
	assert.Equal(t, snowflake.ID(1234567890), messages[0].ID)
	assert.Equal(t, "42", messages[0].ChannelID)
}

func TestIterStopsWhenTheCallbackAsks(t *testing.T) {
	seen := 0
	stop := fmt.Errorf("enough")
	err := Iter(fixture("sample.jsonl"), func(Message) error {
		seen++
		if seen == 3 {
			return stop
		}
		return nil
	})
	assert.ErrorIs(t, err, stop)
	assert.Equal(t, 3, seen)
}

func TestGroupAndLatest(t *testing.T) {
	messages, _ := Load(fixture("sample.jsonl"))
	groups := GroupByChannel(messages)
	assert.Len(t, groups, 2)
	assert.Len(t, groups[general], 4)
	assert.Len(t, groups[random], 3)
	latest := LatestByChannel(messages)
	assert.Equal(t, messages[6].ID, latest[random])
}

// --- writing -----------------------------------------------------------------------------

func line(i int, channel string) []byte {
	return []byte(fmt.Sprintf(`{"id":"%d","channel_id":"%s","content":"m%d"}`, 1_000_000_000_000_000_000+int64(i), channel, i))
}

func TestWriterOpensLazilyAndCreatesTheDirectory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "logs", "out.jsonl")
	w := NewWriter(path)
	assert.False(t, w.Opened())
	require.NoError(t, w.Close())
	_, err := os.Stat(filepath.Dir(path))
	assert.True(t, os.IsNotExist(err), "no directory for a run that wrote nothing")

	require.NoError(t, w.WriteLine(line(1, general)))
	assert.True(t, w.Opened())
	require.NoError(t, w.Close())
	messages, err := Load(path)
	require.NoError(t, err)
	assert.Len(t, messages, 1)
	assert.Equal(t, 1, w.Lines())
}

func TestPlainWriterAppends(t *testing.T) {
	path := filepath.Join(t.TempDir(), "out.jsonl")
	w := NewWriter(path)
	require.NoError(t, w.WriteLine(line(1, general)))
	require.NoError(t, w.Close())
	w = NewWriter(path)
	require.NoError(t, w.WriteLine(line(2, general)))
	require.NoError(t, w.Close())
	messages, err := Load(path)
	require.NoError(t, err)
	assert.Equal(t, []snowflake.ID{1_000_000_000_000_000_001, 1_000_000_000_000_000_002}, ids(messages))
}

func TestZstdWriterRoundTripsAndAppendsAsNewFrames(t *testing.T) {
	path := filepath.Join(t.TempDir(), "out.jsonl.zst")
	w := NewWriter(path)
	for i := 1; i <= 3; i++ {
		require.NoError(t, w.WriteLine(line(i, general)))
	}
	require.NoError(t, w.Close())
	format, _ := DetectCompression(path)
	assert.Equal(t, FormatZstd, format)

	// A second writer is a top-up: more frames on the same file.
	w = NewWriter(path)
	require.NoError(t, w.WriteLine(line(4, random)))
	require.NoError(t, w.Close())

	messages, err := Load(path)
	require.NoError(t, err)
	assert.Len(t, messages, 4)
	assert.Equal(t, `{"id":"1000000000000000004","channel_id":"100000000000000002","content":"m4"}`, string(messages[3].Raw))
}

func TestZstdWriterFlushesFramesAtTheCadence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "out.jsonl.zst")
	w := NewWriter(path)
	for i := 1; i <= FrameLines+5; i++ {
		require.NoError(t, w.WriteLine(line(i, general)))
	}
	// Do not Close: simulate a kill. Everything up to the last frame boundary must survive.
	require.NoError(t, w.file.Sync())
	messages, err := Load(path)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, len(messages), FrameLines, "a completed frame is durable without Close")
	require.NoError(t, w.Close())
	messages, err = Load(path)
	require.NoError(t, err)
	assert.Len(t, messages, FrameLines+5)
}

func TestEnsureTrailingNewlinePlain(t *testing.T) {
	path := filepath.Join(t.TempDir(), "torn.jsonl")
	torn := append(append([]byte{}, line(1, general)...), '\n')
	torn = append(torn, []byte(`{"id":"1000000000000000002","chan`)...)
	require.NoError(t, os.WriteFile(path, torn, 0o644))

	require.NoError(t, EnsureTrailingNewline(path))
	data, _ := os.ReadFile(path)
	assert.Equal(t, byte('\n'), data[len(data)-1])
	// Idempotent: a terminated file is left alone.
	require.NoError(t, EnsureTrailingNewline(path))
	again, _ := os.ReadFile(path)
	assert.Equal(t, data, again)

	// Appending now yields a clean second message rather than a glued one.
	w := NewWriter(path)
	require.NoError(t, w.WriteLine(line(3, general)))
	require.NoError(t, w.Close())
	messages, err := Load(path)
	require.NoError(t, err)
	assert.Equal(t, []snowflake.ID{1_000_000_000_000_000_001, 1_000_000_000_000_000_003}, ids(messages))

	empty := filepath.Join(t.TempDir(), "empty.jsonl")
	require.NoError(t, os.WriteFile(empty, nil, 0o644))
	require.NoError(t, EnsureTrailingNewline(empty))
	data, _ = os.ReadFile(empty)
	assert.Empty(t, data)
}

func TestEnsureTrailingNewlineZstdTruncatesATornFrameThenAppendsCleanly(t *testing.T) {
	// Build a log whose final frame is torn mid-line, the way a killed run leaves it.
	enc, _ := zstd.NewWriter(nil)
	whole := enc.EncodeAll(append(append([]byte{}, line(1, general)...), '\n'), nil)
	torn := enc.EncodeAll([]byte(`{"id":"1000000000000000002","chan`+"\n"), nil)
	path := filepath.Join(t.TempDir(), "torn.jsonl.zst")
	require.NoError(t, os.WriteFile(path, append(whole, torn[:len(torn)-6]...), 0o644))

	require.NoError(t, EnsureTrailingNewline(path))
	data, _ := os.ReadFile(path)
	assert.Equal(t, whole, data, "the torn frame is gone and the complete one already ends a line")

	w := NewWriter(path)
	require.NoError(t, w.WriteLine(line(3, general)))
	require.NoError(t, w.Close())

	messages, err := Load(path)
	require.NoError(t, err)
	assert.Equal(t, []snowflake.ID{1_000_000_000_000_000_001, 1_000_000_000_000_000_003}, ids(messages))
}

func TestEnsureTrailingNewlineZstdIsIdempotentOnACleanLog(t *testing.T) {
	// The top-up contract: a run that finds nothing new leaves the file byte-for-byte alone.
	for _, name := range []string{"sample.jsonl.zst", "two_frames.jsonl.zst"} {
		src, _ := os.ReadFile(fixture(name))
		path := filepath.Join(t.TempDir(), name)
		require.NoError(t, os.WriteFile(path, src, 0o644))
		require.NoError(t, EnsureTrailingNewline(path))
		after, _ := os.ReadFile(path)
		assert.Equal(t, src, after, name)
	}
}

func TestEnsureTrailingNewlineZstdRepairsThePythonTruncatedFixture(t *testing.T) {
	src, _ := os.ReadFile(fixture("truncated.jsonl.zst"))
	path := filepath.Join(t.TempDir(), "truncated.jsonl.zst")
	require.NoError(t, os.WriteFile(path, src, 0o644))
	require.NoError(t, EnsureTrailingNewline(path))

	w := NewWriter(path)
	require.NoError(t, w.WriteLine(line(9, general)))
	require.NoError(t, w.Close())
	messages, err := Load(path)
	require.NoError(t, err)
	assert.Len(t, messages, 5, "the four messages of the complete frame plus the appended one")
	assert.Equal(t, snowflake.ID(1_000_000_000_000_000_009), messages[4].ID)
}

func TestEnsureTrailingNewlineZstdAddsANewlineFrameWhenTheLastFrameEndsMidLine(t *testing.T) {
	// A complete frame that nonetheless ends without a newline (a foreign writer, say).
	enc, _ := zstd.NewWriter(nil)
	data := enc.EncodeAll(append(append([]byte{}, line(1, general)...), '\n'), nil)
	data = append(data, enc.EncodeAll([]byte(`{"id":"1000000000000000002","chan`), nil)...)
	path := filepath.Join(t.TempDir(), "midline.jsonl.zst")
	require.NoError(t, os.WriteFile(path, data, 0o644))

	require.NoError(t, EnsureTrailingNewline(path))
	repaired, _ := os.ReadFile(path)
	assert.Greater(t, len(repaired), len(data), "a newline frame was appended")
	require.NoError(t, EnsureTrailingNewline(path))
	again, _ := os.ReadFile(path)
	assert.Equal(t, repaired, again, "and only once")

	w := NewWriter(path)
	require.NoError(t, w.WriteLine(line(3, general)))
	require.NoError(t, w.Close())
	messages, err := Load(path)
	require.NoError(t, err)
	assert.Equal(t, []snowflake.ID{1_000_000_000_000_000_001, 1_000_000_000_000_000_003}, ids(messages))
}

func TestFrameBoundsWalksSkippableAndChecksummedFrames(t *testing.T) {
	enc, _ := zstd.NewWriter(nil, zstd.WithEncoderCRC(true))
	a := enc.EncodeAll([]byte("a\n"), nil)
	skippable := []byte{0x50, 0x2a, 0x4d, 0x18, 3, 0, 0, 0, 'x', 'y', 'z'}
	b := enc.EncodeAll([]byte("b\n"), nil)
	data := append(append(append([]byte{}, a...), skippable...), b...)

	lastStart, end, err := frameBounds(bytes.NewReader(data), int64(len(data)))
	require.NoError(t, err)
	assert.Equal(t, int64(len(data)), end)
	assert.Equal(t, int64(len(a)+len(skippable)), lastStart)

	// Tear the last frame: the boundary steps back to the end of the skippable frame.
	cut := data[:len(data)-3]
	_, end, err = frameBounds(bytes.NewReader(cut), int64(len(cut)))
	require.NoError(t, err)
	assert.Equal(t, int64(len(a)+len(skippable)), end)
}

func TestWriterRecordsTheFirstFailureAndDiscardsTheRest(t *testing.T) {
	// A directory where the file should be makes the open fail.
	dir := t.TempDir()
	path := filepath.Join(dir, "log.jsonl")
	require.NoError(t, os.Mkdir(path, 0o755))
	w := NewWriter(path)
	err := w.WriteLine(line(1, general))
	require.Error(t, err)
	assert.Error(t, w.Err())
	assert.Error(t, w.WriteLine(line(2, general)))
	require.NoError(t, w.Close())
}

func TestRawBytesSurviveAWriteReadCycleExactly(t *testing.T) {
	// The whole point of json.RawMessage end to end: what the API sent is what is stored.
	original := []byte(`{"id":"1000000000000000009","channel_id":"1","content":"a\u00e9\ud83d\ude00 \"q\"","n":1.50,"big":12345678901234567890}`)
	path := filepath.Join(t.TempDir(), "raw.jsonl.zst")
	w := NewWriter(path)
	require.NoError(t, w.WriteLine(original))
	require.NoError(t, w.Close())
	messages, err := Load(path)
	require.NoError(t, err)
	assert.Equal(t, original, messages[0].Raw)
	assert.True(t, json.Valid(messages[0].Raw))
}
