// Package logfile reads and writes the JSONL message logs every tool in dmr shares.
//
// A log is one Discord message object per line, exactly as the API returned it. Plain
// `.jsonl` and zstd-compressed `.jsonl.zst` are both first-class: readers sniff the magic
// bytes rather than trusting the extension, and writers pick the format from the name they
// are given. Every reader funnels through Iter, which is what makes the tolerances below -
// junk lines skipped, a torn final frame kept up to the tear - apply to all of them.
package logfile

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/klauspost/compress/zstd"

	"github.com/12932/discord_message_retriever/internal/snowflake"
)

// Message is one usable line of a log: the raw bytes plus the two fields every consumer
// keys on. Raw is the line exactly as stored, without its newline, so a tool that copies
// messages from one log to another cannot change them on the way.
type Message struct {
	Raw       []byte
	ID        snowflake.ID
	ChannelID string
}

// View decodes the message into v. Convenience for tools that need more than the keys.
func (m Message) View(v any) error { return json.Unmarshal(m.Raw, v) }

// Compression formats recognised by magic bytes. Only zstd is readable; the rest are named
// so the user gets "this is a 7-Zip archive" instead of a wall of JSON errors.
const (
	FormatPlain = ""
	FormatZstd  = "zstd"
	Format7Zip  = "7-Zip"
	FormatGzip  = "gzip"
	FormatZip   = "zip"
)

var magics = []struct {
	prefix []byte
	name   string
}{
	{[]byte{0x28, 0xb5, 0x2f, 0xfd}, FormatZstd},
	{[]byte{0x37, 0x7a, 0xbc, 0xaf}, Format7Zip},
	{[]byte{0x1f, 0x8b}, FormatGzip},
	{[]byte("PK\x03\x04"), FormatZip},
}

// DetectCompression names the archive format path is in, or FormatPlain if it looks like
// text. An empty file is plain.
func DetectCompression(path string) (string, error) {
	fh, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer fh.Close()
	head := make([]byte, 4)
	n, err := io.ReadFull(fh, head)
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
		return "", err
	}
	return detect(head[:n]), nil
}

func detect(head []byte) string {
	for _, m := range magics {
		if bytes.HasPrefix(head, m.prefix) {
			return m.name
		}
	}
	return FormatPlain
}

// IsCompressedPath reports whether a log *name* asks for zstd. Used when choosing how to
// write; readers sniff bytes instead.
func IsCompressedPath(path string) bool {
	return strings.EqualFold(filepath.Ext(path), ".zst")
}

// ErrUnreadableArchive is returned for 7-Zip, gzip and zip files, which are archive
// containers rather than the raw zstd frames these tools read and write.
var ErrUnreadableArchive = errors.New("not plain JSONL or raw zstd")

// ErrTruncated is reported (via the skipped-line warning path, not as a failure) when a
// zstd log ends in a torn frame. Everything before the tear is still yielded.
var ErrTruncated = errors.New("log ends in a truncated zstd frame")

// Open returns a reader over the decompressed bytes of path, whatever its format.
func Open(path string) (io.ReadCloser, error) {
	fh, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	head := make([]byte, 4)
	n, err := io.ReadFull(fh, head)
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
		fh.Close()
		return nil, err
	}
	if _, err := fh.Seek(0, io.SeekStart); err != nil {
		fh.Close()
		return nil, err
	}
	switch detect(head[:n]) {
	case FormatPlain:
		return fh, nil
	case FormatZstd:
		dec, err := zstd.NewReader(fh, zstd.WithDecoderConcurrency(1))
		if err != nil {
			fh.Close()
			return nil, err
		}
		return &zstdReadCloser{Decoder: dec, file: fh}, nil
	default:
		format := detect(head[:n])
		fh.Close()
		return nil, fmt.Errorf("%s looks like a %s archive, %w; extract it to a .jsonl or .jsonl.zst file first", path, format, ErrUnreadableArchive)
	}
}

type zstdReadCloser struct {
	*zstd.Decoder
	file *os.File
}

func (z *zstdReadCloser) Close() error {
	z.Decoder.Close()
	return z.file.Close()
}

// Iter streams the usable messages in path to fn, stopping early if fn returns an error.
//
// A yielded message is guaranteed to be a JSON object whose "id" parses as an integer and
// which carries a "channel_id": every consumer sorts or keys on those, and one malformed
// line must cost that line, not the run. Junk lines are skipped with a warning for the
// first three and a count at the end - a log whose final line was cut off by an interrupted
// run is still perfectly usable, and dropping that one line is the right recovery. A zstd
// log torn mid-frame is treated the same way: what decoded is kept.
func Iter(path string, fn func(Message) error) error {
	rc, err := Open(path)
	if err != nil {
		return err
	}
	defer rc.Close()

	reader := bufio.NewReaderSize(rc, 1<<20)
	skipped := 0
	lineNumber := 0
	var readErr error
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			lineNumber++
			line = bytes.TrimSpace(line)
			if len(line) > 0 {
				msg, ok := parseLine(line)
				if !ok {
					skipped++
					if skipped <= 3 {
						slog.Warn("Skipping unparseable line", "line", lineNumber, "path", path)
					}
				} else if err := fn(msg); err != nil {
					return err
				}
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				readErr = err
			}
			break
		}
	}

	if readErr != nil {
		// A torn zstd frame surfaces here, after everything before it has been yielded.
		slog.Warn("Log ends in a damaged compressed frame; kept everything before it", "path", path, "error", readErr)
	}
	if skipped > 0 {
		slog.Warn(fmt.Sprintf("Skipped %d line(s) that were not usable Discord messages", skipped), "path", path)
	}
	return nil
}

// keys is the minimal projection Iter validates. Both fields accept a string or a number,
// because the Python reader did `int(message["id"])` on whatever was there.
type keys struct {
	ID        *flexible `json:"id"`
	ChannelID *flexible `json:"channel_id"`
}

// flexible is a JSON string or number, kept as its text.
type flexible string

func (f *flexible) UnmarshalJSON(data []byte) error {
	if len(data) > 0 && data[0] == '"' {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		*f = flexible(s)
		return nil
	}
	if bytes.Equal(data, []byte("null")) {
		return nil
	}
	*f = flexible(data)
	return nil
}

func parseLine(line []byte) (Message, bool) {
	if line[0] != '{' {
		return Message{}, false
	}
	var k keys
	if err := json.Unmarshal(line, &k); err != nil || k.ChannelID == nil || k.ID == nil {
		return Message{}, false
	}
	id, err := snowflake.Parse(string(*k.ID))
	if err != nil {
		return Message{}, false
	}
	raw := make([]byte, len(line))
	copy(raw, line)
	return Message{Raw: raw, ID: id, ChannelID: string(*k.ChannelID)}, true
}

// ErrNoMessages is returned by Scan and Load when a log holds nothing usable.
var ErrNoMessages = errors.New("no usable messages found")

// Scan returns the message count and each channel's highest logged id from one streaming
// pass. All a top-up needs from its log is each channel's high-water mark; materialising a
// 1 GB file to learn a handful of integers is what this replaces.
func Scan(path string) (int, map[string]snowflake.ID, error) {
	count := 0
	latest := map[string]snowflake.ID{}
	err := Iter(path, func(m Message) error {
		count++
		if m.ID > latest[m.ChannelID] {
			latest[m.ChannelID] = m.ID
		}
		return nil
	})
	if err != nil {
		return 0, nil, err
	}
	if count == 0 {
		return 0, nil, fmt.Errorf("%w in %s", ErrNoMessages, path)
	}
	return count, latest, nil
}

// Load materialises every usable message. For tools that genuinely need the whole log in
// hand, like the differ; anything that only needs a summary should Scan instead.
func Load(path string) ([]Message, error) {
	var messages []Message
	err := Iter(path, func(m Message) error {
		messages = append(messages, m)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(messages) == 0 {
		return nil, fmt.Errorf("%w in %s", ErrNoMessages, path)
	}
	return messages, nil
}

// GroupByChannel maps channel id -> message id -> message, newest-wins on duplicates.
func GroupByChannel(messages []Message) map[string]map[snowflake.ID]Message {
	channels := map[string]map[snowflake.ID]Message{}
	for _, m := range messages {
		byID, ok := channels[m.ChannelID]
		if !ok {
			byID = map[snowflake.ID]Message{}
			channels[m.ChannelID] = byID
		}
		byID[m.ID] = m
	}
	return channels
}

// LatestByChannel maps channel id -> highest message id in messages.
func LatestByChannel(messages []Message) map[string]snowflake.ID {
	latest := map[string]snowflake.ID{}
	for _, m := range messages {
		if m.ID > latest[m.ChannelID] {
			latest[m.ChannelID] = m.ID
		}
	}
	return latest
}

// EnsureTrailingNewline terminates path's final line if an interrupted writer left it
// unfinished, so that appending cannot glue the first new message onto the fragment.
//
// On a plain file that is one byte of lookback. On a zstd file a torn final frame is cut
// away first - a decoder that meets a torn frame mid-stream cannot resynchronise, so
// anything appended after it would be unreadable - and then, if the last complete frame does
// not end a line, a tiny frame holding just "\n" is appended: a torn final line becomes one
// skipped junk line, exactly the plain-file recovery. Idempotent in both formats, so a
// top-up that finds nothing new leaves the file byte-for-byte unchanged.
func EnsureTrailingNewline(path string) error {
	format, err := DetectCompression(path)
	if err != nil {
		return err
	}
	switch format {
	case FormatPlain:
		fh, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			return err
		}
		defer fh.Close()
		size, err := fh.Seek(0, io.SeekEnd)
		if err != nil {
			return err
		}
		if size == 0 {
			return nil
		}
		last := make([]byte, 1)
		if _, err := fh.ReadAt(last, size-1); err != nil {
			return err
		}
		if last[0] != '\n' {
			_, err = fh.Write([]byte{'\n'})
		}
		return err
	case FormatZstd:
		_, err := repairZstdTail(path)
		return err
	default:
		return fmt.Errorf("%s looks like a %s archive, %w", path, format, ErrUnreadableArchive)
	}
}

// compressFrame returns payload as one complete zstd frame.
func compressFrame(payload []byte) ([]byte, error) {
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
	if err != nil {
		return nil, err
	}
	return enc.EncodeAll(payload, nil), nil
}

// Writer appends lines to a log, opening the file on the first line actually written so a
// run that produces nothing leaves neither a file nor an empty directory behind.
//
// For a `.zst` name it writes zstd frames, closing one and starting the next every
// FrameLines lines or FrameBytes bytes. That bounds what a crash can lose to one frame's
// worth - plain text loses at most one line on a kill; buffered compression would lose the
// whole unflushed stream - at a compression cost too small to measure at this cadence.
// Appending to an existing zstd log is just more frames, which readers take in their stride.
//
// Safe for concurrent use; the retriever feeds it from one goroutine anyway.
type Writer struct {
	path     string
	compress bool

	mu         sync.Mutex
	file       *os.File
	enc        *zstd.Encoder
	frameLines int
	frameBytes int
	lines      int
	failed     error
}

// Frame cadence for compressed logs. 1,000 messages is a few hundred KiB of JSON, so the
// worst-case loss on a hard kill is small and the ratio penalty is negligible.
const (
	FrameLines = 1000
	FrameBytes = 4 << 20
)

// NewWriter prepares a writer for path, choosing zstd when the name ends in .zst. Nothing is
// opened until the first WriteLine.
func NewWriter(path string) *Writer {
	return &Writer{path: path, compress: IsCompressedPath(path)}
}

// NewWriterFormat prepares a writer with the format decided by the caller - what a top-up
// appending to an existing log needs, since it must follow the file's bytes, not its name.
func NewWriterFormat(path string, compress bool) *Writer {
	return &Writer{path: path, compress: compress}
}

// IsCompressedFile reports whether an existing log is zstd, by its bytes. A missing or empty
// file is plain.
func IsCompressedFile(path string) bool {
	format, err := DetectCompression(path)
	return err == nil && format == FormatZstd
}

// Path is the file this writer appends to.
func (w *Writer) Path() string { return w.path }

// Opened reports whether anything has been written (and so whether the file exists
// because of this writer).
func (w *Writer) Opened() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file != nil
}

// Lines is how many lines have been written.
func (w *Writer) Lines() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.lines
}

// Err is the first write failure, if any. After one, later writes are discarded rather
// than retried: the caller checks this at the end and reports the run as incomplete.
func (w *Writer) Err() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.failed
}

// WriteLine appends one line (a newline is added). Line must not contain a newline.
func (w *Writer) WriteLine(line []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.failed != nil {
		return w.failed
	}
	if err := w.open(); err != nil {
		return w.fail(err)
	}
	var sink io.Writer = w.file
	if w.enc != nil {
		sink = w.enc
	}
	if _, err := sink.Write(line); err != nil {
		return w.fail(err)
	}
	if _, err := sink.Write([]byte{'\n'}); err != nil {
		return w.fail(err)
	}
	w.lines++
	if w.enc != nil {
		w.frameLines++
		w.frameBytes += len(line) + 1
		if w.frameLines >= FrameLines || w.frameBytes >= FrameBytes {
			if err := w.endFrame(); err != nil {
				return w.fail(err)
			}
		}
	}
	return nil
}

func (w *Writer) open() error {
	if w.file != nil {
		return nil
	}
	if parent := filepath.Dir(w.path); parent != "" && parent != "." {
		if err := os.MkdirAll(parent, 0o755); err != nil {
			return err
		}
	}
	fh, err := os.OpenFile(w.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	w.file = fh
	if w.compress {
		enc, err := zstd.NewWriter(fh, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderConcurrency(1))
		if err != nil {
			fh.Close()
			w.file = nil
			return err
		}
		w.enc = enc
	}
	return nil
}

// endFrame closes the current zstd frame and starts a fresh one on the same file.
func (w *Writer) endFrame() error {
	if err := w.enc.Close(); err != nil {
		return err
	}
	w.enc.Reset(w.file)
	w.frameLines = 0
	w.frameBytes = 0
	return nil
}

func (w *Writer) fail(err error) error {
	slog.Error("Write failed, discarding further output", "path", w.path, "error", err)
	w.failed = err
	return err
}

// Close finishes the last frame and closes the file. Safe to call when nothing was written.
func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil
	}
	var first error
	if w.enc != nil && w.failed == nil {
		if err := w.enc.Close(); err != nil {
			first = err
		}
	}
	if err := w.file.Close(); err != nil && first == nil {
		first = err
	}
	w.file = nil
	w.enc = nil
	return first
}
