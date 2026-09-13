// Package attachments saves what was posted, compressed hard enough to be worth keeping.
//
// Storage is content-addressed and deduplicated: a file lands at `attachments/blobs/ab/abcd….avif`,
// named by the SHA256 of the bytes that were downloaded, so the same image posted by five
// people is stored and encoded once. An append-only index beside the store records which
// attachment id maps to which digest, and is the one sidecar in the project that is a source
// of truth rather than an optimisation.
//
// Downloading is urgent - Discord's CDN links are signed and expire about a day after they
// are issued - and compressing is not, so the work is split into two decoupled stages: a
// download pool that spends URLs while messages are still being fetched and spools raw bytes
// to local disk, and a compress sweep that can run whenever convenient.
package attachments

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gabriel-vasile/mimetype"

	"github.com/12932/discord_message_retriever/internal/snowflake"
)

// Encoder defaults. Squoosh's "effort" slider counts the other way from libavif's `speed`:
// effort 8 is speed 2. Quality maps straight through. Validated by eye on squoosh.app, so
// they are the defaults rather than something to tune for throughput.
const (
	DefaultQuality = 40
	DefaultSpeed   = 2
)

// DefaultMaxBytes caps what is held in memory to be decoded, so one absurd upload cannot
// dominate a run. Videos are exempt: they are never downloaded whole.
const DefaultMaxBytes int64 = 50 * 1024 * 1024

// Download retry policy: for absorbing a sub-second hiccup, not for waiting out an outage.
var (
	DownloadMaxAttempts = 3
	DownloadRetryBase   = time.Second
	DownloadRetryCap    = 8 * time.Second
)

// DefaultDownloadWorkers is a socket count rather than a core count: eight concurrent fetches
// drain far faster than the rate-limited message walk produces work, which is what keeps the
// walk from ever waiting on this pool.
const DefaultDownloadWorkers = 8

// DefaultDownloadInflight bounds running-plus-queued downloads before Submit blocks the walk.
// The bound exists for the pathological case - a stalled CDN under a fast walk - where an
// unbounded queue would quietly accumulate jobs whose signed URLs are ageing.
const DefaultDownloadInflight = 4 * DefaultDownloadWorkers

// DownloadAbandonGrace is how long an abandoned run waits for downloads already in flight.
// The rescue file is written before this wait begins, so giving up on them loses nothing.
var DownloadAbandonGrace = 10 * time.Second

// FFmpegTimeout: reading a frame means range-requesting a small prefix of the file, so
// anything slower than this is a stall, not real work.
const FFmpegTimeout = 120 * time.Second

// StalePartialAge is how old a staging file must be before it is assumed abandoned.
const StalePartialAge = time.Hour

// DefaultDir is the one store for everything, across every run and every guild.
const DefaultDir = "attachments"

// BlobDir is where blobs live under the store, one level down so the store can hold its own
// subdirectories without them being mistaken for attachments.
const BlobDir = "blobs"

// Discord leaves content_type null on a fair number of older uploads, so the extension decides
// when the type says nothing.
var (
	imageExtensions = set(".apng", ".avif", ".bmp", ".gif", ".heic", ".heif", ".jfif", ".jpeg", ".jpg", ".png", ".tif", ".tiff", ".webp")
	videoExtensions = set(".3gp", ".avi", ".flv", ".m4v", ".mkv", ".mov", ".mp4", ".mpeg", ".mpg", ".qt", ".webm", ".wmv")
	// Content types that carry no information, so the extension decides instead.
	genericContentTypes = set("", "application/octet-stream", "binary/octet-stream")
)

func set(items ...string) map[string]bool {
	m := make(map[string]bool, len(items))
	for _, i := range items {
		m[i] = true
	}
	return m
}

// Status is one job's outcome.
type Status string

const (
	StatusOK Status = "ok"
	// StatusDownloaded: raw bytes safely on local disk, awaiting the compress stage. Once a
	// job reaches this state its expiring URL no longer matters.
	StatusDownloaded Status = "downloaded"
	// StatusOriginal: an image that would not convert, stored as-is instead.
	StatusOriginal Status = "kept-original"
	// StatusDeduped: downloaded, hashed, and found to be bytes the store already holds. The
	// URL was spent, but the encode and the write were not.
	StatusDeduped  Status = "duplicate"
	StatusExists   Status = "skipped-exists"
	StatusTooLarge Status = "skipped-too-large"
	StatusNoFFmpeg Status = "skipped-no-ffmpeg"
	StatusFailed   Status = "failed"
	// statusCancelled is internal: a queued job the pool abandoned before starting it. Its
	// URL is unspent and already in the rescue file, so it is never tallied.
	statusCancelled Status = "cancelled"
)

// AllStatuses, in summary order.
var AllStatuses = []Status{StatusOK, StatusDownloaded, StatusOriginal, StatusDeduped, StatusExists, StatusTooLarge, StatusNoFFmpeg, StatusFailed}

// RefStatuses are the outcomes that put something in the store worth recording. The two skips
// are absent on purpose: raising --attachment-max-bytes, or installing ffmpeg, and re-running
// must still fetch what those passed over. StatusDeduped must be here - it is the only thing
// that re-records an entry lost to a crash.
var RefStatuses = map[Status]bool{StatusOK: true, StatusDownloaded: true, StatusOriginal: true, StatusDeduped: true}

// Settings is everything a worker needs.
type Settings struct {
	Quality  int
	Speed    int
	MaxBytes int64
	Workers  int
	// MaxThreads is encoder threads per encode. One thread each keeps N workers off each
	// other's cores.
	MaxThreads int
	HaveFFmpeg bool
}

// DefaultSettings are the shipped defaults, with ffmpeg probed.
func DefaultSettings() Settings {
	return Settings{Quality: DefaultQuality, Speed: DefaultSpeed, MaxBytes: DefaultMaxBytes, MaxThreads: 1, HaveFFmpeg: FFmpegAvailable()}
}

// Kind is what an attachment is for the purposes of storage.
type Kind string

const (
	KindImage Kind = "image"
	KindVideo Kind = "video"
	KindOther Kind = "other"
)

// Classify sorts an attachment into image, video or other. Trusts content_type when it says
// something useful and falls back to the filename extension when it does not, so a .mov with a
// null content_type is still recognised as video instead of being downloaded whole.
func Classify(contentType, filename string) Kind {
	ct := strings.TrimSpace(strings.SplitN(strings.ToLower(contentType), ";", 2)[0])
	if !genericContentTypes[ct] {
		switch {
		case strings.HasPrefix(ct, "image/"):
			return KindImage
		case strings.HasPrefix(ct, "video/"):
			return KindVideo
		}
		return KindOther
	}
	ext := strings.ToLower(filepath.Ext(filename))
	switch {
	case imageExtensions[ext]:
		return KindImage
	case videoExtensions[ext]:
		return KindVideo
	}
	return KindOther
}

// Job is one attachment to fetch. Its JSON shape is what the .failed.jsonl and .rescue.jsonl
// files hold, so the field order and names match the Python tool's.
type Job struct {
	MessageID    string `json:"message_id"`
	AttachmentID string `json:"attachment_id"`
	ChannelID    string `json:"channel_id"`
	URL          string `json:"url"`
	Filename     string `json:"filename"`
	Size         int64  `json:"size"`
	Kind         Kind   `json:"kind"`
}

type attachmentsView struct {
	ID          *string `json:"id"`
	ChannelID   *string `json:"channel_id"`
	Attachments []struct {
		ID          *string `json:"id"`
		URL         *string `json:"url"`
		Filename    *string `json:"filename"`
		Size        *int64  `json:"size"`
		ContentType *string `json:"content_type"`
	} `json:"attachments"`
}

// CollectJobs builds one job per attachment on a message. Nil when there are none.
func CollectJobs(raw json.RawMessage) []Job {
	var v attachmentsView
	if json.Unmarshal(raw, &v) != nil || v.ID == nil || *v.ID == "" {
		return nil
	}
	var jobs []Job
	for _, a := range v.Attachments {
		if a.URL == nil || *a.URL == "" || a.ID == nil || *a.ID == "" {
			continue
		}
		job := Job{MessageID: *v.ID, AttachmentID: *a.ID, URL: *a.URL}
		if v.ChannelID != nil {
			job.ChannelID = *v.ChannelID
		}
		if a.Filename != nil {
			job.Filename = *a.Filename
		}
		if a.Size != nil {
			job.Size = *a.Size
		}
		ct := ""
		if a.ContentType != nil {
			ct = *a.ContentType
		}
		job.Kind = Classify(ct, job.Filename)
		jobs = append(jobs, job)
	}
	return jobs
}

var attachmentURLChannel = regexp.MustCompile(`/attachments/(\d+)/\d+/`)

// ChannelIDFromURL is the channel id embedded in a Discord CDN attachment URL, or "". The path
// never expires - only the signature in the query string does - so this still works on a URL
// whose signature is long dead. It exists for jobs saved before CollectJobs recorded channel_id.
func ChannelIDFromURL(url string) string {
	if m := attachmentURLChannel.FindStringSubmatch(url); m != nil {
		return m[1]
	}
	return ""
}

// MessageFetcher returns a live copy of a message, or nil if it cannot be read any more.
type MessageFetcher func(channelID, messageID string) json.RawMessage

// RefreshJobURL asks Discord for a live copy of the job's message and pulls a freshly signed
// URL from it. Returns false if the attachment cannot be recovered this way - the message was
// deleted, the channel is no longer readable, or the attachment is gone from the message.
func RefreshJobURL(job Job, fetch MessageFetcher) (Job, bool) {
	name := job.Filename
	if name == "" {
		name = "unnamed"
	}
	tag := fmt.Sprintf("Attachment %s (%s)", job.AttachmentID, name)
	channelID := job.ChannelID
	if channelID == "" {
		channelID = ChannelIDFromURL(job.URL)
	}
	if channelID == "" {
		slog.Warn(tag + ": no channel id on the job or embedded in its URL - cannot ask Discord to refresh it")
		return job, false
	}
	raw := fetch(channelID, job.MessageID)
	if raw == nil {
		slog.Info(fmt.Sprintf("%s: message %s could not be refetched - deleted, or the channel is no longer readable", tag, job.MessageID))
		return job, false
	}
	var v attachmentsView
	_ = json.Unmarshal(raw, &v)
	for _, a := range v.Attachments {
		if a.ID != nil && *a.ID == job.AttachmentID {
			if a.URL == nil || *a.URL == "" {
				slog.Warn(fmt.Sprintf("%s: message %s refetched fine but its own attachment record has no url", tag, job.MessageID))
				return job, false
			}
			job.ChannelID = channelID
			job.URL = *a.URL
			return job, true
		}
	}
	slog.Info(fmt.Sprintf("%s: message %s refetched fine, but no longer carries this attachment (likely edited)", tag, job.MessageID))
	return job, false
}

// VerbatimExtension is a safe extension for a file saved as-is, defaulting to .bin. Extensions
// are attacker-controlled; anything odd becomes .bin rather than being trusted into a filename.
func VerbatimExtension(filename string) string {
	ext := strings.ToLower(filepath.Ext(filename))
	if len(ext) > 1 && len(ext) <= 10 && isAlnum(ext[1:]) {
		return ext
	}
	return ".bin"
}

func isAlnum(s string) bool {
	for _, r := range s {
		if !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9')) {
			return false
		}
	}
	return s != ""
}

// --- store layout ---------------------------------------------------------------------------

// SpoolDir is where downloaded-but-not-yet-compressed bytes wait, beside the store.
func SpoolDir(outdir string) string { return filepath.Clean(outdir) + "_to_be_compressed" }

// SpoolPath is where bytes hashing to digest wait for compression. Named by the digest and
// nothing else: the name has to be a pure function of the content or duplicates miss each other.
func SpoolPath(digest, outdir string) string { return filepath.Join(SpoolDir(outdir), digest) }

// SpooledFiles is every spool entry awaiting compression, as full paths, sorted by name.
func SpooledFiles(outdir string) []string {
	entries, err := os.ReadDir(SpoolDir(outdir))
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range entries {
		name := e.Name()
		if strings.HasSuffix(name, ".part") || strings.HasPrefix(name, ".") || e.IsDir() {
			continue
		}
		out = append(out, filepath.Join(SpoolDir(outdir), name))
	}
	sort.Strings(out)
	return out
}

// DigestOf is the SHA256 hex digest that identifies raw in the store. Always of the bytes that
// were downloaded, never of the AVIF they become.
func DigestOf(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// BlobDirOf is where content-addressed blobs live under outdir.
func BlobDirOf(outdir string) string { return filepath.Join(outdir, BlobDir) }

// BlobPath is where the blob for digest lives, sharded by its first two hex characters: 256
// directories of a few thousand entries each, rather than one directory with millions.
func BlobPath(digest, ext, outdir string) string {
	return filepath.Join(BlobDirOf(outdir), digest[:2], digest+ext)
}

// ResolveBlob is the stored blob for digest, if it is in the store. Exactly two candidates: the
// encoded `.avif`, or the original kept under its own suffix - which is why an index entry
// holds the *source* extension rather than the stored one.
func ResolveBlob(digest, sourceExt, outdir string) (string, bool) {
	for _, ext := range []string{".avif", sourceExt} {
		candidate := BlobPath(digest, ext, outdir)
		if _, err := os.Stat(candidate); err == nil {
			return candidate, true
		}
	}
	return "", false
}

// IndexPath is where the id -> digest map lives, beside the store it describes.
func IndexPath(outdir string) string { return filepath.Clean(outdir) + ".index.jsonl" }

// RescuePath is where unfetched jobs are saved when a run cannot finish its downloads.
func RescuePath(outdir string) string { return filepath.Clean(outdir) + ".rescue.jsonl" }

// FailuresPath is where download failures are recorded as they happen.
func FailuresPath(outdir string) string { return filepath.Clean(outdir) + ".failed.jsonl" }

// sniffedExtensions overrides the sniffer's default suffix where the Python tool's Pillow-based
// names differed, so kept-originals land under the same names either tool would choose.
var sniffedExtensions = map[string]string{
	"image/jpeg":  ".jpg",
	"image/tiff":  ".tif",
	"image/x-tga": ".tga",
}

// SniffExtension is the extension a kept-original of raw should carry, decided purely by the
// bytes. Two stages have to agree on it - the download stage records it, the compress stage
// has only the bytes - so there is deliberately no filename fallback. Bytes that are not a
// recognisable image become `.bin`, which is honest.
func SniffExtension(raw []byte) string {
	m := mimetype.Detect(raw)
	for cur := m; cur != nil; cur = cur.Parent() {
		if strings.HasPrefix(cur.String(), "image/") {
			if ext, ok := sniffedExtensions[cur.String()]; ok {
				return ext
			}
			if ext := cur.Extension(); ext != "" {
				return ext
			}
		}
	}
	return ".bin"
}

// --- atomic writes --------------------------------------------------------------------------

var partialCounter atomic.Uint64

// uniquePartial is the staging name a write to destination goes through, unique to this writer.
// Content addressing makes the final name a pure function of the bytes, so two writers holding
// the same bytes agree on it - which is the entire point, and precisely why the staging name
// must not be a function of it too.
func uniquePartial(destination string) string {
	var random [4]byte
	_, _ = rand.Read(random[:])
	return fmt.Sprintf("%s.%d.%d.%s.part", destination, os.Getpid(), partialCounter.Add(1), hex.EncodeToString(random[:]))
}

// Commit publishes partial as destination unless something already holds that name. Returns
// true if this call created the blob, false if an equal one was already there.
//
// A hardlink either creates the name atomically or fails because it exists, so "first writer
// wins, everyone else observes a duplicate" needs no lock and works across threads and across
// concurrent runs alike. Filesystems without hardlinks fall back to a replace, which is
// harmless here because identical content makes the overwrite a no-op in effect. The partial
// is removed either way.
func Commit(partial, destination string) (bool, error) {
	defer os.Remove(partial)
	if parent := filepath.Dir(destination); parent != "" {
		if err := os.MkdirAll(parent, 0o755); err != nil {
			return false, err
		}
	}
	err := os.Link(partial, destination)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, os.ErrExist) {
		return false, nil
	}
	// No hardlink support (exFAT, some network mounts, FAT on Windows).
	if err := os.Rename(partial, destination); err != nil {
		return false, err
	}
	return true, nil
}

// WriteBytes writes raw to destination atomically. Returns true if this call created the file,
// false if an equal one already existed.
func WriteBytes(raw []byte, destination string) (bool, error) {
	if parent := filepath.Dir(destination); parent != "" {
		if err := os.MkdirAll(parent, 0o755); err != nil {
			return false, err
		}
	}
	partial := uniquePartial(destination)
	if err := os.WriteFile(partial, raw, 0o644); err != nil {
		os.Remove(partial)
		return false, err
	}
	return Commit(partial, destination)
}

// --- the index ------------------------------------------------------------------------------

// IndexRecord is one line of the index, as read. Stored records carry a digest; legacy records
// name a pre-content-addressing file instead.
type IndexRecord struct {
	MessageID    string `json:"message_id"`
	AttachmentID string `json:"attachment_id"`
	SHA256       string `json:"sha256,omitempty"`
	SourceExt    string `json:"source_ext,omitempty"`
	Bytes        *int64 `json:"bytes,omitempty"`
	Legacy       bool   `json:"legacy,omitempty"`
	StoredAs     string `json:"stored_as,omitempty"`
}

// StoredRecord is the index entry for a content-addressed attachment, in the Python field order.
type StoredRecord struct {
	MessageID    string `json:"message_id"`
	AttachmentID string `json:"attachment_id"`
	SHA256       string `json:"sha256"`
	SourceExt    string `json:"source_ext"`
	Bytes        int64  `json:"bytes"`
}

// LegacyRecord is the index entry for a pre-content-addressing file left where it was.
type LegacyRecord struct {
	MessageID    string `json:"message_id"`
	AttachmentID string `json:"attachment_id"`
	Legacy       bool   `json:"legacy"`
	StoredAs     string `json:"stored_as"`
}

// Index knows which attachments are already stored.
//
// Entries are appended *after* the bytes are committed, never before, so a crash leaves a blob
// nobody claims - detectable, bytes intact - rather than a claim with no blob, which resume
// would trust forever. It is authoritative for attribution but only advisory for resume: a
// missing entry costs a re-download and a re-hash, which the duplicate check then recognises.
//
// Keyed on attachment id alone - a snowflake, so globally unique. Held as a sorted slice of
// int64 rather than a set of strings, which at a few million attachments is the difference
// between tens of megabytes and half a gigabyte.
type Index struct {
	Path   string
	keys   []int64
	added  map[int64]bool
	handle *os.File
	mu     sync.Mutex
}

// LoadIndex reads the index for outdir, tolerating damage: a line that will not parse is
// skipped rather than fatal, since the last line of an interrupted run may be torn.
func LoadIndex(outdir string) *Index {
	idx := &Index{Path: IndexPath(outdir), added: map[int64]bool{}}
	data, err := os.ReadFile(idx.Path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			slog.Warn(fmt.Sprintf("Ignoring unreadable %s (%v); nothing will be skipped", idx.Path, err))
		}
		return idx
	}
	skipped := 0
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var rec struct {
			AttachmentID json.RawMessage `json:"attachment_id"`
		}
		if json.Unmarshal([]byte(line), &rec) != nil {
			skipped++
			continue
		}
		id, ok := parseFlexibleID(rec.AttachmentID)
		if !ok {
			skipped++
			continue
		}
		idx.keys = append(idx.keys, id)
	}
	if skipped > 0 {
		slog.Warn(fmt.Sprintf("Skipped %d unusable line(s) in %s", skipped, idx.Path))
	}
	sort.Slice(idx.keys, func(i, j int) bool { return idx.keys[i] < idx.keys[j] })
	return idx
}

func parseFlexibleID(raw json.RawMessage) (int64, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	text := string(raw)
	if raw[0] == '"' {
		var s string
		if json.Unmarshal(raw, &s) != nil {
			return 0, false
		}
		text = s
	}
	id, err := snowflake.Parse(text)
	if err != nil {
		return 0, false
	}
	return int64(id), true
}

// Contains reports whether attachmentID is recorded.
func (x *Index) Contains(attachmentID string) bool {
	id, err := snowflake.Parse(attachmentID)
	if err != nil {
		return false
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.added[int64(id)] {
		return true
	}
	i := sort.Search(len(x.keys), func(i int) bool { return x.keys[i] >= int64(id) })
	return i < len(x.keys) && x.keys[i] == int64(id)
}

// Len is how many attachments are recorded.
func (x *Index) Len() int {
	x.mu.Lock()
	defer x.mu.Unlock()
	return len(x.keys) + len(x.added)
}

// Append records one attachment, flushed immediately. Opened lazily so a run that stores
// nothing leaves no index behind, and written as one short line under O_APPEND so concurrent
// runs sharing a store cannot tear each other's lines. record is a StoredRecord or LegacyRecord.
func (x *Index) Append(record any) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.handle == nil {
		if parent := filepath.Dir(x.Path); parent != "" && parent != "." {
			if err := os.MkdirAll(parent, 0o755); err != nil {
				return err
			}
		}
		fh, err := os.OpenFile(x.Path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		x.handle = fh
	}
	line, err := json.Marshal(record)
	if err != nil {
		return err
	}
	if _, err := x.handle.Write(append(line, '\n')); err != nil {
		return err
	}
	var probe struct {
		AttachmentID string `json:"attachment_id"`
	}
	if json.Unmarshal(line, &probe) == nil {
		if id, err := snowflake.Parse(probe.AttachmentID); err == nil {
			x.added[int64(id)] = true
		}
	}
	return nil
}

// Close closes the handle. Idempotent.
func (x *Index) Close() {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.handle != nil {
		x.handle.Close()
		x.handle = nil
	}
}

// IterIndex streams every usable index record for outdir, in file order.
func IterIndex(outdir string, fn func(IndexRecord)) {
	data, err := os.ReadFile(IndexPath(outdir))
	if err != nil {
		return
	}
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var rec IndexRecord
		if json.Unmarshal([]byte(line), &rec) != nil || rec.AttachmentID == "" {
			continue
		}
		fn(rec)
	}
}

// Summarise renders the counts on one line, in a stable order.
func Summarise(counts map[Status]int) string {
	var parts []string
	for _, status := range AllStatuses {
		if n := counts[status]; n > 0 {
			parts = append(parts, fmt.Sprintf("%s=%d", status, n))
		}
	}
	if len(parts) == 0 {
		return "nothing to do"
	}
	return strings.Join(parts, ", ")
}
