// Package emotes saves the custom emotes and stickers the messages refer to.
//
// A message that is nothing but `<:forsenScoots:1053336389900582952>` is unreadable without
// the image, so the assets are collected alongside the messages. Everything is found in the
// messages themselves - the inline markup and each message's reactions and stickers - rather
// than from the guild emoji endpoint, which costs no rate-limited requests and works on a
// log from a guild you have since left.
//
// This is deliberately simpler than the attachment store. These CDN links carry no signature
// and never expire, so there is no rescue file, no deadline and no two-stage spool; and an
// emote id is already a unique, permanent identity, so there is no content addressing and
// no index - the id in the filename is the key.
package emotes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/12932/discord_message_retriever/internal/discord"
	"github.com/12932/discord_message_retriever/internal/fsutil"
	"github.com/12932/discord_message_retriever/internal/logfile"
	"github.com/12932/discord_message_retriever/internal/snowflake"
	"github.com/12932/discord_message_retriever/internal/ui"
)

// Where the bytes live.
const (
	EmojiCDN   = "https://cdn.discordapp.com/emojis"
	StickerCDN = "https://cdn.discordapp.com/stickers"
	// GIF stickers are the one kind cdn.discordapp.com does not carry.
	StickerMedia = "https://media.discordapp.net/stickers"
)

// Default directories, flat, shared with the standalone Rust downloader's layout.
const (
	DefaultEmoteDir   = "emotes"
	DefaultStickerDir = "stickers"
)

// DefaultWorkers is bounded by sockets rather than cores: this waits on the network, never
// on a CPU. 32 is the width the Rust reference settled on; past that Discord's CDN starts
// dropping connections, so raising it costs files rather than saving time.
const DefaultWorkers = 32

// DefaultInflight bounds queued-plus-running jobs so Submit applies backpressure.
const DefaultInflight = 4 * DefaultWorkers

// DrainEvery is how often a large Submit tallies what has come back, so the bar moves.
const DrainEvery = 32

// MaxAssetBytes is a sanity ceiling against a redirect landing somewhere unexpected. Discord
// caps emoji at 256 KB and stickers at 512 KB, so this should never fire.
const MaxAssetBytes = 8 * 1024 * 1024

// Discord's sticker format_type enum.
const (
	StickerPNG    = 1
	StickerAPNG   = 2
	StickerLottie = 3
	StickerGIF    = 4
)

// Status is one job's outcome.
type Status string

const (
	StatusOK Status = "ok"
	// StatusExists: already on disk from an earlier run, found by id rather than by filename.
	StatusExists Status = "skipped-exists"
	// StatusUnavailable: every candidate answered 404 or 415. The emote was deleted, or this
	// server never had that format. Not a failure - a re-run produces the identical answer.
	StatusUnavailable Status = "unavailable"
	// StatusUnknownFormat: a sticker format_type this code does not know. Reported, not guessed.
	StatusUnknownFormat Status = "unknown-format"
	// StatusFailed: a transport error, a 5xx, or a write that would not go through. The only
	// status a re-run can clear, and so the only one that fails the run.
	StatusFailed Status = "failed"
)

// AllStatuses, in summary order.
var AllStatuses = []Status{StatusOK, StatusExists, StatusUnavailable, StatusUnknownFormat, StatusFailed}

// Kind separates emotes from stickers, which have their own directory and CDN paths.
type Kind string

const (
	KindEmote   Kind = "emote"
	KindSticker Kind = "sticker"
)

// Job is one asset to fetch. Its JSON shape is what the .failed.jsonl files hold.
type Job struct {
	Kind       Kind   `json:"kind"`
	AssetID    string `json:"asset_id"`
	Name       string `json:"name"`
	Animated   bool   `json:"animated"`
	FormatType int    `json:"format_type"`
}

// Key identifies a job: the seen map keys on (kind, id), not id alone.
type Key struct {
	Kind Kind
	ID   string
}

// Key is the job's identity.
func (j Job) Key() Key { return Key{j.Kind, j.AssetID} }

// EmoteJob builds a job for a custom emoji.
func EmoteJob(assetID, name string, animated bool) Job {
	return Job{Kind: KindEmote, AssetID: assetID, Name: name, Animated: animated}
}

// StickerJob builds a job for a sticker.
func StickerJob(assetID, name string, formatType int) Job {
	return Job{Kind: KindSticker, AssetID: assetID, Name: name, FormatType: formatType}
}

// Settings is everything a worker needs.
type Settings struct {
	MaxBytes int64
}

// DefaultSettings is what production uses.
func DefaultSettings() Settings { return Settings{MaxBytes: MaxAssetBytes} }

// --- naming ---------------------------------------------------------------------------------

// illegalNameChars are the characters the reference implementation replaces, and only those.
// Filenames here have to match the Rust downloader byte for byte so the two tools can share a
// directory, which makes this list a specification rather than a preference.
const illegalNameChars = "\\/?:<>|*#\""

// SanitiseName is a filesystem-safe form of name, matching the reference implementation.
//
// Mapped one for one, so the result is exactly as long as the name: no squeezing runs of
// separators, no truncation, no collision suffix - the id in the filename already makes every
// name unique. Unicode and spaces survive untouched. On Windows trailing spaces and dots are
// additionally replaced, because that platform cannot open such names.
func SanitiseName(name string) string {
	mapped := strings.Map(func(r rune) rune {
		if strings.ContainsRune(illegalNameChars, r) || (r < 0xA0 && unicode.IsControl(r)) {
			return '_'
		}
		return r
	}, name)
	return fsutil.PlatformSafeName(mapped)
}

// AssetFilename is `{sanitised name}_{id}{ext}` - the reference layout, byte for byte.
func AssetFilename(job Job, ext string) string {
	return SanitiseName(job.Name) + "_" + job.AssetID + ext
}

// --- where the bytes live -------------------------------------------------------------------

// Candidate is one (extension, url) to try.
type Candidate struct {
	Ext string
	URL string
}

// EmoteCandidates are the URLs to try in order for one custom emoji.
//
// WebP must come before PNG for animated emotes: Discord answers 415 for some animated GIFs
// while happily serving an animated WebP of the same emote. Asking for the PNG first would
// succeed, raise nothing, and silently store a single frame. PNG stays last so an emote with
// neither animated form is still saved. No `size` parameter anywhere: omitting it is what
// makes the CDN hand over the stored original.
func EmoteCandidates(assetID string, animated bool) []Candidate {
	if !animated {
		return []Candidate{{".png", EmojiCDN + "/" + assetID + ".png"}}
	}
	return []Candidate{
		{".gif", EmojiCDN + "/" + assetID + ".gif"},
		{".webp", EmojiCDN + "/" + assetID + ".webp?animated=true"},
		{".png", EmojiCDN + "/" + assetID + ".png"},
	}
}

// StickerCandidates are the URLs for one sticker, decided by format_type alone.
//
// Switching on the declared format rather than probing is not an optimisation. An APNG
// sticker also serves valid Lottie JSON from its .json URL, so a probe that tried .json first
// would store a vector animation for a raster sticker and never notice. An unknown format
// returns nil, which the worker reports rather than guessing at.
func StickerCandidates(assetID string, formatType int) []Candidate {
	switch formatType {
	case StickerPNG, StickerAPNG:
		// Both plain PNG and APNG stickers live at .png; an APNG is a real animation.
		return []Candidate{{".png", StickerCDN + "/" + assetID + ".png"}}
	case StickerLottie:
		// Vector animations served as Bodymovin JSON, stored raw.
		return []Candidate{{".json", StickerCDN + "/" + assetID + ".json"}}
	case StickerGIF:
		// The CDN 404s these; media.discordapp.net is where they actually live, downscaled
		// to 128px by default while Discord stores them at 320, so the size is asked for
		// first and the bare URL kept as a fallback. The CDN trails in case it ever carries them.
		return []Candidate{
			{".gif", StickerMedia + "/" + assetID + ".gif?size=320"},
			{".gif", StickerMedia + "/" + assetID + ".gif"},
			{".gif", StickerCDN + "/" + assetID + ".gif"},
		}
	}
	return nil
}

// CandidatesFor is every URL to try for job, in order. Empty means "do not guess".
func CandidatesFor(job Job) []Candidate {
	if job.Kind == KindEmote {
		return EmoteCandidates(job.AssetID, job.Animated)
	}
	return StickerCandidates(job.AssetID, job.FormatType)
}

// --- discovery --------------------------------------------------------------------------------

// emotePattern is bounded on every axis, which is what makes it safe over a hundred thousand
// arbitrary content strings: a fixed character class capped at 64, an id capped at 25 digits,
// and no alternation to backtrack through.
var emotePattern = regexp.MustCompile(`<(a?):([A-Za-z0-9_~]{1,64}):(\d{15,25})>`)

// MergeJobs folds jobs into a map keyed (kind, id), with animated evidence winning.
//
// Animated is a one-way merge for a reason. An inline `<a:` marker is unambiguous, but a
// reaction's `animated` key is present only when true, so its absence means "not stated"
// rather than "static". Letting a later static-looking sighting overwrite a positive one
// would flatten an animation to a single frame.
func MergeJobs(jobs []Job, into map[Key]Job) map[Key]Job {
	if into == nil {
		into = map[Key]Job{}
	}
	for _, job := range jobs {
		key := job.Key()
		existing, ok := into[key]
		if !ok {
			into[key] = job
		} else if job.Animated && !existing.Animated {
			existing.Animated = true
			into[key] = existing
		}
	}
	return into
}

type assetsView struct {
	Content   string `json:"content"`
	Reactions []struct {
		Emoji struct {
			ID       *string `json:"id"`
			Name     *string `json:"name"`
			Animated bool    `json:"animated"`
		} `json:"emoji"`
	} `json:"reactions"`
	StickerItems []stickerView `json:"sticker_items"`
	Stickers     []stickerView `json:"stickers"`
}

type stickerView struct {
	ID         *string `json:"id"`
	Name       *string `json:"name"`
	FormatType int     `json:"format_type"`
}

// CollectJobs is every emote and sticker on a message, deduped by id, in first-seen order.
//
// Emotes come from the inline markup in the content and from the emoji on each reaction;
// skipping reactions would lose about a quarter of the distinct ids in a real log. Stickers
// come from `sticker_items` and from the legacy `stickers` array, which routinely carry the
// same sticker on one message.
func CollectJobs(raw json.RawMessage) []Job {
	var v assetsView
	if json.Unmarshal(raw, &v) != nil {
		return nil
	}
	merged := map[Key]Job{}
	var order []Key
	add := func(job Job) {
		if _, seen := merged[job.Key()]; !seen {
			order = append(order, job.Key())
		}
		MergeJobs([]Job{job}, merged)
	}

	for _, m := range emotePattern.FindAllStringSubmatch(v.Content, -1) {
		add(EmoteJob(m[3], m[2], m[1] == "a"))
	}
	for _, r := range v.Reactions {
		if r.Emoji.ID == nil || *r.Emoji.ID == "" {
			// A unicode emoji: `id` is null and `name` holds the character itself.
			continue
		}
		name := ""
		if r.Emoji.Name != nil {
			name = *r.Emoji.Name
		}
		add(EmoteJob(*r.Emoji.ID, name, r.Emoji.Animated))
	}
	for _, list := range [][]stickerView{v.StickerItems, v.Stickers} {
		for _, s := range list {
			if s.ID == nil || *s.ID == "" {
				continue
			}
			name := ""
			if s.Name != nil {
				name = *s.Name
			}
			// FormatType defaults to 0, which no candidate table matches, so an entry
			// without a declared format is reported rather than guessed at.
			add(StickerJob(*s.ID, name, s.FormatType))
		}
	}

	out := make([]Job, 0, len(order))
	for _, k := range order {
		out = append(out, merged[k])
	}
	return out
}

// --- fetching -------------------------------------------------------------------------------

// NoSuchFormat are the statuses that are answers about which formats exist: 404, there is no
// file of that type; 415, there is a file but it will not be served as that type. Everything
// else says nothing about formats and must not be read as one.
var NoSuchFormat = map[int]bool{404: true, 415: true}

// Fetcher gets bytes from the CDN. Returns (body, 0, nil) when served, (nil, status, nil)
// when the format is absent, and an error for anything else - a timeout or a 5xx says nothing
// about formats, so treating it as "try the next candidate" would store a WebP for an emote
// whose GIF was merely briefly unavailable.
type Fetcher interface {
	Fetch(ctx context.Context, url string, maxBytes int64) ([]byte, int, error)
}

// ErrTooLarge is returned when a body exceeds the cap.
var ErrTooLarge = errors.New("larger than the size cap")

// HTTPFetcher fetches over plain net/http: the CDN is unauthenticated and needs no disguise.
type HTTPFetcher struct {
	Client *http.Client
}

// NewHTTPFetcher builds a fetcher with the CDN timeouts and a connection pool sized for the
// worker count - one client shared by every worker, since for a 20 KB emote the TLS
// handshake is the whole cost.
func NewHTTPFetcher(workers int) *HTTPFetcher {
	transport := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
		ResponseHeaderTimeout: 30 * time.Second,
		MaxConnsPerHost:       workers,
		MaxIdleConnsPerHost:   workers,
		IdleConnTimeout:       60 * time.Second,
	}
	return &HTTPFetcher{Client: &http.Client{Transport: transport, Timeout: 2 * time.Minute}}
}

// Fetch implements Fetcher.
func (f *HTTPFetcher) Fetch(ctx context.Context, url string, maxBytes int64) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, 0, err
	}
	resp, err := f.Client.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	if NoSuchFormat[resp.StatusCode] {
		return nil, resp.StatusCode, nil
	}
	if resp.StatusCode >= 400 {
		return nil, 0, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return nil, 0, err
	}
	if int64(len(body)) > maxBytes {
		return nil, 0, fmt.Errorf("%w (%d bytes)", ErrTooLarge, maxBytes)
	}
	return body, 0, nil
}

// WriteBytes writes raw to destination atomically: staged as `.part` and renamed, so a final
// name never holds a torso - the skip check trusts any file it finds, so a truncated one would
// be believed forever. Replace rather than link-or-fail: here the name is a function of the id
// and two concurrent runs would write identical bytes anyway.
func WriteBytes(raw []byte, destination string) error {
	if parent := filepath.Dir(destination); parent != "" && parent != "." {
		if err := os.MkdirAll(parent, 0o755); err != nil {
			return err
		}
	}
	partial := fmt.Sprintf("%s.%d.part", destination, os.Getpid())
	if err := os.WriteFile(partial, raw, 0o644); err != nil {
		os.Remove(partial)
		return err
	}
	if err := os.Rename(partial, destination); err != nil {
		os.Remove(partial)
		return err
	}
	return nil
}

// Result is what one job produced.
type Result struct {
	Job    Job
	Status Status
	Detail string
	Path   string
}

// DownloadAsset fetches one emote or sticker into outdir. It never fails: every outcome comes
// back as a status for the caller to tally. Candidates are tried in order and the first one
// served wins.
func DownloadAsset(ctx context.Context, job Job, outdir string, settings Settings, fetcher Fetcher) Result {
	candidates := CandidatesFor(job)
	if len(candidates) == 0 {
		return Result{Job: job, Status: StatusUnknownFormat, Detail: fmt.Sprintf("format_type %d", job.FormatType)}
	}
	var refused []string
	for _, c := range candidates {
		raw, code, err := fetcher.Fetch(ctx, c.URL, settings.MaxBytes)
		if err != nil {
			return Result{Job: job, Status: StatusFailed, Detail: err.Error()}
		}
		if raw == nil {
			refused = append(refused, fmt.Sprintf("%d for %s", code, c.Ext))
			continue
		}
		destination := filepath.Join(outdir, AssetFilename(job, c.Ext))
		if err := WriteBytes(raw, destination); err != nil {
			return Result{Job: job, Status: StatusFailed, Detail: err.Error()}
		}
		return Result{Job: job, Status: StatusOK, Path: destination}
	}
	// Every format refused. The emote was deleted from Discord, or this server never had it.
	return Result{Job: job, Status: StatusUnavailable, Detail: strings.Join(refused, ", ")}
}

// --- what is already on disk ----------------------------------------------------------------

// AssetDirectory knows which asset ids a directory already holds, from exactly one scan.
//
// Keyed on the id alone, never on `{name}_{id}`: emotes get renamed upstream, and the
// reference implementation - which keys on the pair - has duplicate files to show for it.
// That also subsumes probing each candidate extension: an animated emote saved as .webp last
// run is found without knowing which extensions were ever tried.
type AssetDirectory struct {
	Path string
	once sync.Once
	byID map[string]string
}

// NewAssetDirectory prepares a lazy scan of path.
func NewAssetDirectory(path string) *AssetDirectory { return &AssetDirectory{Path: path} }

// Holds returns the filename already storing assetID, if any.
func (d *AssetDirectory) Holds(assetID string) (string, bool) {
	d.once.Do(d.scan)
	name, ok := d.byID[assetID]
	return name, ok
}

func (d *AssetDirectory) scan() {
	d.byID = map[string]string{}
	entries, err := os.ReadDir(d.Path) // an absent directory holds nothing
	if err != nil {
		return
	}
	for _, e := range entries {
		name := e.Name()
		if strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".part") {
			continue
		}
		stem := strings.TrimSuffix(name, filepath.Ext(name))
		// The last segment is the id: an emote genuinely named `foo_123` with id 456 is
		// stored as `foo_123_456.png`.
		id := stem[strings.LastIndex(stem, "_")+1:]
		if snowflake.IsDigits(id) {
			d.byID[id] = name
		}
	}
	if len(d.byID) > 0 {
		slog.Info(fmt.Sprintf("%d already stored in %s", len(d.byID), d.Path))
	}
}

// --- the pool -------------------------------------------------------------------------------

// Pool fetches emotes and stickers on worker goroutines as the walk produces them.
//
// Workers are started lazily so a run that meets no emotes spawns nothing and creates no
// directory. Everything touching the terminal, the log or the failures file happens on the
// caller's goroutine in Drain; workers do bookkeeping only.
type Pool struct {
	dirs      map[Kind]string
	scans     map[Kind]*AssetDirectory
	settings  Settings
	workers   int
	inflight  int
	fetcher   Fetcher
	ctx       context.Context
	cancel    context.CancelFunc
	startOnce sync.Once
	jobs      chan Job
	results   chan Result
	slots     chan struct{}
	pending   atomic.Int64
	wg        sync.WaitGroup
	closed    bool
	aborted   atomic.Bool

	seen     map[Key]bool
	failures map[Kind]*os.File
	failed   int

	// Counts tallies outcomes by status. Submitted is how many jobs reached the workers;
	// Seen counts distinct assets an earlier run already stored; Repeats counts occurrences
	// of an id this run had already handled.
	Counts    map[Status]int
	Submitted int
	Seen      int
	Repeats   int

	bar        *ui.Bar
	barAdvance bool
	barText    bool
}

// NewPool builds a pool over the two directories. A nil fetcher means plain HTTP.
func NewPool(emoteDir, stickerDir string, settings Settings, workers, maxInflight int, fetcher Fetcher) *Pool {
	if workers <= 0 {
		workers = DefaultWorkers
	}
	if maxInflight <= 0 {
		maxInflight = DefaultInflight
	}
	if fetcher == nil {
		fetcher = NewHTTPFetcher(workers)
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &Pool{
		dirs:     map[Kind]string{KindEmote: filepath.Clean(emoteDir), KindSticker: filepath.Clean(stickerDir)},
		scans:    map[Kind]*AssetDirectory{},
		settings: settings,
		workers:  workers,
		inflight: maxInflight,
		fetcher:  fetcher,
		ctx:      ctx,
		cancel:   cancel,
		results:  make(chan Result, maxInflight),
		slots:    make(chan struct{}, maxInflight),
		seen:     map[Key]bool{},
		failures: map[Kind]*os.File{},
		Counts:   map[Status]int{},
		barText:  true,
	}
	for kind, dir := range p.dirs {
		p.scans[kind] = NewAssetDirectory(dir)
	}
	return p
}

// Submit hands a message's emotes and stickers to the pool, blocking only if saturated.
func (p *Pool) Submit(jobs []Job) {
	if len(jobs) == 0 {
		return
	}
	p.Drain()
	for i, job := range jobs {
		if p.aborted.Load() {
			return
		}
		// The walk calls this once per message and drains again per page, so this only
		// bites the standalone tool, which hands over every asset at once.
		if i > 0 && i%DrainEvery == 0 {
			p.Drain()
		}
		p.submitOne(job)
	}
}

// Abort stops the pool taking or waiting for work: Submit returns at once, Finish stops
// waiting, in-flight fetches are cancelled and their outcomes dropped rather than recorded as
// failures. Safe to call from another goroutine, which is what an interrupt handler is. The
// tail is simply lost, and the next run picks it up - these URLs never expire.
func (p *Pool) Abort() {
	p.aborted.Store(true)
	p.cancel()
}

func (p *Pool) submitOne(job Job) {
	key := job.Key()
	if p.seen[key] {
		// The overwhelmingly common case, so it has to cost one map lookup and nothing
		// else. Deliberately not tallied: counting every occurrence would bury the real
		// numbers under a six-figure "skipped".
		p.Repeats++
		return
	}
	p.seen[key] = true

	if existing, ok := p.scans[job.Kind].Holds(job.AssetID); ok {
		p.Seen++
		p.tally(Result{Job: job, Status: StatusExists, Path: existing})
		return
	}
	if p.closed {
		return
	}
	p.start()
	// Wait for a slot, tallying results while waiting: a slot is only released after its
	// result is buffered, so the caller must keep the buffer moving or it would wait forever.
	for acquired := false; !acquired; {
		select {
		case p.slots <- struct{}{}:
			acquired = true
		case res := <-p.results:
			p.pending.Add(-1)
			p.tally(res)
		}
	}
	p.pending.Add(1)
	p.Submitted++
	p.jobs <- job
}

func (p *Pool) start() {
	p.startOnce.Do(func() {
		for _, dir := range p.dirs {
			_ = os.MkdirAll(dir, 0o755)
		}
		p.jobs = make(chan Job, p.inflight)
		for range p.workers {
			p.wg.Add(1)
			go p.worker(p.jobs)
		}
		slog.Info(fmt.Sprintf("Downloading emotes into %s and stickers into %s using %d download worker(s)", p.dirs[KindEmote], p.dirs[KindSticker], p.workers))
	})
}

// worker runs on a pool goroutine. Bookkeeping only - no logging, no bar, no file I/O beyond
// the asset itself.
func (p *Pool) worker(jobs <-chan Job) {
	defer p.wg.Done()
	for job := range jobs {
		res := DownloadAsset(p.ctx, job, p.dirs[job.Kind], p.settings, p.fetcher)
		// Result first, slot second: outstanding work never exceeds the slot count, so the
		// results buffer (sized to it) can never block a worker.
		p.results <- res
		<-p.slots
	}
}

// Drain tallies everything the pool has returned since the last call. Never blocks.
func (p *Pool) Drain() {
	for {
		select {
		case res := <-p.results:
			p.pending.Add(-1)
			p.tally(res)
		default:
			return
		}
	}
}

func (p *Pool) tally(res Result) {
	if res.Status == StatusFailed && p.aborted.Load() {
		// A fetch cut short by Abort says nothing about the asset.
		return
	}
	p.Counts[res.Status]++
	switch res.Status {
	case StatusFailed:
		p.recordFailure(res.Job, res.Detail)
		slog.Warn(fmt.Sprintf("%s %s (%s): %s", res.Job.Kind, res.Job.Name, res.Job.AssetID, res.Detail))
	case StatusUnknownFormat:
		p.recordFailure(res.Job, res.Detail)
		slog.Warn(fmt.Sprintf("Sticker %s (%s) has unknown %s; not guessing a URL for it", res.Job.Name, res.Job.AssetID, res.Detail))
	}
	if p.bar != nil {
		if p.barAdvance {
			p.bar.Add(1)
		}
		if p.barText {
			total := 0
			for _, n := range p.Counts {
				total += n
			}
			p.bar.SetText(fmt.Sprintf("emo: %d fetched, %d in flight", total, p.pending.Load()))
		}
	}
}

type failureRecord struct {
	Job
	Error string `json:"error"`
}

func (p *Pool) recordFailure(job Job, detail string) {
	p.failed++
	path := p.FailuresPath(job.Kind)
	fh, ok := p.failures[job.Kind]
	if !ok {
		var err error
		fh, err = os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			slog.Error(fmt.Sprintf("Could not write %s: %v", path, err))
			return
		}
		p.failures[job.Kind] = fh
	}
	line, _ := json.Marshal(failureRecord{Job: job, Error: detail})
	if _, err := fh.Write(append(line, '\n')); err != nil {
		slog.Error(fmt.Sprintf("Could not write %s: %v", path, err))
	}
}

// FailuresPath is where failures of one kind are recorded: `<dir>.failed.jsonl`.
func (p *Pool) FailuresPath(kind Kind) string { return p.dirs[kind] + ".failed.jsonl" }

// ReportTo shows progress on bar until ReportTo(nil, ...) is called. `text` is what lets this
// share a walk with the attachment pool: a bar has one text slot, and when both pools run the
// attachment pool wins because it is the one racing a clock.
func (p *Pool) ReportTo(bar *ui.Bar, advance, text bool) {
	p.bar, p.barAdvance, p.barText = bar, advance, text
	if bar == nil {
		p.barAdvance, p.barText = false, true
	}
}

// Finish waits for everything already submitted. Only the tail, bounded by the in-flight
// limit, so seconds rather than hours.
func (p *Pool) Finish(progress *ui.Progress) {
	p.Drain()
	remaining := p.pending.Load()
	if remaining == 0 {
		return
	}
	if p.bar == nil && progress != nil {
		bar := progress.Bar(remaining, "Emote downloads")
		p.ReportTo(bar, true, true)
		defer func() {
			bar.Done()
			p.ReportTo(nil, false, true)
		}()
	}
	for p.pending.Load() > 0 && !p.aborted.Load() {
		select {
		case res := <-p.results:
			p.pending.Add(-1)
			p.tally(res)
		case <-p.ctx.Done():
			return
		}
	}
}

// Close shuts the pool down and closes what it was appending to. Idempotent. Drains first,
// so anything that landed while the caller was winding down is tallied.
func (p *Pool) Close() {
	p.closed = true
	p.Drain()
	p.cancel()
	if p.jobs != nil {
		close(p.jobs)
		p.wg.Wait()
		p.Drain()
	}
	for _, fh := range p.failures {
		fh.Close()
	}
	p.failures = map[Kind]*os.File{}
	if p.failed > 0 {
		slog.Error(fmt.Sprintf("%d emote/sticker download(s) failed", p.failed))
	}
}

// Summarise renders the counts on one line, in a stable order. Every status is listed, so a
// new one cannot silently disappear from the summary.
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

// ScanLogForAssets is every distinct emote and sticker in the log at path, animated evidence
// merged, in first-seen order.
//
// A whole pass before anything is fetched is what makes bulk downloading correct: deciding
// animated-ness on the first sighting would flatten an emote whose first appearance happened
// to be a reaction that omitted the flag.
func ScanLogForAssets(path string, progress *ui.Progress) ([]Job, error) {
	if progress == nil {
		progress = &ui.Progress{}
	}
	bar := progress.Bar(0, "Scanning log")
	defer bar.Done()
	merged := map[Key]Job{}
	var order []Key
	messages := 0
	err := logfile.Iter(path, func(m logfile.Message) error {
		messages++
		bar.Add(1)
		for _, job := range CollectJobs(m.Raw) {
			if _, seen := merged[job.Key()]; !seen {
				order = append(order, job.Key())
			}
			MergeJobs([]Job{job}, merged)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slog.Info(fmt.Sprintf("%d message(s) refer to %d distinct emote(s) and sticker(s)", messages, len(merged)))
	jobs := make([]Job, 0, len(order))
	for _, k := range order {
		jobs = append(jobs, merged[k])
	}
	return jobs, nil
}

// SortedKeys is a stable ordering of a job map for reporting.
func SortedKeys(m map[Key]Job) []Key {
	keys := make([]Key, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Kind != keys[j].Kind {
			return keys[i].Kind < keys[j].Kind
		}
		return keys[i].ID < keys[j].ID
	})
	return keys
}

// MessagePipeline adapts a Pool to the retrieve.Pipeline interface.
type MessagePipeline struct{ Pool *Pool }

// Submit implements retrieve.Pipeline.
func (mp MessagePipeline) Submit(m discord.Message) { mp.Pool.Submit(CollectJobs(m.Raw)) }

// Drain implements retrieve.Pipeline.
func (mp MessagePipeline) Drain() { mp.Pool.Drain() }

// ReportTo implements the optional bar-sharing interface retrieve looks for.
func (mp MessagePipeline) ReportTo(bar *ui.Bar, advance, text bool) {
	mp.Pool.ReportTo(bar, advance, text)
}
