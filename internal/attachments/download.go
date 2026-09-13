package attachments

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/12932/discord_message_retriever/internal/discord"
	"github.com/12932/discord_message_retriever/internal/ui"
)

// ErrTooLarge is returned by a Downloader when the body runs past the cap.
var ErrTooLarge = errors.New("exceeded the size cap while streaming")

// Downloader fetches one URL into memory, refusing to buffer more than maxBytes (ErrTooLarge).
// A single attempt: retries live in downloadWithRetry, so a fake can stay simple.
type Downloader interface {
	Download(ctx context.Context, url string, maxBytes int64) ([]byte, error)
}

// HTTPDownloader fetches from the CDN over plain net/http. Attachments are fetched straight
// from the CDN, where the `hm` HMAC in the query string is the credential; no Discord token is
// involved.
type HTTPDownloader struct{ Client *http.Client }

// NewHTTPDownloader builds a downloader with the CDN timeouts.
func NewHTTPDownloader() *HTTPDownloader {
	transport := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
		ResponseHeaderTimeout: 30 * time.Second,
		IdleConnTimeout:       60 * time.Second,
	}
	return &HTTPDownloader{Client: &http.Client{Transport: transport, Timeout: 10 * time.Minute}}
}

// transportError marks a failure worth retrying, as opposed to an HTTP error status.
type transportError struct{ err error }

func (e *transportError) Error() string { return e.err.Error() }
func (e *transportError) Unwrap() error { return e.err }

// Download implements Downloader.
func (d *HTTPDownloader) Download(ctx context.Context, url string, maxBytes int64) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := d.Client.Do(req)
	if err != nil {
		return nil, &transportError{err}
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		// A dead or invalid signed URL, most often. Not retried here: hitting the same URL
		// again cannot fix that, only a freshly signed one can.
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return nil, &transportError{err}
	}
	if int64(len(body)) > maxBytes {
		return nil, ErrTooLarge
	}
	return body, nil
}

// downloadWithRetry gives a transport-level failure a few short retries before giving up.
func downloadWithRetry(ctx context.Context, d Downloader, url string, maxBytes int64) ([]byte, error) {
	for attempt := 1; ; attempt++ {
		raw, err := d.Download(ctx, url, maxBytes)
		if err == nil {
			return raw, nil
		}
		var transient *transportError
		if !errors.As(err, &transient) || attempt == DownloadMaxAttempts || ctx.Err() != nil {
			return nil, err
		}
		delay := min(DownloadRetryBase<<(attempt-1), DownloadRetryCap)
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// FrameExtractor turns a video into one PNG frame.
type FrameExtractor interface {
	// FirstFramePNG reads the first frame from source (a URL) or, when stdin is non-nil,
	// from those bytes.
	FirstFramePNG(ctx context.Context, source string, stdin []byte) ([]byte, error)
}

// FFmpeg shells out to ffmpeg. Handing it the URL directly is the whole reason videos never
// get downloaded: it range-requests only as much of the file as it needs to decode the first
// frame, so a 300 MB upload costs a few MB of transfer.
type FFmpeg struct{}

// FFmpegAvailable reports whether an ffmpeg binary is on PATH. Videos are skipped, not
// failed, without it.
func FFmpegAvailable() bool {
	_, err := exec.LookPath("ffmpeg")
	return err == nil
}

// FirstFramePNG implements FrameExtractor.
func (FFmpeg) FirstFramePNG(ctx context.Context, source string, stdin []byte) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, FFmpegTimeout)
	defer cancel()
	var args []string
	if stdin == nil {
		args = []string{"-nostdin", "-loglevel", "error", "-i", source}
	} else {
		args = []string{"-loglevel", "error", "-i", "pipe:0"}
	}
	args = append(args, "-frames:v", "1", "-f", "image2pipe", "-vcodec", "png", "pipe:1")
	cmd := exec.CommandContext(ctx, "ffmpeg", args...)
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err != nil || stdout.Len() == 0 {
		lines := strings.Split(strings.TrimSpace(stderr.String()), "\n")
		detail := strings.TrimSpace(lines[len(lines)-1])
		if detail == "" {
			if err != nil {
				detail = err.Error()
			} else {
				detail = "ffmpeg produced no frame"
			}
		}
		return nil, errors.New(detail)
	}
	return stdout.Bytes(), nil
}

// Deps are the outward-facing pieces of the download stage, injectable for tests.
type Deps struct {
	Downloader   Downloader
	Frames       FrameExtractor
	FetchMessage MessageFetcher // optional: refresh an expired URL once
}

func (d Deps) withDefaults() Deps {
	if d.Downloader == nil {
		d.Downloader = NewHTTPDownloader()
	}
	if d.Frames == nil {
		d.Frames = FFmpeg{}
	}
	return d
}

// Result is what one download job produced. Record is the index entry to append, or nil.
type Result struct {
	Job    Job
	Status Status
	Detail string
	Record *StoredRecord
}

// DownloadAttachment fetches one attachment's bytes while its URL is still valid.
//
// Images and video frames go to the spool for the compress stage; anything else needs no
// compression and goes straight into the blob store. The digest is computed here, after the
// download, because Discord's CDN offers no validator to compute one from - so a duplicate
// always costs its transfer, and never costs an encode or a write. Never fails: every outcome
// comes back as a status for the caller to tally.
func DownloadAttachment(ctx context.Context, job Job, outdir string, settings Settings, deps Deps) Result {
	deps = deps.withDefaults()
	var raw []byte
	var err error
	if job.Kind == KindVideo {
		if !settings.HaveFFmpeg {
			return Result{Job: job, Status: StatusNoFFmpeg, Detail: "ffmpeg not on PATH"}
		}
		// Straight from the URL - the file itself is never downloaded.
		raw, err = deps.Frames.FirstFramePNG(ctx, job.URL, nil)
		if err != nil {
			return Result{Job: job, Status: StatusFailed, Detail: err.Error()}
		}
	} else {
		// Discord reports the size up front, so an oversized attachment is skipped before a
		// single byte moves.
		if job.Size > 0 && job.Size > settings.MaxBytes {
			return Result{Job: job, Status: StatusTooLarge, Detail: fmt.Sprintf("%d bytes", job.Size)}
		}
		raw, err = downloadWithRetry(ctx, deps.Downloader, job.URL, settings.MaxBytes)
		if errors.Is(err, ErrTooLarge) {
			return Result{Job: job, Status: StatusTooLarge, Detail: fmt.Sprintf("exceeded %d bytes while streaming", settings.MaxBytes)}
		}
		if err != nil {
			return Result{Job: job, Status: StatusFailed, Detail: err.Error()}
		}
	}

	digest := DigestOf(raw)
	var sourceExt string
	if job.Kind == KindImage || job.Kind == KindVideo {
		// Sniffed from the bytes with no filename fallback, because the compress stage has to
		// arrive at the same suffix for the same content and all it has is the bytes.
		sourceExt = SniffExtension(raw)
	} else {
		// Nothing to compress, so this stage is the only writer and the filename is safe to
		// trust - which keeps an .mp3 called .mp3 rather than .bin.
		sourceExt = VerbatimExtension(job.Filename)
	}
	record := &StoredRecord{MessageID: job.MessageID, AttachmentID: job.AttachmentID, SHA256: digest, SourceExt: sourceExt, Bytes: int64(len(raw))}

	// Already held, either finished in the store or spooled and awaiting an encode.
	if _, ok := ResolveBlob(digest, sourceExt, outdir); ok {
		return Result{Job: job, Status: StatusDeduped, Record: record}
	}
	if _, err := os.Stat(SpoolPath(digest, outdir)); err == nil {
		return Result{Job: job, Status: StatusDeduped, Record: record}
	}

	if job.Kind == KindImage || job.Kind == KindVideo {
		created, err := WriteBytes(raw, SpoolPath(digest, outdir))
		if err != nil {
			return Result{Job: job, Status: StatusFailed, Detail: err.Error()}
		}
		// A concurrent writer beating us to the spool is a duplicate, not a failure.
		if created {
			return Result{Job: job, Status: StatusDownloaded, Record: record}
		}
		return Result{Job: job, Status: StatusDeduped, Record: record}
	}
	created, err := WriteBytes(raw, BlobPath(digest, sourceExt, outdir))
	if err != nil {
		return Result{Job: job, Status: StatusFailed, Detail: err.Error()}
	}
	if created {
		return Result{Job: job, Status: StatusOK, Record: record}
	}
	return Result{Job: job, Status: StatusDeduped, Record: record}
}

// --- the pool -------------------------------------------------------------------------------

type jobKey struct{ message, attachment string }

// Pool spends signed URLs as the message walk produces them.
//
// Downloads run in the background so the gap between receiving a signed URL and spending it
// is seconds, not the length of the run. Workers are started lazily, on the first job actually
// submitted, so a run with the flag on and no attachments spawns nothing and leaves no
// directory behind. Everything that touches the terminal, the log, the index or the failures
// file happens on the caller's goroutine in Drain; workers do bookkeeping only.
type Pool struct {
	outdir   string
	settings Settings
	deps     Deps
	workers  int
	inflight int

	ctx       context.Context
	cancel    context.CancelFunc
	startOnce sync.Once
	started   bool
	jobs      chan Job
	results   chan Result
	slots     chan struct{}
	wg        sync.WaitGroup
	aborted   atomic.Bool
	closed    bool

	mu       sync.Mutex
	pending  map[jobKey]Job // handed over and not yet resolved
	orphaned []Job          // collected but never submitted (abandon mid-submit)

	index            *Index
	refreshAttempted map[jobKey]bool
	failures         *os.File
	failed           int
	warnedFFmpeg     bool

	// Counts tallies outcomes by status. Submitted is how many jobs reached the workers; Seen
	// is how many the index already covered, so they never did.
	Counts    map[Status]int
	Submitted int
	Seen      int

	bar        *ui.Bar
	barAdvance bool
}

// NewPool builds a download pool over outdir.
func NewPool(outdir string, settings Settings, workers, maxInflight int, deps Deps) *Pool {
	if workers <= 0 {
		workers = DefaultDownloadWorkers
	}
	if maxInflight <= 0 {
		maxInflight = DefaultDownloadInflight
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Pool{
		outdir:           clean(outdir),
		settings:         settings,
		deps:             deps.withDefaults(),
		workers:          workers,
		inflight:         maxInflight,
		ctx:              ctx,
		cancel:           cancel,
		results:          make(chan Result, maxInflight),
		slots:            make(chan struct{}, maxInflight),
		pending:          map[jobKey]Job{},
		refreshAttempted: map[jobKey]bool{},
		Counts:           map[Status]int{},
	}
}

func clean(p string) string { return strings.TrimSuffix(p, string(os.PathSeparator)) }

// Outdir is the store this pool writes into.
func (p *Pool) Outdir() string { return p.outdir }

// Submit hands a message's attachments to the pool, blocking only if it is saturated. A
// stalled CDN must stop the walk rather than let it sprint ahead accumulating URLs that expire
// in the queue.
func (p *Pool) Submit(jobs []Job) {
	if len(jobs) == 0 {
		return
	}
	p.Drain()
	for i, job := range jobs {
		if p.aborted.Load() {
			// Anything not yet handed over is recorded as orphaned: those URLs are live and
			// unspent, and losing them would be the one unrecoverable failure in the design.
			p.mu.Lock()
			p.orphaned = append(p.orphaned, jobs[i:]...)
			p.mu.Unlock()
			return
		}
		p.submitOne(job)
	}
}

func (p *Pool) submitOne(job Job) {
	// Checked before closed, so a run being abandoned does not pad its rescue file with
	// attachments that were finished long ago.
	if p.ensureIndex().Contains(job.AttachmentID) {
		// Known already: no URL spent, no worker occupied. Routed through the tally anyway so
		// the counts, the bar and the summary see it.
		p.Seen++
		p.tally(Result{Job: job, Status: StatusExists})
		return
	}
	if p.closed || p.aborted.Load() {
		p.mu.Lock()
		p.orphaned = append(p.orphaned, job)
		p.mu.Unlock()
		return
	}
	p.start()
	if job.Kind == KindVideo && !p.settings.HaveFFmpeg && !p.warnedFFmpeg {
		p.warnedFFmpeg = true
		slog.Warn("ffmpeg not found on PATH - video attachments will be skipped")
	}
	// Wait for a slot, tallying results while waiting.
	for acquired := false; !acquired; {
		select {
		case p.slots <- struct{}{}:
			acquired = true
		case res := <-p.results:
			p.tally(res)
		}
	}
	p.mu.Lock()
	p.pending[jobKey{job.MessageID, job.AttachmentID}] = job
	p.mu.Unlock()
	p.Submitted++
	p.jobs <- job
}

func (p *Pool) ensureIndex() *Index {
	// Deferred out of the constructor so a run with the flag on and no attachments pays
	// neither the read nor the memory.
	if p.index == nil {
		p.index = LoadIndex(p.outdir)
		if n := p.index.Len(); n > 0 {
			slog.Info(fmt.Sprintf("%d attachment(s) already recorded in the index", n))
		}
	}
	return p.index
}

func (p *Pool) start() {
	p.startOnce.Do(func() {
		_ = os.MkdirAll(p.outdir, 0o755)
		p.jobs = make(chan Job, p.inflight)
		p.started = true
		for range p.workers {
			p.wg.Add(1)
			go p.worker(p.jobs)
		}
		slog.Info(fmt.Sprintf("Downloading attachments into %s using %d download worker(s)", p.outdir, p.workers))
	})
}

func (p *Pool) worker(jobs <-chan Job) {
	defer p.wg.Done()
	for job := range jobs {
		var res Result
		if p.aborted.Load() {
			// Never ran: the URL is unspent and already in the rescue file.
			res = Result{Job: job, Status: statusCancelled}
		} else {
			res = DownloadAttachment(p.ctx, job, p.outdir, p.settings, p.deps)
		}
		p.results <- res
		<-p.slots
	}
}

// Drain tallies everything the pool has returned since the last call. Never blocks. Called
// once per page of messages, so the counts, the index, the failures file and the bar text stay
// current while the walk is running.
func (p *Pool) Drain() {
	for {
		select {
		case res := <-p.results:
			p.tally(res)
		default:
			return
		}
	}
}

func (p *Pool) tally(res Result) {
	key := jobKey{res.Job.MessageID, res.Job.AttachmentID}
	p.mu.Lock()
	delete(p.pending, key)
	p.mu.Unlock()

	if res.Status == statusCancelled {
		return
	}
	if res.Status == StatusFailed && p.aborted.Load() {
		// Cut short by the abandon; its job is in the rescue file, so this is not a failure.
		return
	}
	if res.Status == StatusFailed && p.deps.FetchMessage != nil && p.tryRefresh(res.Job, res.Detail) {
		// Handed back to the pool under a fresh URL; its real outcome is still to come.
		return
	}
	p.Counts[res.Status]++
	switch {
	case res.Status == StatusFailed:
		p.recordFailure(res.Job, res.Detail)
		slog.Warn(fmt.Sprintf("Attachment %s (%s): %s", res.Job.AttachmentID, res.Job.Filename, res.Detail))
	case res.Record != nil && RefStatuses[res.Status]:
		// Appended after the bytes are committed, never before.
		if err := p.ensureIndex().Append(*res.Record); err != nil {
			slog.Error(fmt.Sprintf("Could not write %s: %v", p.ensureIndex().Path, err))
		}
	}
	if p.bar != nil {
		if p.barAdvance {
			p.bar.Add(1)
		}
		total := 0
		for _, n := range p.Counts {
			total += n
		}
		p.mu.Lock()
		inFlight := len(p.pending)
		p.mu.Unlock()
		p.bar.SetText(fmt.Sprintf("att: %d fetched, %d in flight", total, inFlight))
	}
}

// tryRefresh gives a failed download one chance at a freshly signed URL. Runs on the caller's
// goroutine, never a worker's: refreshing calls into the shared API client.
func (p *Pool) tryRefresh(job Job, detail string) bool {
	if p.closed || p.aborted.Load() {
		return false
	}
	key := jobKey{job.MessageID, job.AttachmentID}
	if p.refreshAttempted[key] {
		return false
	}
	p.refreshAttempted[key] = true
	refreshed, ok := RefreshJobURL(job, p.deps.FetchMessage)
	if !ok {
		return false
	}
	slog.Info(fmt.Sprintf("Attachment %s (%s): refreshed URL after '%s', retrying", job.AttachmentID, job.Filename, detail))
	p.submitOne(refreshed)
	return true
}

type failureRecord struct {
	Job
	Error string `json:"error"`
}

func (p *Pool) recordFailure(job Job, detail string) {
	p.failed++
	path := FailuresPath(p.outdir)
	if p.failures == nil {
		fh, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			slog.Error(fmt.Sprintf("Could not write %s: %v", path, err))
			return
		}
		p.failures = fh
	}
	line, _ := json.Marshal(failureRecord{Job: job, Error: detail})
	if _, err := p.failures.Write(append(line, '\n')); err != nil {
		slog.Error(fmt.Sprintf("Could not write %s: %v", path, err))
	}
}

// ReportTo shows progress on bar. The message walk owns its own bar, so this writes
// situational text into it rather than opening a second one. Pass nil to detach.
func (p *Pool) ReportTo(bar *ui.Bar, advance, _ bool) {
	p.bar, p.barAdvance = bar, advance
}

func (p *Pool) pendingCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.pending)
}

// Finish waits for everything already submitted - only the tail, at most the in-flight bound.
func (p *Pool) Finish(progress *ui.Progress) {
	p.Drain()
	remaining := p.pendingCount()
	if remaining == 0 {
		return
	}
	if p.bar == nil && progress != nil {
		bar := progress.Bar(int64(remaining), "Attachment downloads")
		p.ReportTo(bar, true, true)
		defer func() {
			bar.Done()
			p.ReportTo(nil, false, true)
		}()
	}
	for p.pendingCount() > 0 && !p.aborted.Load() {
		select {
		case res := <-p.results:
			p.tally(res)
		case <-p.ctx.Done():
			return
		}
	}
}

// Abandon stops as fast as is safe, making certain no live URL is lost.
//
// In order: refuse further submissions and stop workers picking up queued jobs; tally what
// already came back so the summary is honest; write the rescue file BEFORE waiting on anything
// - a second Ctrl-C must not be able to lose those URLs; then give in-flight downloads a short
// grace to land, so the rescue run is spared the work. Duplicates in the rescue file cost
// nothing: LoadJobs dedupes and finished files are skipped. Returns the rescue path, or "".
func (p *Pool) Abandon() string {
	p.closed = true
	p.aborted.Store(true)
	p.Drain()

	unresolved := p.UnresolvedJobs()
	rescue := ""
	if len(unresolved) > 0 {
		rescue, _ = WriteRescueFile(unresolved, p.outdir)
	}

	deadline := time.After(DownloadAbandonGrace)
	for p.pendingCount() > 0 {
		select {
		case res := <-p.results:
			// This is what writes index entries for downloads that already landed.
			p.tally(res)
		case <-deadline:
			p.cancel()
			return rescue
		}
	}
	return rescue
}

// UnresolvedJobs is every job whose fate is unknown: in flight, queued, or never submitted.
func (p *Pool) UnresolvedJobs() []Job {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]Job, 0, len(p.pending)+len(p.orphaned))
	for _, job := range p.pending {
		out = append(out, job)
	}
	out = append(out, p.orphaned...)
	return out
}

// Close shuts the pool down and closes the files it was appending to. Idempotent.
func (p *Pool) Close() {
	p.closed = true
	p.cancel()
	if p.started && p.jobs != nil {
		p.aborted.Store(true)
		close(p.jobs)
		p.jobs = nil
		p.wg.Wait()
		p.Drain()
	}
	if p.failures != nil {
		p.failures.Close()
		p.failures = nil
	}
	if p.index != nil {
		p.index.Close()
	}
	if p.failed > 0 {
		slog.Error(fmt.Sprintf("%d attachment(s) failed; details in %s", p.failed, FailuresPath(p.outdir)))
	}
}

// --- rescue files ---------------------------------------------------------------------------

// WriteRescueFile saves jobs so their signed URLs survive the run that could not fetch them.
// An interrupted run - especially a top-up in append mode, whose cursor has already moved past
// the fetched messages - would otherwise lose these attachments for good.
func WriteRescueFile(jobs []Job, outdir string) (string, bool) {
	if len(jobs) == 0 {
		return "", false
	}
	path := RescuePath(outdir)
	fh, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		slog.Error(fmt.Sprintf("Could not save attachment jobs to %s: %v", path, err))
		return "", false
	}
	defer fh.Close()
	for _, job := range jobs {
		line, _ := json.Marshal(job)
		if _, err := fh.Write(append(line, '\n')); err != nil {
			slog.Error(fmt.Sprintf("Could not save attachment jobs to %s: %v", path, err))
			return "", false
		}
	}
	slog.Warn(fmt.Sprintf("%d attachment(s) were not fetched; their URLs are saved in %s. Run `dmr attachments rescue %s` within ~24 hours, before the links expire.", len(jobs), path, path))
	return path, true
}

// LoadJobs reads attachment jobs from a rescue (or failures) file, skipping unusable lines and
// dropping duplicates: an interrupted rescue appends the same jobs again.
func LoadJobs(path string) ([]Job, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var jobs []Job
	seen := map[jobKey]bool{}
	skipped := 0
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var rec struct {
			MessageID    json.RawMessage `json:"message_id"`
			AttachmentID json.RawMessage `json:"attachment_id"`
			ChannelID    json.RawMessage `json:"channel_id"`
			URL          string          `json:"url"`
			Filename     string          `json:"filename"`
			Size         int64           `json:"size"`
			Kind         Kind            `json:"kind"`
		}
		if json.Unmarshal([]byte(line), &rec) != nil {
			skipped++
			continue
		}
		messageID, okM := flexibleString(rec.MessageID)
		attachmentID, okA := flexibleString(rec.AttachmentID)
		if !okM || !okA || messageID == "" || attachmentID == "" || rec.URL == "" {
			skipped++
			continue
		}
		key := jobKey{messageID, attachmentID}
		if seen[key] {
			continue
		}
		seen[key] = true
		channelID, _ := flexibleString(rec.ChannelID)
		kind := rec.Kind
		if kind == "" {
			kind = KindOther
		}
		jobs = append(jobs, Job{MessageID: messageID, AttachmentID: attachmentID, ChannelID: channelID, URL: rec.URL, Filename: rec.Filename, Size: rec.Size, Kind: kind})
	}
	if skipped > 0 {
		slog.Warn(fmt.Sprintf("Skipped %d line(s) that were not usable attachment jobs", skipped))
	}
	return jobs, nil
}

func flexibleString(raw json.RawMessage) (string, bool) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", true
	}
	if raw[0] == '"' {
		var s string
		if json.Unmarshal(raw, &s) != nil {
			return "", false
		}
		return s, true
	}
	return string(raw), true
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
