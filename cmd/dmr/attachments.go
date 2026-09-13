package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"

	"github.com/spf13/cobra"

	"github.com/12932/discord_message_retriever/internal/attachments"
	"github.com/12932/discord_message_retriever/internal/attachments/avif"
	"github.com/12932/discord_message_retriever/internal/backoff"
	"github.com/12932/discord_message_retriever/internal/discord"
	"github.com/12932/discord_message_retriever/internal/ui"
)

// attachmentFlags are shared by every command that touches the attachment store.
type attachmentFlags struct {
	download          bool
	dir               string
	workers           int
	quality           int
	effort            int
	maxBytes          int64
	deferCompression  bool
	haveTuningOnly    bool
	attachmentEncoder string
}

// addTuning attaches the encoder and directory flags.
func (f *attachmentFlags) addTuning(cmd *cobra.Command) {
	cmd.Flags().StringVar(&f.dir, "attachment-dir", attachments.DefaultDir,
		"Directory to store attachments in. Anything already there is left alone, so a re-run only fetches what is missing.")
	cmd.Flags().IntVar(&f.workers, "attachment-workers", 0, "Parallel compression workers (default: one per CPU core)")
	cmd.Flags().IntVar(&f.quality, "attachment-quality", attachments.DefaultQuality, "AVIF quality, 0-100")
	cmd.Flags().IntVar(&f.effort, "attachment-effort", 10-attachments.DefaultSpeed, "AVIF encoder effort, 0-10, matching the squoosh.app slider")
	cmd.Flags().StringVar(&f.attachmentEncoder, "avif-encoder", "builtin", "AVIF encoder: builtin (WASM libavif) or avifenc (subprocess)")
}

// add attaches the full set: the switch, the tuning flags, the size cap and the deferral.
func (f *attachmentFlags) add(cmd *cobra.Command) {
	cmd.Flags().BoolVar(&f.download, "download-attachments", false,
		"Also save attachments. Downloads run in the background while messages are fetched - CDN links expire about a day after a run, so this cannot be done later - and images are compressed to AVIF once the walk finishes.")
	f.addTuning(cmd)
	f.addDownloadTuning(cmd)
}

func (f *attachmentFlags) addDownloadTuning(cmd *cobra.Command) {
	cmd.Flags().Int64Var(&f.maxBytes, "attachment-max-bytes", attachments.DefaultMaxBytes,
		"Skip attachments larger than this when bytes have to be downloaded. Videos are exempt: only their first frame is ever read.")
	cmd.Flags().BoolVar(&f.deferCompression, "defer-compression", false,
		"Download only; leave the AVIF encoding for a later `dmr attachments compress` run. The spool holds the original bytes, so there is no deadline.")
}

func (f *attachmentFlags) validate() error {
	if f.quality < 0 || f.quality > 100 {
		return fmt.Errorf("--attachment-quality must be between 0 and 100")
	}
	if f.effort < 0 || f.effort > 10 {
		return fmt.Errorf("--attachment-effort must be between 0 and 10")
	}
	if f.attachmentEncoder != "builtin" && f.attachmentEncoder != "avifenc" {
		return fmt.Errorf("--avif-encoder must be builtin or avifenc")
	}
	return nil
}

func (f *attachmentFlags) settings() attachments.Settings {
	maxBytes := f.maxBytes
	if maxBytes == 0 {
		maxBytes = attachments.DefaultMaxBytes
	}
	return attachments.Settings{
		Quality: f.quality,
		// Squoosh counts effort the opposite way round from libavif's speed.
		Speed:      10 - f.effort,
		MaxBytes:   maxBytes,
		Workers:    f.workers,
		MaxThreads: 1,
		HaveFFmpeg: attachments.FFmpegAvailable(),
	}
}

// attachmentDeps is how pools reach the CDN and ffmpeg; tests inject fakes.
var attachmentDeps attachments.Deps

// messageFetcher adapts a client to the pool's refresh hook.
func messageFetcher(client *discord.Client) attachments.MessageFetcher {
	return func(channelID, messageID string) json.RawMessage {
		return client.GetMessage(context.Background(), channelID, messageID)
	}
}

func (f *attachmentFlags) newPool(client *discord.Client) *attachments.Pool {
	deps := attachmentDeps
	if client != nil {
		deps.FetchMessage = messageFetcher(client)
	}
	return attachments.NewPool(f.dir, f.settings(), 0, 0, deps)
}

// finishDownloads winds a download pool down after a walk: Finish on a clean end, Abandon on an
// interrupt (which writes the rescue file). Returns the counts.
func finishDownloads(pool *attachments.Pool, interrupted bool, progress *ui.Progress) map[attachments.Status]int {
	if interrupted {
		pool.Abandon()
	} else {
		pool.Finish(progress)
	}
	pool.Close()
	if pool.Submitted > 0 || pool.Seen > 0 {
		slog.Info("Attachment downloads: " + attachments.Summarise(pool.Counts))
	} else {
		slog.Info("No attachments found in the retrieved messages")
	}
	return pool.Counts
}

func newAttachmentsCmd() *cobra.Command {
	parent := &cobra.Command{
		Use:   "attachments",
		Short: "Manage the content-addressed attachment store",
		RunE:  func(cmd *cobra.Command, _ []string) error { return cmd.Help() },
	}
	parent.AddCommand(
		newAttachmentsRescueCmd(),
		newAttachmentsCompressCmd(),
		newAttachmentsReindexCmd(),
		newAttachmentsVerifyCmd(),
	)
	return parent
}

func newAttachmentsReindexCmd() *cobra.Command {
	var dir string
	cmd := &cobra.Command{
		Use:   "reindex",
		Short: "Add index entries for legacy <message_id>_<attachment_id> files",
		Long: `Record pre-content-addressing attachments in the index so future runs know they are
already stored. Files are left exactly where they are; nothing is moved, hashed or
re-encoded. Idempotent.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if _, err := attachments.ReindexLegacy(dir); err != nil {
				return exitWith(1, err)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&dir, "attachment-dir", attachments.DefaultDir, "Attachment directory to index")
	return cmd
}

func newAttachmentsVerifyCmd() *cobra.Command {
	var (
		dir  string
		list bool
	)
	cmd := &cobra.Command{
		Use:   "verify",
		Short: "Check that the attachment index and the blob store agree",
		Long: `Cross-check the attachment index against the blob store. Reports blobs no index entry
refers to (bytes intact, attribution lost - the residue of a crash between storing and
recording) and entries whose blob is missing. Exits 1 when anything is inconsistent, so it
can be run from cron.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			report := attachments.VerifyStore(dir)
			summary := fmt.Sprintf("%d index entr(ies) (%d pre-hashing), %d blob(s), %d awaiting compression", report.Entries, report.Legacy, report.Blobs, report.Spooled)
			if report.Pending > 0 {
				summary += fmt.Sprintf(" covering %d entr(ies)", report.Pending)
			}
			slog.Info(summary)
			if list {
				for _, path := range report.Orphans {
					slog.Warn("Orphan blob (no index entry): " + path)
				}
				for _, rec := range report.Dangling {
					slog.Warn(fmt.Sprintf("Dangling entry (blob missing): attachment %s of message %s", rec.AttachmentID, rec.MessageID))
				}
			}
			if report.Consistent() {
				slog.Info("Index and store agree")
				return nil
			}
			if n := len(report.Orphans); n > 0 {
				slog.Error(fmt.Sprintf("%d blob(s) have no index entry. The bytes are safe but nothing records which message they came from - the residue of a run that died between storing and recording.", n))
			}
			if n := len(report.Dangling); n > 0 {
				slog.Error(fmt.Sprintf("%d index entr(ies) point at a blob that is not there. The index has outlived its store, or a line was torn by a crash mid-append.", n))
			}
			return exitWith(1, nil)
		},
	}
	cmd.Flags().StringVar(&dir, "attachment-dir", attachments.DefaultDir, "Attachment directory to check")
	cmd.Flags().BoolVar(&list, "list", false, "Print every orphan and dangling entry, not just the counts")
	return cmd
}

func newAttachmentsRescueCmd() *cobra.Command {
	var flags attachmentFlags
	cmd := &cobra.Command{
		Use:   "rescue <jobfile>",
		Short: "Fetch attachments recorded in a .rescue.jsonl or .failed.jsonl file",
		Long: `Fetch attachment jobs saved by an interrupted run (attachments.rescue.jsonl) or recorded
as failures (attachments.failed.jsonl), while their CDN links are still valid. Needs no
Discord token when every link still is; set DISCORD_TOKEN to also refresh links that have
already expired via the Discord API. Anything already stored is skipped.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := flags.validate(); err != nil {
				return exitWith(1, err)
			}
			jobs, err := attachments.LoadJobs(args[0])
			if err != nil {
				return exitWith(1, fmt.Errorf("could not read %s: %w", args[0], err))
			}
			if len(jobs) == 0 {
				return exitWith(1, fmt.Errorf("no usable attachment jobs in %s", args[0]))
			}

			// A stored URL is usually still good, so the common case never touches the API;
			// without a token, only a job whose link has already died gives up refreshable.
			var client *discord.Client
			if os.Getenv("DISCORD_TOKEN") == "" {
				slog.Warn("No DISCORD_TOKEN set - a job whose link has already expired cannot be refreshed via the Discord API, only recorded as failed again.")
			} else {
				client, err = connectFunc(backoff.DefaultDataDir)
				if err != nil {
					return exitWith(1, err)
				}
				defer client.Close()
			}

			ctx, stop := interruptContext()
			defer stop()
			progress := ui.NewProgress()
			defer progress.Stop()

			pool := flags.newPool(client)
			bar := progress.Bar(int64(len(jobs)), "Downloading")
			pool.ReportTo(bar, true, true)
			done := make(chan struct{})
			go func() {
				pool.Submit(jobs)
				pool.Finish(progress)
				close(done)
			}()
			interrupted := false
			select {
			case <-done:
			case <-ctx.Done():
				interrupted = true
				pool.Abandon()
				<-done
			}
			bar.Done()
			pool.ReportTo(nil, false, true)
			pool.Close()

			counts := map[attachments.Status]int{}
			for status, n := range pool.Counts {
				if status != attachments.StatusDownloaded {
					counts[status] += n
				}
			}
			if interrupted {
				slog.Warn("Interrupted - re-run to continue; finished files are skipped")
				return exitWith(exitInterrupted, nil)
			}
			if !flags.deferCompression {
				compressed, err := runCompressPhase(ctx, flags, progress)
				if err != nil {
					return err
				}
				for status, n := range compressed {
					counts[status] += n
				}
			} else if downloaded := pool.Counts[attachments.StatusDownloaded]; downloaded > 0 {
				counts[attachments.StatusDownloaded] += downloaded
			}
			progress.Stop()

			slog.Info("Attachments: " + attachments.Summarise(counts))
			if failed := counts[attachments.StatusFailed]; failed > 0 {
				return exitWith(1, fmt.Errorf("%d attachment(s) failed; re-run while the links last", failed))
			}
			slog.Info(fmt.Sprintf("Every job is settled; %s is no longer needed", args[0]))
			return nil
		},
	}
	flags.add(cmd)
	return cmd
}

// compressDeps is how the compress stage encodes and extracts frames; tests inject fakes.
var compressDeps attachments.CompressDeps

func (f *attachmentFlags) compressDeps() (attachments.CompressDeps, error) {
	deps := compressDeps
	if deps.Encoder == nil {
		encoder, err := avif.New(f.attachmentEncoder)
		if err != nil {
			return deps, err
		}
		deps.Encoder = encoder
	}
	return deps, nil
}

// runCompressPhase is stage two: sweep the spool into AVIF blobs. Local-only and resumable.
var runCompressPhase = func(ctx context.Context, flags attachmentFlags, progress *ui.Progress) (map[attachments.Status]int, error) {
	deps, err := flags.compressDeps()
	if err != nil {
		return nil, exitWith(1, err)
	}
	counts := attachments.RunCompressPhase(ctx, flags.dir, flags.settings(), deps, progress)
	if ctx.Err() != nil {
		slog.Warn("Compression interrupted - nothing is lost; resume any time with `dmr attachments compress`")
		return counts, exitWith(exitInterrupted, nil)
	}
	if len(counts) > 0 {
		slog.Info("Attachment compression: " + attachments.Summarise(counts))
	}
	return counts, nil
}

func newAttachmentsCompressCmd() *cobra.Command {
	var flags attachmentFlags
	cmd := &cobra.Command{
		Use:   "compress",
		Short: "Encode spooled originals to AVIF; resumable, converges to an empty spool",
		Long: `Compress downloaded attachments waiting in the spool directory
(<attachment-dir>_to_be_compressed) into their final AVIF form. Local-only and fully
resumable: interrupt it whenever, re-run it whenever, until it reports an empty spool.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := flags.validate(); err != nil {
				return exitWith(1, err)
			}
			if len(attachments.SpooledFiles(flags.dir)) == 0 {
				slog.Info(fmt.Sprintf("Nothing awaiting compression in %s", attachments.SpoolDir(flags.dir)))
				return nil
			}
			ctx, stop := interruptContext()
			defer stop()
			progress := ui.NewProgress()
			counts, err := runCompressPhase(ctx, flags, progress)
			progress.Stop()
			if err != nil {
				return err
			}
			slog.Info("Compression: " + attachments.Summarise(counts))
			if failed := counts[attachments.StatusFailed]; failed > 0 {
				return exitWith(1, fmt.Errorf("%d file(s) would not compress and stay spooled; re-run to retry them", failed))
			}
			return nil
		},
	}
	flags.addTuning(cmd)
	return cmd
}
