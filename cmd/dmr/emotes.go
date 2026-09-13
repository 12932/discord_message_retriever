package main

import (
	"fmt"
	"log/slog"
	"os"

	"github.com/spf13/cobra"

	"github.com/12932/discord_message_retriever/internal/emotes"
	"github.com/12932/discord_message_retriever/internal/ui"
)

// emoteFlags are shared by every command that collects emotes and stickers.
type emoteFlags struct {
	download   bool
	noDownload bool
	emoteDir   string
	stickerDir string
	workers    int
}

// addTuning attaches the directory and worker flags.
func (f *emoteFlags) addTuning(cmd *cobra.Command) {
	cmd.Flags().StringVar(&f.emoteDir, "emote-dir", emotes.DefaultEmoteDir, "Directory to save emotes into, created if needed")
	cmd.Flags().StringVar(&f.stickerDir, "sticker-dir", emotes.DefaultStickerDir, "Directory to save stickers into, created if needed")
	cmd.Flags().IntVar(&f.workers, "emote-workers", emotes.DefaultWorkers, "Parallel emote/sticker downloads")
}

// add attaches the on/off switch as well. On by default, unlike --download-attachments, and
// the asymmetry is deliberate: a guild's whole emote set is a few thousand files of a few KB,
// fetched once and skipped by an id lookup forever after.
func (f *emoteFlags) add(cmd *cobra.Command) {
	cmd.Flags().BoolVar(&f.download, "download-emotes", true,
		"Save the custom emotes and stickers the messages refer to (default on). These CDN links never expire, so an interrupt loses nothing and a re-run skips what is on disk.")
	cmd.Flags().BoolVar(&f.noDownload, "no-download-emotes", false, "Do not save emotes and stickers")
	f.addTuning(cmd)
}

func (f *emoteFlags) enabled() bool { return f.download && !f.noDownload }

func (f *emoteFlags) validate() error {
	if f.workers < 1 {
		return fmt.Errorf("--emote-workers must be at least 1")
	}
	return nil
}

// emoteFetcher is how emote pools reach the CDN; nil means plain HTTP. Tests inject a fake.
var emoteFetcher emotes.Fetcher

func (f *emoteFlags) newPool() *emotes.Pool {
	return emotes.NewPool(f.emoteDir, f.stickerDir, emotes.DefaultSettings(), f.workers, 4*f.workers, emoteFetcher)
}

// finishEmotes winds a pool down after a walk and reports. It returns the directories that
// now exist (for the outputs report) and how many downloads failed.
func finishEmotes(pool *emotes.Pool, interrupted bool, progress *ui.Progress, dirs ...string) ([]string, int) {
	// No abandon to mirror the attachment pool's: an interrupt here strands no URL, so the
	// tail is simply dropped and Close tallies whatever already landed. Anything missed is
	// still in the log, and `dmr emotes download` will pick it up.
	if interrupted {
		pool.Abort()
	} else {
		pool.Finish(progress)
	}
	pool.Close()
	if pool.Submitted > 0 || pool.Seen > 0 {
		slog.Info("Emotes and stickers: " + emotes.Summarise(pool.Counts))
	} else {
		slog.Info("No emotes or stickers found in the retrieved messages")
	}
	var written []string
	for _, dir := range dirs {
		if info, err := os.Stat(dir); err == nil && info.IsDir() {
			written = append(written, dir)
		}
	}
	return written, pool.Counts[emotes.StatusFailed]
}

func newEmotesCmd() *cobra.Command {
	parent := &cobra.Command{
		Use:   "emotes",
		Short: "Manage downloaded custom emotes and stickers",
		RunE:  func(cmd *cobra.Command, _ []string) error { return cmd.Help() },
	}
	parent.AddCommand(newEmotesDownloadCmd())
	return parent
}

func newEmotesDownloadCmd() *cobra.Command {
	var flags emoteFlags
	cmd := &cobra.Command{
		Use:   "download <logfile>",
		Short: "Download the emotes and stickers a log refers to (no token needed)",
		Long: `Download the custom emotes and stickers referenced by an existing JSONL log. Needs no
Discord token: the CDN URLs are unauthenticated and never expire. Interruptible and
idempotent - anything already saved is skipped, so re-running converges on doing nothing.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := flags.validate(); err != nil {
				return exitWith(1, err)
			}
			progress := ui.NewProgress()
			defer progress.Stop()
			jobs, err := emotes.ScanLogForAssets(args[0], progress)
			if err != nil {
				return exitWith(1, err)
			}
			if len(jobs) == 0 {
				slog.Info("No emotes or stickers are referenced by this log")
				return nil
			}

			ctx, stop := interruptContext()
			defer stop()
			pool := flags.newPool()
			bar := progress.Bar(int64(len(jobs)), "Emotes")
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
				pool.Abort()
				<-done
				slog.Warn("Interrupted - nothing is lost; re-run to carry on where this stopped")
			}
			bar.Done()
			pool.ReportTo(nil, false, true)
			pool.Close()
			progress.Stop()

			slog.Info("Emotes and stickers: " + emotes.Summarise(pool.Counts))
			if interrupted {
				return exitWith(exitInterrupted, nil)
			}
			if failed := pool.Counts[emotes.StatusFailed]; failed > 0 {
				return exitWith(1, fmt.Errorf("%d download(s) failed; re-run whenever suits - these URLs never expire, so nothing was lost", failed))
			}
			return nil
		},
	}
	flags.addTuning(cmd)
	return cmd
}
