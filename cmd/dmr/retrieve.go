package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/12932/discord_message_retriever/internal/attachments"
	"github.com/12932/discord_message_retriever/internal/backoff"
	"github.com/12932/discord_message_retriever/internal/discord"
	"github.com/12932/discord_message_retriever/internal/emotes"
	"github.com/12932/discord_message_retriever/internal/exclude"
	"github.com/12932/discord_message_retriever/internal/retrieve"
	"github.com/12932/discord_message_retriever/internal/snowflake"
	"github.com/12932/discord_message_retriever/internal/ui"
)

// exitInterrupted is the conventional code for a run ended by Ctrl-C.
const exitInterrupted = 130

// connectFunc builds the API client. Tests replace it with one over a fake transport.
var connectFunc = func(dataDir string) (*discord.Client, error) {
	token, err := discord.Token()
	if err != nil {
		return nil, err
	}
	return discord.Connect(token, dataDir)
}

// excludeFlags are shared by retrieve and topup so both take the same set.
type excludeFlags struct {
	channels []string
	names    []string
}

func (f *excludeFlags) add(cmd *cobra.Command) {
	cmd.Flags().StringArrayVar(&f.channels, "exclude-channel", nil,
		"Channel id to skip; repeat for several. Its threads are skipped too. Applies to a whole-guild run and to top-ups, not to a single channel you named explicitly.")
	cmd.Flags().StringArrayVar(&f.names, "exclude-name", nil,
		"Skip channels whose name contains TEXT (case-insensitive); repeat for several. Matches top-level channels only - threads are skipped via their parent.")
}

func (f *excludeFlags) filter() *exclude.Filter { return exclude.New(f.channels, f.names) }

// validateID checks the shape of a Discord id before any request is spent on it: catching a
// typo here turns an ugly failure deep in the message walk into one clear line.
func validateID(raw string) (string, error) {
	id := strings.TrimSpace(raw)
	if !snowflake.IsDigits(id) {
		return "", fmt.Errorf("%q is not a valid Discord id; ids are all digits, e.g. 600000000000000010", raw)
	}
	return id, nil
}

// interruptContext is cancelled by Ctrl-C. The second Ctrl-C falls through to the default
// handler and kills the process.
func interruptContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt)
}

func newRetrieveCmd() *cobra.Command {
	var (
		after      string
		outputDir  string
		noCompress bool
		excl       excludeFlags
		emo        emoteFlags
		att        attachmentFlags
	)
	cmd := &cobra.Command{
		Use:   "retrieve <id> <guild|channel|dm>",
		Short: "Retrieve messages from a guild, channel, or DM into a new log",
		Long: `Retrieve every message from a guild, channel, or DM into a new JSONL log under
--output-dir. Threads are included: a guild run lists every active thread plus each
channel's public archived threads, which is also what makes forum content reachable.

Logs are zstd-compressed (.jsonl.zst) unless --no-compress is given. Every other tool
reads either form.`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := validateID(args[0])
			if err != nil {
				return exitWith(1, err)
			}
			kind := args[1]
			if kind != "guild" && kind != "channel" && kind != "dm" {
				return exitWith(1, fmt.Errorf("invalid id type %q (must be guild, channel, or dm)", kind))
			}
			var afterID *snowflake.ID
			if after != "" {
				parsed, err := snowflake.ParseAfter(after, time.Now())
				if err != nil {
					return exitWith(1, err)
				}
				afterID = &parsed
			}
			if err := emo.validate(); err != nil {
				return exitWith(1, err)
			}
			if err := att.validate(); err != nil {
				return exitWith(1, err)
			}

			client, err := connectFunc(backoff.DefaultDataDir)
			if err != nil {
				return exitWith(1, err)
			}
			defer client.Close()

			ctx, stop := interruptContext()
			defer stop()
			progress := ui.NewProgress()

			// The attachment pool goes first: a bar has one text slot, and the pool racing
			// expiring URLs is the one worth watching.
			var pipelines []retrieve.Pipeline
			var attachmentPool *attachments.Pool
			if att.download {
				attachmentPool = att.newPool(client)
				pipelines = append(pipelines, attachments.MessagePipeline{Pool: attachmentPool})
			}
			var emotePool *emotes.Pool
			if emo.enabled() {
				emotePool = emo.newPool()
				pipelines = append(pipelines, emotes.MessagePipeline{Pool: emotePool})
			}

			result, err := retrieve.Run(ctx, client, retrieve.Options{
				ID:        id,
				Kind:      kind,
				After:     afterID,
				OutputDir: outputDir,
				Compress:  !noCompress,
				Exclude:   excl.filter(),
				Pipelines: pipelines,
				Progress:  progress,
			})
			if err != nil {
				progress.Stop()
				if attachmentPool != nil {
					attachmentPool.Abandon()
					attachmentPool.Close()
				}
				if emotePool != nil {
					emotePool.Abort()
					emotePool.Close()
				}
				return exitWith(1, err)
			}

			var extras []string
			var tail tailCounts
			if attachmentPool != nil {
				// The downloads have been running alongside the walk, so what is left is only
				// the tail still in flight. On an interrupt the queued work is cancelled and
				// everything unresolved is saved for `dmr attachments rescue`.
				tail.downloads = finishDownloads(attachmentPool, result.Interrupted, progress)
				if !result.Interrupted && !att.deferCompression {
					compressed, err := runCompressPhase(ctx, att, progress)
					if err != nil {
						return err
					}
					tail.compress = compressed
				}
				if spooled := attachments.SpooledFiles(att.dir); len(spooled) > 0 {
					slog.Info(fmt.Sprintf("%d downloaded attachment(s) await compression; run `dmr attachments compress` whenever convenient - the bytes are local, so there is no deadline", len(spooled)))
				}
				if info, err := os.Stat(att.dir); err == nil && info.IsDir() {
					extras = append(extras, att.dir)
				}
			}
			if emotePool != nil {
				dirs, failed := finishEmotes(emotePool, result.Interrupted, progress, emo.emoteDir, emo.stickerDir)
				extras = append(extras, dirs...)
				tail.emoteFailures = failed
			}
			progress.Stop()
			return finishRetrieve(result, extras, tail)
		},
	}
	cmd.Flags().StringVar(&after, "after", "",
		"Retrieve only messages newer than this: a Discord message id, a date (2023-01-01), or a relative time ('2 months ago', '3 hours ago').")
	cmd.Flags().StringVar(&outputDir, "output-dir", retrieve.DefaultLogDir,
		"Directory to write the log into, created if needed. Pass '' to write to the working directory.")
	cmd.Flags().BoolVar(&noCompress, "no-compress", false, "Write plain .jsonl instead of zstd-compressed .jsonl.zst")
	att.add(cmd)
	emo.add(cmd)
	excl.add(cmd)
	return cmd
}

// tailCounts is what the background pools reported after the walk, for the exit code.
type tailCounts struct {
	downloads     map[attachments.Status]int
	compress      map[attachments.Status]int
	emoteFailures int
}

// finishRetrieve reports outputs and maps a Result onto the exit-code contract. extras are
// further artefact paths (emote and attachment directories) to report alongside the log.
func finishRetrieve(result retrieve.Result, extras []string, tail tailCounts) error {
	if result.WriterErr != nil {
		return exitWith(1, fmt.Errorf("output was NOT written: the writer could not use %s: %w", result.LogPath, result.WriterErr))
	}
	// Reported before the failure exits below: a truncated or interrupted run still produced
	// a file, and where it landed is exactly what you need to know then.
	ui.ReportOutputs(append(result.Outputs(), extras...))

	if result.Interrupted {
		slog.Warn("Interrupted - output is incomplete")
		return exitWith(exitInterrupted, nil)
	}
	if failed := tail.downloads[attachments.StatusFailed]; failed > 0 {
		return exitWith(1, fmt.Errorf("%d attachment download(s) failed. Re-run soon to retry them - CDN links expire about a day after they are issued", failed))
	}
	if failed := tail.compress[attachments.StatusFailed]; failed > 0 {
		return exitWith(1, fmt.Errorf("%d attachment(s) would not compress and stay spooled; retry with `dmr attachments compress` - no deadline, the bytes are local", failed))
	}
	// Only failures reach here. A deleted emote (unavailable) or an unrecognised sticker
	// format would answer the same on every future run, so failing the run for them would be
	// an exit code nobody could ever clear.
	if tail.emoteFailures > 0 {
		return exitWith(1, fmt.Errorf("%d emote/sticker download(s) failed. Re-run whenever suits, or point `dmr emotes download` at the log - these URLs never expire, so nothing was lost", tail.emoteFailures))
	}
	if len(result.Truncated) > 0 {
		return exitWith(1, fmt.Errorf("output is INCOMPLETE: %d of %d channel(s) could not be read to the end: %s",
			len(result.Truncated), result.ChannelCount, strings.Join(result.Truncated, ", ")))
	}
	if len(result.ThreadFailures) > 0 {
		return exitWith(1, fmt.Errorf("output is INCOMPLETE: %d thread listing(s) failed, so threads may be missing - %s",
			len(result.ThreadFailures), strings.Join(result.ThreadFailures, "; ")))
	}
	return nil
}
