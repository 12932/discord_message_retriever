package main

import (
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/12932/discord_message_retriever/internal/attachments"
	"github.com/12932/discord_message_retriever/internal/backoff"
	"github.com/12932/discord_message_retriever/internal/emotes"
	"github.com/12932/discord_message_retriever/internal/retrieve"
	"github.com/12932/discord_message_retriever/internal/topup"
	"github.com/12932/discord_message_retriever/internal/ui"
)

func newTopupCmd() *cobra.Command {
	var (
		noAppend       bool
		recheckAll     bool
		recheckThreads bool
		dataDir        string
		excl           excludeFlags
		emo            emoteFlags
		att            attachmentFlags
	)
	cmd := &cobra.Command{
		Use:   "topup <logfile>",
		Short: "Fetch only what has been posted since an existing log was taken",
		Long: `Fetch Discord messages posted since an existing JSONL log was taken. The log is its own
state file: each channel's newest recorded message id is the cursor, and by default the
new messages are appended into the log so the next run continues from them. Channels and
threads the log has never seen are discovered and read from their creation.

Exits 1 if any channel was left incomplete or discovery could not be completed, so
re-running until it exits 0 is safe and converges.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := emo.validate(); err != nil {
				return exitWith(1, err)
			}
			if err := att.validate(); err != nil {
				return exitWith(1, err)
			}
			// --data-dir moves every piece of machine-local state together: the identity and
			// cookies alongside the access backoff and thread schedule.
			client, err := connectFunc(dataDir)
			if err != nil {
				return exitWith(1, err)
			}
			defer client.Close()

			ctx, stop := interruptContext()
			defer stop()
			progress := ui.NewProgress()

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

			result, err := topup.Run(ctx, client, topup.Options{
				LogPath:        args[0],
				Append:         !noAppend,
				RecheckAll:     recheckAll,
				RecheckThreads: recheckThreads,
				DataDir:        dataDir,
				Exclude:        excl.filter(),
				Pipelines:      pipelines,
				Progress:       progress,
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
			progress.Stop()
			fmt.Fprintln(cmd.OutOrStdout(), strings.Join(result.Summary(), "\n"))

			// The downloads ran alongside the fetch; only the in-flight tail is left. On an
			// interrupt the unresolved jobs are saved instead of dropped - the log has already
			// taken their messages and the cursor with them, so no later top-up will ever see
			// these URLs again.
			var tail tailCounts
			var extras []string
			progress = ui.NewProgress()
			if attachmentPool != nil {
				tail.downloads = finishDownloads(attachmentPool, result.Interrupted, progress)
				if !result.Interrupted && !att.deferCompression {
					compressed, err := runCompressPhase(ctx, att, progress)
					if err != nil {
						progress.Stop()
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

			if result.WriterErr != nil {
				return exitWith(1, fmt.Errorf("output was NOT written: the writer could not use %s: %w", result.OutputPath, result.WriterErr))
			}
			ui.ReportOutputs(append(result.Outputs(), extras...))
			if result.Interrupted {
				return exitWith(exitInterrupted, nil)
			}
			if failed := tail.downloads[attachments.StatusFailed]; failed > 0 {
				return exitWith(1, fmt.Errorf("%d attachment download(s) failed. Re-run soon to retry them - CDN links expire about a day after they are issued", failed))
			}
			if failed := tail.compress[attachments.StatusFailed]; failed > 0 {
				return exitWith(1, fmt.Errorf("%d attachment(s) would not compress and stay spooled; retry with `dmr attachments compress`", failed))
			}
			if tail.emoteFailures > 0 {
				return exitWith(1, fmt.Errorf("%d emote/sticker download(s) failed. Re-run whenever suits, or point `dmr emotes download` at the log", tail.emoteFailures))
			}
			if result.Truncated() {
				return exitWith(1, fmt.Errorf("some channels are incomplete; re-run to finish them"))
			}
			if len(result.DiscoveryFailures) > 0 {
				return exitWith(1, fmt.Errorf("discovery was incomplete: channels or threads created since the log may be missing. Re-run to retry"))
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&noAppend, "no-append", false,
		"Write a separate dated logs/discord_topup_*.jsonl snapshot instead of appending into the log. A snapshot cannot be topped up from in turn, because it holds no record of the channels that had nothing new.")
	cmd.Flags().Bool("append", true, "Append into the log (the default); --no-append turns it off")
	cmd.Flags().BoolVar(&recheckAll, "recheck-all", false,
		"Ask about every channel, ignoring the access backoff, the dormancy schedule, and searching even channels that look idle. Use after regaining permissions.")
	cmd.Flags().BoolVar(&recheckThreads, "recheck-threads", false,
		"Check every thread this run, ignoring the dormancy schedule. Ordinary channels are always checked.")
	cmd.Flags().StringVar(&dataDir, "data-dir", backoff.DefaultDataDir,
		"Where the machine-local state lives - the request identity and cookies, the access backoff, and the thread re-check schedule. Safe to delete; costs one slow run.")
	att.add(cmd)
	emo.add(cmd)
	excl.add(cmd)
	return cmd
}
