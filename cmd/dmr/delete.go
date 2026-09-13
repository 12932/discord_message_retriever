package main

import (
	"fmt"
	"log/slog"
	"strings"

	"github.com/spf13/cobra"

	"github.com/12932/discord_message_retriever/internal/backoff"
	"github.com/12932/discord_message_retriever/internal/deleter"
	"github.com/12932/discord_message_retriever/internal/ui"
)

func newDeleteCmd() *cobra.Command {
	var (
		confirm  bool
		delay    float64
		manifest string
		restart  bool
	)
	cmd := &cobra.Command{
		Use:   "delete <logfile> <user-id>...",
		Short: "Delete every logged message by the given users (preview unless --confirm)",
		Long: `Delete every logged message by one or more users, for honouring an erasure request.
Previews by default - a per-author and per-channel breakdown, the date span, and how
many carry attachments - and only deletes with --confirm.

Every outcome is written to a manifest (deleted_<user ids>.jsonl, or --manifest) as it
happens, and a re-run skips what is already settled there without touching the API, so
--confirm picks up exactly where it stopped. --delay is a floor, widened automatically
whenever Discord rate-limits a delete. Exits non-zero unless every targeted message is gone.

Deletion is irreversible, and Discord purges attachments along with the message, so the
log is the only record left afterwards. Top up first, or anything newer than your last
scrape survives.`,
		Args: cobra.MinimumNArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if delay < 0 {
				return exitWith(1, fmt.Errorf("--delay cannot be negative"))
			}
			logPath, userIDs := args[0], args[1:]
			targets, total, err := deleter.TargetsFromLog(logPath, userIDs)
			if err != nil {
				return exitWith(1, err)
			}
			if total == 0 {
				return exitWith(1, fmt.Errorf("no usable messages found in %s", logPath))
			}
			slog.Info(fmt.Sprintf("Log holds %d messages; %d match the given user(s)", total, len(targets)))

			manifestPath := manifest
			if manifestPath == "" {
				manifestPath = deleter.ManifestFilename(userIDs)
			}
			// Skipping settled messages is what makes an interrupted run cheap to continue: no
			// request, no rate limit, no waiting through work that is already done.
			if !restart {
				if done := deleter.AlreadyDone(manifestPath); len(done) > 0 {
					targets = deleter.Remaining(targets, done)
					slog.Info(fmt.Sprintf("%d already settled in %s; %d left to delete", len(done), manifestPath, len(targets)))
				}
			}

			if !confirm {
				fmt.Fprintln(cmd.OutOrStdout(), strings.Join(deleter.BuildPreview(targets, userIDs), "\n"))
				return nil
			}
			if len(targets) == 0 {
				slog.Info("Nothing left to delete")
				return nil
			}

			client, err := connectFunc(backoff.DefaultDataDir)
			if err != nil {
				return exitWith(1, err)
			}
			defer client.Close()

			ctx, stop := interruptContext()
			defer stop()
			progress := ui.NewProgress()
			result, err := deleter.RunDeletion(ctx, client, targets, delay, manifestPath, progress, nil)
			progress.Stop()
			if err != nil {
				return exitWith(1, err)
			}
			if result.Interrupted {
				return exitWith(exitInterrupted, nil)
			}
			fmt.Fprintln(cmd.OutOrStdout(), strings.Join(deleter.BuildSummary(result.Counts, manifestPath), "\n"))

			// Anything short of "every targeted message is gone" must exit non-zero: a false
			// success here means someone's messages quietly continue to exist.
			if result.Aborted != "" {
				return exitWith(1, fmt.Errorf("stopped early: the token was rejected. Fix DISCORD_TOKEN and re-run"))
			}
			if failed := result.Counts[deleter.StatusFailed]; failed > 0 {
				return exitWith(1, fmt.Errorf("%d deletion(s) failed; re-run to retry them", failed))
			}
			if denied := result.Counts[deleter.StatusNoAccess]; denied > 0 {
				return exitWith(1, fmt.Errorf("%d message(s) could not be deleted for lack of permission. They still exist - re-run once access is restored", denied))
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&confirm, "confirm", false, "Actually delete. Without this, the run only reports what it would do.")
	cmd.Flags().Float64Var(&delay, "delay", deleter.DefaultDelay, "Seconds between deletions to start with. A floor: the run slows itself further whenever Discord rate limits it.")
	cmd.Flags().StringVar(&manifest, "manifest", "", "Record of what has been deleted, also used to resume (default: deleted_<user ids>.jsonl)")
	cmd.Flags().BoolVar(&restart, "restart", false, "Ignore the existing manifest and re-check every message from the beginning")
	return cmd
}
