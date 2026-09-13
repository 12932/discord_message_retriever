package main

import (
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/12932/discord_message_retriever/internal/backoff"
	"github.com/12932/discord_message_retriever/internal/differ"
	"github.com/12932/discord_message_retriever/internal/ui"
)

func newDiffCmd() *cobra.Command {
	var output string
	cmd := &cobra.Command{
		Use:   "diff <logfile>",
		Short: "Report logged messages that have since been deleted or edited",
		Long: `Diff a JSONL log (plain or .zst) against the guild as it is now, listing every logged
message that has since disappeared. Channels that cannot be fully re-read - a 403, a deleted
channel, an API failure part way through - are reported as UNVERIFIED and their messages are
NOT counted as missing. Edits are listed separately from deletions.

Exits 1 when something is genuinely missing, so it can be run from cron.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if info, err := os.Stat(args[0]); err != nil || info.IsDir() {
				return exitWith(1, fmt.Errorf("no such file: %s", args[0]))
			}
			client, err := connectFunc(backoff.DefaultDataDir)
			if err != nil {
				return exitWith(1, err)
			}
			defer client.Close()

			ctx, stop := interruptContext()
			defer stop()
			progress := ui.NewProgress()
			result, err := differ.Run(ctx, client, args[0], progress, time.Now())
			progress.Stop()
			if err != nil {
				if ctx.Err() != nil {
					return exitWith(exitInterrupted, nil)
				}
				return exitWith(1, err)
			}
			slog.Info(fmt.Sprintf("Loaded %d messages across %d channel(s)", result.LoggedTotal, len(result.Reports)))
			text := strings.Join(result.Lines, "\n")
			fmt.Fprintln(cmd.OutOrStdout(), text)
			if output != "" {
				if err := os.WriteFile(output, []byte(text+"\n"), 0o644); err != nil {
					return exitWith(1, err)
				}
				slog.Info("Report written to " + output)
			}
			if result.AnyMissing() {
				return exitWith(1, nil)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&output, "output", "", "Also write the report to this file")
	return cmd
}
