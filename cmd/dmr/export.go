package main

import (
	"fmt"
	"log/slog"
	"os"

	"github.com/spf13/cobra"

	"github.com/12932/discord_message_retriever/internal/export"
	"github.com/12932/discord_message_retriever/internal/ui"
)

func newExportCmd() *cobra.Command {
	parent := &cobra.Command{
		Use:   "export",
		Short: "Render a JSONL log in another format",
		RunE:  func(cmd *cobra.Command, _ []string) error { return cmd.Help() },
	}
	parent.AddCommand(newExportTextCmd())
	return parent
}

func newExportTextCmd() *cobra.Command {
	var output string
	cmd := &cobra.Command{
		Use:   "text <logfile>",
		Short: "Render a log as the plain-text format, sorted by message id",
		Long: `Render a JSONL log (plain or .zst) as one text line per message:

  [2023-12-30 00:00:01 UTC] #<channel> <author id> username#discriminator: content [attachment urls]

Lines are merged across channels in chronological order. A log does not record channel
names, so the channel id stands in for the name. Writes to stdout unless --output is given.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			out := cmd.OutOrStdout()
			var file *os.File
			if output != "" {
				fh, err := os.Create(output)
				if err != nil {
					return exitWith(1, err)
				}
				file = fh
				out = fh
			}
			count, err := export.Text(args[0], out, nil)
			if file != nil {
				if closeErr := file.Close(); err == nil {
					err = closeErr
				}
			}
			if err != nil {
				return exitWith(1, err)
			}
			if file != nil {
				slog.Info(fmt.Sprintf("Rendered %d message(s)", count))
				ui.ReportOutputs([]string{output})
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&output, "output", "", "Write the text to this file instead of stdout")
	return cmd
}
