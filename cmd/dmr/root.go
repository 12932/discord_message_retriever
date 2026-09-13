package main

import (
	"fmt"

	"github.com/spf13/cobra"
)

func newRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "dmr",
		Short: "Retrieve, top up, diff, and delete Discord message logs",
		Long: `dmr archives Discord messages as JSONL (optionally zstd-compressed), grows those
archives incrementally, and manages the attachments, emotes and stickers they refer to.

The Discord token is read from the DISCORD_TOKEN environment variable.`,
		SilenceUsage:  true,
		SilenceErrors: true,
		// Bare "dmr" prints help rather than complaining about a missing subcommand.
		RunE: func(cmd *cobra.Command, _ []string) error { return cmd.Help() },
	}

	root.AddCommand(
		newVersionCmd(),
		newRetrieveCmd(),
		newTopupCmd(),
		newDiffCmd(),
		newDeleteCmd(),
		newAttachmentsCmd(),
		newEmotesCmd(),
		newExportCmd(),
	)
	return root
}

func newVersionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print the dmr version",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			_, err := fmt.Fprintln(cmd.OutOrStdout(), version)
			return err
		},
	}
}
