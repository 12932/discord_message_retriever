package main

import (
	"errors"
	"fmt"

	"github.com/spf13/cobra"
)

// The exit code a stub returns until its task lands. Distinct from 1, which every real
// command uses to mean "the run did not fully succeed".
const exitNotImplemented = 2

var errNotImplemented = errors.New("not yet implemented")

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

// stub returns a RunE that reports the command as not yet implemented. Each task in the
// port replaces one of these with the real implementation.
func stub() func(*cobra.Command, []string) error {
	return func(cmd *cobra.Command, _ []string) error {
		return exitWith(exitNotImplemented, fmt.Errorf("%s: %w", cmd.CommandPath(), errNotImplemented))
	}
}

func newRetrieveCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "retrieve <id> <guild|channel|dm>",
		Short: "Retrieve messages from a guild, channel, or DM into a new log",
		Args:  cobra.ExactArgs(2),
		RunE:  stub(),
	}
}

func newTopupCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "topup <logfile>",
		Short: "Fetch only what has been posted since an existing log was taken",
		Args:  cobra.ExactArgs(1),
		RunE:  stub(),
	}
}

func newDiffCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "diff <logfile>",
		Short: "Report logged messages that have since been deleted or edited",
		Args:  cobra.ExactArgs(1),
		RunE:  stub(),
	}
}

func newDeleteCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "delete <logfile> <user-id>...",
		Short: "Delete every logged message by the given users (preview unless --confirm)",
		Args:  cobra.MinimumNArgs(2),
		RunE:  stub(),
	}
}

func newAttachmentsCmd() *cobra.Command {
	parent := &cobra.Command{
		Use:   "attachments",
		Short: "Manage the content-addressed attachment store",
		RunE:  func(cmd *cobra.Command, _ []string) error { return cmd.Help() },
	}
	parent.AddCommand(
		&cobra.Command{
			Use:   "rescue <jobfile>",
			Short: "Fetch attachments recorded in a .rescue.jsonl or .failed.jsonl file",
			Args:  cobra.ExactArgs(1),
			RunE:  stub(),
		},
		&cobra.Command{
			Use:   "compress",
			Short: "Encode spooled originals to AVIF; resumable, converges to an empty spool",
			Args:  cobra.NoArgs,
			RunE:  stub(),
		},
		&cobra.Command{
			Use:   "reindex",
			Short: "Add index entries for legacy <message_id>_<attachment_id> files",
			Args:  cobra.NoArgs,
			RunE:  stub(),
		},
		&cobra.Command{
			Use:   "verify",
			Short: "Check that the attachment index and the blob store agree",
			Args:  cobra.NoArgs,
			RunE:  stub(),
		},
	)
	return parent
}

func newEmotesCmd() *cobra.Command {
	parent := &cobra.Command{
		Use:   "emotes",
		Short: "Manage downloaded custom emotes and stickers",
		RunE:  func(cmd *cobra.Command, _ []string) error { return cmd.Help() },
	}
	parent.AddCommand(&cobra.Command{
		Use:   "download <logfile>",
		Short: "Download the emotes and stickers a log refers to (no token needed)",
		Args:  cobra.ExactArgs(1),
		RunE:  stub(),
	})
	return parent
}

func newExportCmd() *cobra.Command {
	parent := &cobra.Command{
		Use:   "export",
		Short: "Render a JSONL log in another format",
		RunE:  func(cmd *cobra.Command, _ []string) error { return cmd.Help() },
	}
	parent.AddCommand(&cobra.Command{
		Use:   "text <logfile>",
		Short: "Render a log as the plain-text format, sorted by message id",
		Args:  cobra.ExactArgs(1),
		RunE:  stub(),
	})
	return parent
}
