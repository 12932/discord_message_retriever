// Command dmr retrieves, tops up, diffs, and deletes Discord message logs, and manages the
// attachments and emotes those logs refer to. One binary, one subcommand per job.
package main

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"

	"github.com/12932/discord_message_retriever/internal/ui"
)

// version is stamped by the linker at release time (see Makefile / goreleaser).
var version = "dev"

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run executes the CLI and maps its outcome to a process exit code. Kept separate from
// main so tests can drive the whole command tree in-process.
func run(args []string, stdout, stderr io.Writer) int {
	ui.Setup(stderr, slog.LevelInfo)
	root := newRootCmd()
	root.SetArgs(args)
	root.SetOut(stdout)
	root.SetErr(stderr)
	if err := root.Execute(); err != nil {
		var exit *exitError
		if errors.As(err, &exit) {
			if exit.err != nil {
				fmt.Fprintln(stderr, exit.err)
			}
			return exit.code
		}
		// cobra has already printed usage for argument errors; anything else is ours.
		return 1
	}
	return 0
}

// exitError carries a specific process exit code out of a command. Every tool here has a
// documented exit-code contract (1 for "the run is not a full archive", for instance), so
// commands return one of these rather than calling os.Exit from deep inside.
type exitError struct {
	code int
	err  error
}

func (e *exitError) Error() string {
	if e.err == nil {
		return fmt.Sprintf("exit %d", e.code)
	}
	return e.err.Error()
}

func (e *exitError) Unwrap() error { return e.err }

// exitWith wraps err (which may be nil) in an exit code.
func exitWith(code int, err error) error { return &exitError{code: code, err: err} }
