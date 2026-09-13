package main

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every command from the old-to-new mapping table must be reachable. This is the one test
// that guards the CLI surface as a whole; each subcommand's behaviour is tested in its own
// package.
func TestHelpListsEveryCommand(t *testing.T) {
	var out, errOut bytes.Buffer
	code := run([]string{"--help"}, &out, &errOut)
	require.Equal(t, 0, code, errOut.String())
	for _, name := range []string{"retrieve", "topup", "diff", "delete", "attachments", "emotes", "export", "version"} {
		assert.Contains(t, out.String(), name)
	}
}

func TestNestedCommandsExist(t *testing.T) {
	cases := map[string][]string{
		"attachments": {"rescue", "compress", "reindex", "verify"},
		"emotes":      {"download"},
		"export":      {"text"},
	}
	for parent, children := range cases {
		var out, errOut bytes.Buffer
		code := run([]string{parent, "--help"}, &out, &errOut)
		require.Equal(t, 0, code, errOut.String())
		for _, child := range children {
			assert.Contains(t, out.String(), child, "%s should list %s", parent, child)
		}
	}
}

func TestVersion(t *testing.T) {
	var out, errOut bytes.Buffer
	code := run([]string{"version"}, &out, &errOut)
	require.Equal(t, 0, code)
	assert.Equal(t, version+"\n", out.String())
}

func TestBareInvocationShowsHelp(t *testing.T) {
	var out, errOut bytes.Buffer
	code := run(nil, &out, &errOut)
	assert.Equal(t, 0, code)
	assert.Contains(t, out.String(), "Usage:")
}

func TestUnknownCommandFails(t *testing.T) {
	var out, errOut bytes.Buffer
	code := run([]string{"frobnicate"}, &out, &errOut)
	assert.Equal(t, 1, code)
}

func TestExitErrorCarriesCode(t *testing.T) {
	err := exitWith(3, nil)
	assert.Equal(t, "exit 3", err.Error())
	var exit *exitError
	require.ErrorAs(t, err, &exit)
	assert.Equal(t, 3, exit.code)
}
