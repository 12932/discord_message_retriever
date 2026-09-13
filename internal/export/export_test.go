package export

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/12932/discord_message_retriever/internal/logfile"
)

func fixture(name string) string { return filepath.Join("..", "..", "testdata", "logs", name) }

func TestTextMatchesThePythonRendering(t *testing.T) {
	golden, err := os.ReadFile(fixture("sample.txt"))
	require.NoError(t, err)

	for _, name := range []string{"sample.jsonl", "sample.jsonl.zst"} {
		var out bytes.Buffer
		count, err := Text(fixture(name), &out, nil)
		require.NoError(t, err, name)
		assert.Equal(t, 7, count)
		assert.Equal(t, string(golden), out.String(), name)
	}
}

func TestTextUsesSuppliedChannelNames(t *testing.T) {
	var out bytes.Buffer
	_, err := Text(fixture("sample.jsonl"), &out, map[string]string{"100000000000000001": "general"})
	require.NoError(t, err)
	assert.Contains(t, out.String(), "] #general <")
	assert.Contains(t, out.String(), "] #100000000000000002 <", "unnamed channels keep their id")
}

func TestTextLineIsDefensive(t *testing.T) {
	// The old code crashed on a message without an author; one odd line is the right cost.
	m := logfile.Message{Raw: []byte(`{"id":"1190444142690304001","channel_id":"1","content":"x"}`), ID: 1190444142690304001, ChannelID: "1"}
	line := TextLine(m, "general")
	assert.Equal(t, "[2023-12-30 00:00:01 UTC] #general <Unknown> Unknown#0000: x", line)

	broken := logfile.Message{Raw: []byte(`{"id":"1190444142690304001","channel_id":"1","author":"not an object"}`), ID: 1190444142690304001, ChannelID: "1"}
	assert.Contains(t, TextLine(broken, "general"), "#general")
}

func TestTextReportsAnEmptyLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "empty.jsonl")
	require.NoError(t, os.WriteFile(path, []byte("junk\n"), 0o644))
	_, err := Text(path, &bytes.Buffer{}, nil)
	assert.ErrorIs(t, err, logfile.ErrNoMessages)
}
