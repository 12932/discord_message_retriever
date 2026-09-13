package ui

import (
	"bytes"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestHumanSize(t *testing.T) {
	assert.Equal(t, "575 B", HumanSize(575))
	assert.Equal(t, "3.5 KiB", HumanSize(3584))
	assert.Equal(t, "230.1 MiB", HumanSize(241278976))
	assert.Equal(t, "1,023.0 GiB", HumanSize(1023<<30))
}

func TestHumanSizeUnits(t *testing.T) {
	assert.Equal(t, "1.0 TiB", HumanSize(1<<40))
	assert.Equal(t, "1,536.0 TiB", HumanSize(1536<<40))
}

func TestHandlerShape(t *testing.T) {
	var out bytes.Buffer
	logger := slog.New(NewHandler(&out, slog.LevelInfo))
	logger.Debug("hidden")
	logger.Info("Log written (3.5 KiB): /tmp/x.jsonl")
	logger.Warn("Skipping unparseable line", "line", 4)
	lines := bytes.Split(bytes.TrimSpace(out.Bytes()), []byte("\n"))
	assert.Len(t, lines, 2)
	assert.Contains(t, string(lines[0]), "| INFO    | Log written (3.5 KiB): /tmp/x.jsonl")
	assert.Contains(t, string(lines[1]), "| WARN    | Skipping unparseable line line=4")
}
