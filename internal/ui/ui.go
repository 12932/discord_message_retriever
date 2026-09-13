// Package ui holds what every command shares at the terminal: the log format, the
// end-of-run report of where output landed, and human-readable sizes.
package ui

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Handler renders records the way loguru did - a timestamp, a padded level, the message,
// then any attributes as key=value - because the messages were written to be read in that
// shape and the tests grep for their text.
type Handler struct {
	mu    *sync.Mutex
	out   io.Writer
	level slog.Leveler
	attrs []slog.Attr
	now   func() time.Time
}

// NewHandler writes to out at or above level.
func NewHandler(out io.Writer, level slog.Leveler) *Handler {
	return &Handler{mu: &sync.Mutex{}, out: out, level: level, now: time.Now}
}

// Enabled implements slog.Handler.
func (h *Handler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.level.Level()
}

// Handle implements slog.Handler.
func (h *Handler) Handle(_ context.Context, r slog.Record) error {
	var b strings.Builder
	stamp := r.Time
	if stamp.IsZero() {
		stamp = h.now()
	}
	fmt.Fprintf(&b, "%s | %-7s | %s", stamp.Format("2006-01-02 15:04:05"), r.Level.String(), r.Message)
	for _, a := range h.attrs {
		writeAttr(&b, a)
	}
	r.Attrs(func(a slog.Attr) bool {
		writeAttr(&b, a)
		return true
	})
	b.WriteByte('\n')
	h.mu.Lock()
	defer h.mu.Unlock()
	out := h.out
	if out == nil {
		out = output()
	}
	_, err := io.WriteString(out, b.String())
	return err
}

func writeAttr(b *strings.Builder, a slog.Attr) {
	if a.Equal(slog.Attr{}) {
		return
	}
	fmt.Fprintf(b, " %s=%v", a.Key, a.Value)
}

// WithAttrs implements slog.Handler.
func (h *Handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	clone := *h
	clone.attrs = append(append([]slog.Attr{}, h.attrs...), attrs...)
	return &clone
}

// WithGroup implements slog.Handler. Groups are flattened; nothing here nests attributes.
func (h *Handler) WithGroup(string) slog.Handler { return h }

// Setup installs the handler as the default logger, writing to stderr so stdout stays clean
// for commands whose output is data. The handler is built with a nil writer, meaning
// "wherever ui currently points", which a running Progress redirects above its bars.
func Setup(stderr io.Writer, level slog.Level) {
	setBaseOutput(stderr)
	slog.SetDefault(slog.New(NewHandler(nil, level)))
}

// HumanSize renders a byte count as 575 B, 3.5 KiB, 230.1 MiB.
//
// Binary units, because that is what disks and file managers report; one decimal, because
// "230.1 MiB" answers the only question the sign-off exists to answer - roughly how big was
// the thing I just produced.
func HumanSize(size int64) string {
	const step = 1024.0
	value := float64(size)
	for _, unit := range []string{"B", "KiB", "MiB", "GiB", "TiB"} {
		if value < step || unit == "TiB" {
			if unit == "B" {
				return fmt.Sprintf("%d B", size)
			}
			return fmt.Sprintf("%s %s", withCommas(value), unit)
		}
		value /= step
	}
	return fmt.Sprintf("%d B", size)
}

// withCommas formats a float with one decimal and thousands separators, as Python's
// f"{size:,.1f}" did.
func withCommas(value float64) string {
	text := fmt.Sprintf("%.1f", value)
	dot := strings.IndexByte(text, '.')
	whole, frac := text[:dot], text[dot:]
	var b strings.Builder
	for i, digit := range whole {
		if i > 0 && (len(whole)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(digit)
	}
	b.WriteString(frac)
	return b.String()
}

// ReportOutputs logs where the run's output actually landed, as absolute paths - so there is
// no guessing which of several dated files was the one just written. Called on every exit
// path, including failures: a truncated run still wrote a file, and that is exactly when you
// need to know where it went.
func ReportOutputs(paths []string) {
	if len(paths) == 0 {
		slog.Warn("Run produced no output")
		return
	}
	for _, path := range paths {
		absolute, err := filepath.Abs(path)
		if err != nil {
			absolute = path
		}
		info, err := os.Stat(absolute)
		if err != nil {
			slog.Warn(fmt.Sprintf("Output missing: %s", absolute))
			continue
		}
		if info.IsDir() {
			count := 0
			entries, err := os.ReadDir(absolute)
			if err == nil {
				count = len(entries)
			}
			slog.Info(fmt.Sprintf("Attachments (%d file(s)): %s", count, absolute))
		} else {
			slog.Info(fmt.Sprintf("Log written (%s): %s", HumanSize(info.Size()), absolute))
		}
	}
}
