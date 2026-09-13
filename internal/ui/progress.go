package ui

import (
	"io"
	"os"
	"sync"
	"sync/atomic"

	"github.com/vbauerster/mpb/v8"
	"github.com/vbauerster/mpb/v8/decor"
	"golang.org/x/term"
)

// Progress owns the terminal's progress bars. When stderr is not a terminal (CI, cron, a
// pipe) no bars are drawn and every method is a cheap no-op, so callers never branch on it.
type Progress struct {
	p       *mpb.Progress
	enabled bool
}

var (
	outputMu     sync.Mutex
	outputWriter io.Writer = os.Stderr
	baseOutput   io.Writer = os.Stderr
)

// output is where log lines go. The progress owner swaps it so lines print above the bars
// rather than through them.
func output() io.Writer {
	outputMu.Lock()
	defer outputMu.Unlock()
	return outputWriter
}

func setOutput(w io.Writer) {
	outputMu.Lock()
	defer outputMu.Unlock()
	outputWriter = w
}

// setBaseOutput fixes where logs go when no progress bars are running.
func setBaseOutput(w io.Writer) {
	outputMu.Lock()
	defer outputMu.Unlock()
	baseOutput = w
	outputWriter = w
}

func base() io.Writer {
	outputMu.Lock()
	defer outputMu.Unlock()
	return baseOutput
}

// NewProgress starts a progress container if stderr is an interactive terminal and
// DMR_NO_PROGRESS is unset. Call Stop when the run ends.
func NewProgress() *Progress {
	file, isFile := base().(*os.File)
	if os.Getenv("DMR_NO_PROGRESS") != "" || !isFile || !term.IsTerminal(int(file.Fd())) {
		return &Progress{}
	}
	p := mpb.New(mpb.WithOutput(file), mpb.WithAutoRefresh())
	setOutput(p)
	return &Progress{p: p, enabled: true}
}

// Stop finishes every bar and restores plain stderr logging.
func (pr *Progress) Stop() {
	if !pr.enabled {
		return
	}
	setOutput(base())
	pr.p.Shutdown()
}

// Bar is one progress bar. A zero total means "unknown": the bar counts up without a
// percentage until Done.
type Bar struct {
	b    *mpb.Bar
	text atomic.Pointer[string]
}

// Bar adds a bar titled title with the given total (0 for unknown).
func (pr *Progress) Bar(total int64, title string) *Bar {
	bar := &Bar{}
	empty := ""
	bar.text.Store(&empty)
	if !pr.enabled {
		return bar
	}
	statusDecor := decor.Any(func(decor.Statistics) string { return *bar.text.Load() })
	if total > 0 {
		bar.b = pr.p.New(total, mpb.BarStyle(),
			mpb.PrependDecorators(decor.Name(title+" "), decor.CountersNoUnit("%d / %d")),
			mpb.AppendDecorators(decor.Percentage(), decor.Name(" "), statusDecor),
		)
	} else {
		bar.b = pr.p.New(0, mpb.SpinnerStyle(),
			mpb.PrependDecorators(decor.Name(title+" "), decor.CurrentNoUnit("%d")),
			mpb.AppendDecorators(statusDecor),
		)
	}
	return bar
}

// Add advances the bar by n.
func (b *Bar) Add(n int) {
	if b.b != nil && n > 0 {
		b.b.IncrBy(n)
	}
}

// SetText replaces the status text shown beside the bar.
func (b *Bar) SetText(text string) {
	t := text
	b.text.Store(&t)
}

// SetTotal changes the total once it is known.
func (b *Bar) SetTotal(total int64) {
	if b.b != nil {
		b.b.SetTotal(total, false)
	}
}

// Done marks the bar complete whatever its count.
func (b *Bar) Done() {
	if b.b != nil {
		b.b.SetTotal(-1, true)
	}
}
