// Package avif encodes decoded images to AVIF behind one small interface, so the compress
// stage can use either the built-in encoder (libavif and aom compiled to WebAssembly, run under
// wazero - pure Go, no cgo, no system library) or, when throughput matters more than a single
// static binary, the `avifenc` command from a system libavif.
package avif

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"image/png"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	gavif "github.com/gen2brain/avif"
)

// Encoder writes img as AVIF. Quality is 0-100; speed is libavif's 0 (slowest) to 10;
// threads is the encoder thread count, honoured where the backend can.
type Encoder interface {
	Encode(ctx context.Context, w *bytes.Buffer, img image.Image, quality, speed, threads int) error
	Name() string
}

// New picks an encoder by name: "builtin" or "avifenc".
func New(name string) (Encoder, error) {
	switch name {
	case "", "builtin":
		return Builtin{}, nil
	case "avifenc":
		path, err := exec.LookPath("avifenc")
		if err != nil {
			return nil, errors.New("--avif-encoder avifenc was requested but avifenc is not on PATH")
		}
		return &Avifenc{Path: path}, nil
	}
	return nil, fmt.Errorf("unknown AVIF encoder %q", name)
}

// Builtin is gen2brain/avif: libavif+aom under wazero. Each encode instantiates its own module,
// so it is safe to call from many goroutines at once. 4:2:0 chroma, as Pillow's plugin used.
type Builtin struct{}

// Name implements Encoder.
func (Builtin) Name() string { return "builtin" }

// Encode implements Encoder.
func (Builtin) Encode(_ context.Context, w *bytes.Buffer, img image.Image, quality, speed, _ int) error {
	return gavif.Encode(w, img, gavif.Options{
		Quality:           quality,
		QualityAlpha:      quality,
		Speed:             speed,
		ChromaSubsampling: image.YCbCrSubsampleRatio420,
	})
}

// Avifenc shells out to libavif's command-line encoder. The decoded image is handed over as a
// temporary PNG - lossless, so nothing is lost on the way - and the AVIF read back.
type Avifenc struct{ Path string }

// Name implements Encoder.
func (*Avifenc) Name() string { return "avifenc" }

// Encode implements Encoder.
func (a *Avifenc) Encode(ctx context.Context, w *bytes.Buffer, img image.Image, quality, speed, threads int) error {
	dir, err := os.MkdirTemp("", "dmr-avifenc-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	in := filepath.Join(dir, "in.png")
	out := filepath.Join(dir, "out.avif")
	fh, err := os.Create(in)
	if err != nil {
		return err
	}
	if err := png.Encode(fh, img); err != nil {
		fh.Close()
		return err
	}
	if err := fh.Close(); err != nil {
		return err
	}
	if threads < 1 {
		threads = 1
	}
	cmd := exec.CommandContext(ctx, a.Path,
		"-q", strconv.Itoa(quality), "-s", strconv.Itoa(speed), "-j", strconv.Itoa(threads),
		"--yuv", "420", "--ignore-exif", "--ignore-xmp", in, out)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		detail := strings.TrimSpace(stderr.String())
		if detail == "" {
			detail = err.Error()
		}
		return fmt.Errorf("avifenc: %s", lastLine(detail))
	}
	encoded, err := os.ReadFile(out)
	if err != nil {
		return err
	}
	_, err = w.Write(encoded)
	return err
}

func lastLine(s string) string {
	lines := strings.Split(s, "\n")
	return strings.TrimSpace(lines[len(lines)-1])
}
