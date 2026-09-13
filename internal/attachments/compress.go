package attachments

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	// Decoders register themselves with image.Decode. Everything the compress stage can read
	// natively is listed here; anything else gets ffmpeg's second chance.
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"

	_ "github.com/gen2brain/avif"
	_ "golang.org/x/image/bmp"
	_ "golang.org/x/image/tiff"
	_ "golang.org/x/image/webp"

	"github.com/12932/discord_message_retriever/internal/attachments/avif"
	"github.com/12932/discord_message_retriever/internal/ui"
)

// CompressDeps are the outward-facing pieces of the compress stage.
type CompressDeps struct {
	Encoder avif.Encoder   // nil means the built-in encoder
	Frames  FrameExtractor // nil means ffmpeg
}

func (d CompressDeps) withDefaults() CompressDeps {
	if d.Encoder == nil {
		d.Encoder = avif.Builtin{}
	}
	if d.Frames == nil {
		d.Frames = FFmpeg{}
	}
	return d
}

// Decode reads raw with every registered decoder. Animated GIFs decode to their first frame,
// which is the thumbnail an archive wants. Alpha is preserved where present; the encoder
// widens palette and grey images itself.
func Decode(raw []byte) (image.Image, error) {
	img, _, err := image.Decode(bytes.NewReader(raw))
	return img, err
}

// encodeAVIF decodes raw and writes it to destination as AVIF, atomically. The encode lands in
// a staging file and only a completed one is published: a final name must never hold a torso.
// EXIF is not carried into the output by construction - Go's decoders drop it, and the
// encoder writes none - so GPS coordinates on phone uploads are not preserved.
func encodeAVIF(ctx context.Context, raw []byte, destination string, settings Settings, encoder avif.Encoder) error {
	img, err := Decode(raw)
	if err != nil {
		return err
	}
	var encoded bytes.Buffer
	if err := encoder.Encode(ctx, &encoded, img, settings.Quality, settings.Speed, max(settings.MaxThreads, 1)); err != nil {
		return err
	}
	if encoded.Len() == 0 {
		return errors.New("encoder produced no bytes")
	}
	_, err = WriteBytes(encoded.Bytes(), destination)
	return err
}

// encodeOrReason AVIF-encodes raw into destination. Returns "" on success, or a description of
// why it could not be done. The native decoders get first go; ffmpeg is tried on the same
// bytes afterwards, since it reads plenty of formats they will not (HEIC, animated WebP).
func encodeOrReason(ctx context.Context, raw []byte, destination string, settings Settings, deps CompressDeps) string {
	err := encodeAVIF(ctx, raw, destination, settings, deps.Encoder)
	if err == nil {
		return ""
	}
	reason := err.Error()
	if settings.HaveFFmpeg {
		frame, ferr := deps.Frames.FirstFramePNG(ctx, "", raw)
		if ferr != nil {
			return reason + "; ffmpeg: " + ferr.Error()
		}
		if err := encodeAVIF(ctx, frame, destination, settings, deps.Encoder); err == nil {
			return ""
		} else {
			reason = err.Error()
		}
	}
	return reason
}

// CompressResult is one spool entry's outcome.
type CompressResult struct {
	SpoolFile string
	Status    Status
	Detail    string
}

// CompressSpooled encodes one spooled download into outdir, deleting the spool copy once its
// fate is settled. The spool file is removed only after its bytes exist under a final name,
// so an interrupt at any point loses nothing and a re-run converges.
func CompressSpooled(ctx context.Context, spoolFile, outdir string, settings Settings, deps CompressDeps) CompressResult {
	deps = deps.withDefaults()
	digest := filepath.Base(spoolFile)
	raw, err := os.ReadFile(spoolFile)
	if err != nil {
		return CompressResult{SpoolFile: spoolFile, Status: StatusFailed, Detail: err.Error()}
	}
	// The suffix a kept-original would take, from the bytes rather than any filename - the
	// spool entry has no filename left to consult, by design.
	sourceExt := SniffExtension(raw)

	// Both candidates, not just the AVIF: a spool entry whose kept-original blob already
	// exists would otherwise be re-encoded on every sweep, forever, failing identically.
	if _, ok := ResolveBlob(digest, sourceExt, outdir); ok {
		// An earlier run stored these bytes but was stopped before the delete.
		_ = os.Remove(spoolFile)
		return CompressResult{SpoolFile: spoolFile, Status: StatusExists}
	}

	reason := encodeOrReason(ctx, raw, BlobPath(digest, ".avif", outdir), settings, deps)
	if reason == "" {
		_ = os.Remove(spoolFile)
		return CompressResult{SpoolFile: spoolFile, Status: StatusOK}
	}
	if ctx.Err() != nil {
		// Interrupted mid-encode: leave the spool entry for the next run.
		return CompressResult{SpoolFile: spoolFile, Status: StatusFailed, Detail: ctx.Err().Error()}
	}

	// Fail safe. The link these bytes came from is long dead, so a conversion that will not
	// work is no reason to lose the attachment: store them whole, under their own extension,
	// and never retry it.
	if _, err := WriteBytes(raw, BlobPath(digest, sourceExt, outdir)); err != nil {
		return CompressResult{SpoolFile: spoolFile, Status: StatusFailed, Detail: err.Error()}
	}
	_ = os.Remove(spoolFile)
	return CompressResult{SpoolFile: spoolFile, Status: StatusOriginal, Detail: reason}
}

// SweepStalePartials deletes staging files old enough that no live writer could still own
// them. Under content addressing the leftovers are anonymous - the name is a hash, not a
// message id - so nothing else could ever work out what they were or remove them.
func SweepStalePartials(dir string, maxAge time.Duration) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	cutoff := time.Now().Add(-maxAge)
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".part") {
			continue
		}
		if info, err := e.Info(); err == nil && info.ModTime().Before(cutoff) {
			_ = os.Remove(filepath.Join(dir, e.Name()))
		}
	}
}

// RunCompressPhase encodes everything in the spool into outdir, leaving the spool empty.
//
// Fully resumable: nothing here touches the network, spool files are deleted only after their
// bytes exist under a final name, and a cancelled context stops new encodes being started -
// re-running (or `dmr attachments compress` later) picks up exactly where this stopped.
func RunCompressPhase(ctx context.Context, outdir string, settings Settings, deps CompressDeps, progress *ui.Progress) map[Status]int {
	counts := map[Status]int{}
	SweepStalePartials(SpoolDir(outdir), StalePartialAge)
	files := SpooledFiles(outdir)
	if len(files) == 0 {
		return counts
	}
	if progress == nil {
		progress = &ui.Progress{}
	}
	deps = deps.withDefaults()

	workers := settings.Workers
	if workers <= 0 {
		workers = runtime.NumCPU()
	}
	workers = max(1, min(workers, len(files)))
	_ = os.MkdirAll(outdir, 0o755)
	slog.Info(fmt.Sprintf("Compressing %d spooled attachment(s) into %s using %d worker(s) (%s encoder)", len(files), outdir, workers, deps.Encoder.Name()))

	bar := progress.Bar(int64(len(files)), "Compressing")
	defer bar.Done()

	jobs := make(chan string)
	results := make(chan CompressResult)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for path := range jobs {
				results <- CompressSpooled(ctx, path, outdir, settings, deps)
			}
		}()
	}
	go func() {
		defer close(jobs)
		for _, path := range files {
			select {
			case jobs <- path:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() {
		wg.Wait()
		close(results)
	}()

	for res := range results {
		counts[res.Status]++
		switch res.Status {
		case StatusOriginal:
			// Kept, not lost - but worth saying out loud, since it is the one case where an
			// attachment does not get compressed.
			slog.Info(fmt.Sprintf("Kept %s uncompressed; would not convert (%s)", filepath.Base(res.SpoolFile), res.Detail))
		case StatusFailed:
			slog.Warn(fmt.Sprintf("Could not compress %s: %s", res.SpoolFile, res.Detail))
		}
		bar.Add(1)
	}
	// Drop an emptied spool directory, so a finished archive leaves no residue.
	_ = os.Remove(SpoolDir(outdir))
	return counts
}
