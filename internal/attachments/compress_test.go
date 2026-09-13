package attachments

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/color"
	"image/gif"
	"image/png"
	"os"
	"path/filepath"
	"testing"
	"time"

	gavif "github.com/gen2brain/avif"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func compressSettings() Settings {
	return Settings{Quality: 40, Speed: 8, MaxThreads: 1, HaveFFmpeg: false}
}

func spoolBytes(t *testing.T, store string, raw []byte) string {
	t.Helper()
	path := SpoolPath(DigestOf(raw), store)
	_, err := WriteBytes(raw, path)
	require.NoError(t, err)
	return path
}

func TestASpooledImageIsEncodedToAVIFAndTheSpoolEntryRemoved(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	raw := pngBytes(32, 24)
	spool := spoolBytes(t, store, raw)

	res := CompressSpooled(ctx, spool, store, compressSettings(), CompressDeps{})
	assert.Equal(t, StatusOK, res.Status, res.Detail)
	blob, ok := ResolveBlob(DigestOf(raw), ".png", store)
	require.True(t, ok)
	assert.True(t, filepath.Ext(blob) == ".avif")
	encoded, _ := os.ReadFile(blob)
	assert.Contains(t, string(encoded[4:12]), "ftyp", "a real AVIF container")
	_, err := os.Stat(spool)
	assert.True(t, os.IsNotExist(err), "the spool entry is deleted once the blob exists")

	decoded, err := gavif.Decode(bytes.NewReader(encoded))
	require.NoError(t, err)
	assert.Equal(t, image.Rect(0, 0, 32, 24), decoded.Bounds())
}

func TestBytesThatWillNotConvertAreKeptAsOriginal(t *testing.T) {
	// The link these bytes came from is long dead by compression time, so discarding them
	// would lose the attachment permanently.
	store := filepath.Join(t.TempDir(), "store")
	raw := []byte("this is not an image at all, but it was posted as one")
	spool := spoolBytes(t, store, raw)

	res := CompressSpooled(ctx, spool, store, compressSettings(), CompressDeps{})
	assert.Equal(t, StatusOriginal, res.Status)
	assert.NotEmpty(t, res.Detail, "the reason is reported")
	blob, ok := ResolveBlob(DigestOf(raw), ".bin", store)
	require.True(t, ok)
	assert.Equal(t, ".bin", filepath.Ext(blob), "the honest suffix when nothing can identify the bytes")
	stored, _ := os.ReadFile(blob)
	assert.Equal(t, raw, stored, "stored byte for byte")
	_, err := os.Stat(spool)
	assert.True(t, os.IsNotExist(err), "a kept original counts as done")

	// A later sweep must not retry a conversion that is never going to work.
	spool = spoolBytes(t, store, raw)
	res = CompressSpooled(ctx, spool, store, compressSettings(), CompressDeps{})
	assert.Equal(t, StatusExists, res.Status)
	_, err = os.Stat(spool)
	assert.True(t, os.IsNotExist(err))
}

func TestAnAlreadyStoredBlobJustClearsTheSpool(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	raw := pngBytes(4, 4)
	spool := spoolBytes(t, store, raw)
	_, err := WriteBytes([]byte("pretend avif"), BlobPath(DigestOf(raw), ".avif", store))
	require.NoError(t, err)
	res := CompressSpooled(ctx, spool, store, compressSettings(), CompressDeps{})
	assert.Equal(t, StatusExists, res.Status)
	_, err = os.Stat(spool)
	assert.True(t, os.IsNotExist(err))
}

func TestFFmpegGetsASecondChanceOnBytesTheDecodersRefuse(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	raw := []byte("HEIC-ish bytes the native decoders cannot read")
	spool := spoolBytes(t, store, raw)
	frames := &fakeFrames{frame: pngBytes(6, 6)}
	settings := compressSettings()
	settings.HaveFFmpeg = true

	res := CompressSpooled(ctx, spool, store, settings, CompressDeps{Frames: frames})
	assert.Equal(t, StatusOK, res.Status, res.Detail)
	assert.Equal(t, 1, frames.calls)
	_, ok := ResolveBlob(DigestOf(raw), ".bin", store)
	assert.True(t, ok, "the blob is keyed by the spooled bytes, not by the frame")

	// When ffmpeg also fails, the original is kept and both reasons reported.
	raw2 := []byte("still not an image")
	spool2 := spoolBytes(t, store, raw2)
	res = CompressSpooled(ctx, spool2, store, settings, CompressDeps{Frames: &fakeFrames{err: errors.New("Invalid data found")}})
	assert.Equal(t, StatusOriginal, res.Status)
	assert.Contains(t, res.Detail, "ffmpeg: Invalid data found")
}

func TestAlphaIsPreserved(t *testing.T) {
	img := image.NewNRGBA(image.Rect(0, 0, 8, 8))
	for y := 0; y < 8; y++ {
		for x := 0; x < 8; x++ {
			img.Set(x, y, color.NRGBA{R: 200, G: 40, B: 40, A: 128})
		}
	}
	var buf bytes.Buffer
	require.NoError(t, png.Encode(&buf, img))
	store := filepath.Join(t.TempDir(), "store")
	spool := spoolBytes(t, store, buf.Bytes())
	res := CompressSpooled(ctx, spool, store, compressSettings(), CompressDeps{})
	require.Equal(t, StatusOK, res.Status, res.Detail)
	blob, _ := ResolveBlob(DigestOf(buf.Bytes()), ".png", store)
	encoded, _ := os.ReadFile(blob)
	decoded, err := gavif.Decode(bytes.NewReader(encoded))
	require.NoError(t, err)
	_, _, _, a := decoded.At(4, 4).RGBA()
	assert.Less(t, a, uint32(0xffff), "alpha survived the encode")
}

func TestAnAnimatedGIFIsReducedToItsFirstFrame(t *testing.T) {
	anim := &gif.GIF{}
	palette := color.Palette{color.Black, color.White}
	for i := 0; i < 3; i++ {
		frame := image.NewPaletted(image.Rect(0, 0, 10, 10), palette)
		for y := 0; y < 10; y++ {
			for x := 0; x < 10; x++ {
				frame.SetColorIndex(x, y, uint8(i%2))
			}
		}
		anim.Image = append(anim.Image, frame)
		anim.Delay = append(anim.Delay, 10)
	}
	var buf bytes.Buffer
	require.NoError(t, gif.EncodeAll(&buf, anim))
	img, err := Decode(buf.Bytes())
	require.NoError(t, err)
	r, g, b, _ := img.At(5, 5).RGBA()
	assert.Equal(t, uint32(0), r+g+b, "frame 0 is black; frame 1 would be white")
}

func TestRunCompressPhaseSweepsTheSpoolAndRemovesTheDirectory(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	spoolBytes(t, store, pngBytes(3, 3))
	spoolBytes(t, store, pngBytes(5, 7))
	spoolBytes(t, store, []byte("garbage that will be kept"))
	// A fresh .part is left alone; a stale one is swept.
	stale := filepath.Join(SpoolDir(store), "old.part")
	require.NoError(t, os.WriteFile(stale, []byte("x"), 0o644))
	require.NoError(t, os.Chtimes(stale, time.Now().Add(-2*time.Hour), time.Now().Add(-2*time.Hour)))

	settings := compressSettings()
	settings.Workers = 2
	counts := RunCompressPhase(ctx, store, settings, CompressDeps{}, nil)
	assert.Equal(t, 2, counts[StatusOK])
	assert.Equal(t, 1, counts[StatusOriginal])
	assert.Empty(t, SpooledFiles(store))
	_, err := os.Stat(SpoolDir(store))
	assert.True(t, os.IsNotExist(err), "a finished archive leaves no spool residue")
	_, err = os.Stat(stale)
	assert.True(t, os.IsNotExist(err))

	// Nothing to do is not an error and creates nothing.
	assert.Empty(t, RunCompressPhase(ctx, filepath.Join(t.TempDir(), "empty"), settings, CompressDeps{}, nil))
}

func TestACancelledCompressPhaseLeavesTheRestSpooled(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	for i := 1; i <= 6; i++ {
		spoolBytes(t, store, pngBytes(i, i))
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	settings := compressSettings()
	settings.Workers = 1
	counts := RunCompressPhase(cancelled, store, settings, CompressDeps{}, nil)
	total := 0
	for _, n := range counts {
		total += n
	}
	assert.LessOrEqual(t, counts[StatusOK], 1, "at most the encode already handed to a worker")
	assert.GreaterOrEqual(t, len(SpooledFiles(store)), 5, "the rest stays for the next run")
	_ = total
}

// TestBenchmarkEncode measures the shipped settings on IMG_2668.jpg when it is present. Opt in
// with DMR_BENCHMARK=1; it is slow and machine-dependent, so it stays out of the default run.
func TestBenchmarkEncode(t *testing.T) {
	if os.Getenv("DMR_BENCHMARK") == "" {
		t.Skip("set DMR_BENCHMARK=1 to run the encode benchmark")
	}
	raw, err := os.ReadFile(filepath.Join("..", "..", "IMG_2668.jpg"))
	if err != nil {
		t.Skip("IMG_2668.jpg not present")
	}
	store := filepath.Join(t.TempDir(), "store")
	spool := spoolBytes(t, store, raw)
	start := time.Now()
	res := CompressSpooled(ctx, spool, store, Settings{Quality: DefaultQuality, Speed: DefaultSpeed, MaxThreads: 1}, CompressDeps{})
	elapsed := time.Since(start)
	require.Equal(t, StatusOK, res.Status, res.Detail)
	blob, _ := ResolveBlob(DigestOf(raw), ".jpg", store)
	info, _ := os.Stat(blob)
	t.Logf("encoded %d -> %d bytes (%.1fx) in %s at quality %d speed %d", len(raw), info.Size(), float64(len(raw))/float64(info.Size()), elapsed, DefaultQuality, DefaultSpeed)
}
