package avif

import (
	"bytes"
	"context"
	"image"
	"image/color"
	"os/exec"
	"testing"

	gavif "github.com/gen2brain/avif"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func sample() image.Image {
	img := image.NewNRGBA(image.Rect(0, 0, 16, 12))
	for y := 0; y < 12; y++ {
		for x := 0; x < 16; x++ {
			img.Set(x, y, color.NRGBA{uint8(x * 16), uint8(y * 20), 90, 255})
		}
	}
	return img
}

func TestNewPicksAnEncoder(t *testing.T) {
	enc, err := New("")
	require.NoError(t, err)
	assert.Equal(t, "builtin", enc.Name())
	enc, err = New("builtin")
	require.NoError(t, err)
	assert.Equal(t, "builtin", enc.Name())
	_, err = New("magick")
	assert.Error(t, err)
}

func TestBuiltinEncodesADecodableAVIF(t *testing.T) {
	var buf bytes.Buffer
	require.NoError(t, Builtin{}.Encode(context.Background(), &buf, sample(), 40, 8, 1))
	decoded, err := gavif.Decode(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	assert.Equal(t, image.Rect(0, 0, 16, 12), decoded.Bounds())
}

func TestAvifencEncodesWhenInstalled(t *testing.T) {
	if _, err := exec.LookPath("avifenc"); err != nil {
		t.Skip("avifenc not on PATH")
	}
	enc, err := New("avifenc")
	require.NoError(t, err)
	assert.Equal(t, "avifenc", enc.Name())
	var buf bytes.Buffer
	require.NoError(t, enc.Encode(context.Background(), &buf, sample(), 40, 8, 1))
	decoded, err := gavif.Decode(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	assert.Equal(t, image.Rect(0, 0, 16, 12), decoded.Bounds())
}

func TestAvifencReportsAMissingBinaryClearly(t *testing.T) {
	enc := &Avifenc{Path: "/nonexistent/avifenc"}
	var buf bytes.Buffer
	err := enc.Encode(context.Background(), &buf, sample(), 40, 8, 1)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "avifenc")
}
