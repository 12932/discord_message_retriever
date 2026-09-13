package logfile

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/klauspost/compress/zstd"
)

// The zstd container, just far enough to walk frame boundaries (RFC 8878). A frame's
// compressed size is not recorded anywhere, so the only way to find where one ends is to
// step over its block headers - which carry their sizes - without decompressing anything.
//
// This matters for one reason: a killed run leaves a torn final frame, and a decoder that
// meets a torn frame *mid-stream* cannot resynchronise, so every frame appended after it
// would be unreadable. Truncating the tear away before appending is what keeps a log that
// has been killed and then topped up readable to its end.

const (
	zstdMagic          = 0xFD2FB528
	skippableMagicMask = 0xFFFFFFF0
	skippableMagic     = 0x184D2A50
)

var errTornFrame = errors.New("torn zstd frame")

// frameBounds returns the byte offset where the last complete frame ends, and where it
// begins. Data past `end` is a torn frame (or trailing garbage) and can be dropped.
func frameBounds(r io.ReaderAt, size int64) (lastStart, end int64, err error) {
	var offset int64
	for offset < size {
		next, err := frameEnd(r, offset, size)
		if err != nil {
			if errors.Is(err, errTornFrame) {
				return lastStart, end, nil
			}
			return 0, 0, err
		}
		lastStart, end = offset, next
		offset = next
	}
	return lastStart, end, nil
}

// frameEnd returns the offset just past the frame starting at `start`, or errTornFrame if
// the frame runs past `size`.
func frameEnd(r io.ReaderAt, start, size int64) (int64, error) {
	head := make([]byte, 4)
	if err := readAt(r, head, start, size); err != nil {
		return 0, err
	}
	magic := binary.LittleEndian.Uint32(head)
	offset := start + 4

	if magic&skippableMagicMask == skippableMagic {
		if err := readAt(r, head, offset, size); err != nil {
			return 0, err
		}
		length := int64(binary.LittleEndian.Uint32(head))
		offset += 4 + length
		if offset > size {
			return 0, errTornFrame
		}
		return offset, nil
	}
	if magic != zstdMagic {
		return 0, fmt.Errorf("not a zstd frame at offset %d", start)
	}

	descriptor := make([]byte, 1)
	if err := readAt(r, descriptor, offset, size); err != nil {
		return 0, err
	}
	offset++
	d := descriptor[0]
	singleSegment := d&0x20 != 0
	checksum := d&0x04 != 0
	if !singleSegment {
		offset++ // Window_Descriptor
	}
	switch d & 0x03 { // Dictionary_ID_flag
	case 1:
		offset++
	case 2:
		offset += 2
	case 3:
		offset += 4
	}
	switch d >> 6 { // Frame_Content_Size_flag
	case 0:
		if singleSegment {
			offset++
		}
	case 1:
		offset += 2
	case 2:
		offset += 4
	case 3:
		offset += 8
	}

	blockHeader := make([]byte, 3)
	for {
		if err := readAt(r, blockHeader, offset, size); err != nil {
			return 0, err
		}
		offset += 3
		header := uint32(blockHeader[0]) | uint32(blockHeader[1])<<8 | uint32(blockHeader[2])<<16
		last := header&1 != 0
		blockType := (header >> 1) & 3
		blockSize := int64(header >> 3)
		switch blockType {
		case 1: // RLE: one byte, repeated blockSize times on decode
			offset++
		case 3:
			return 0, fmt.Errorf("reserved block type at offset %d", offset-3)
		default: // Raw or Compressed
			offset += blockSize
		}
		if offset > size {
			return 0, errTornFrame
		}
		if last {
			break
		}
	}
	if checksum {
		offset += 4
		if offset > size {
			return 0, errTornFrame
		}
	}
	return offset, nil
}

func readAt(r io.ReaderAt, buf []byte, offset, size int64) error {
	if offset+int64(len(buf)) > size {
		return errTornFrame
	}
	_, err := r.ReadAt(buf, offset)
	return err
}

// lastDecodedByte streams the frame at [start, end) and returns its final decoded byte.
// Streaming rather than DecodeAll keeps memory bounded on a 7-Zip-written single-frame log
// that may decode to a gigabyte.
func lastDecodedByte(fh *os.File, start, end int64) (byte, bool, error) {
	dec, err := zstd.NewReader(io.NewSectionReader(fh, start, end-start), zstd.WithDecoderConcurrency(1))
	if err != nil {
		return 0, false, err
	}
	defer dec.Close()
	buf := make([]byte, 64<<10)
	var last byte
	seen := false
	for {
		n, err := dec.Read(buf)
		if n > 0 {
			last = buf[n-1]
			seen = true
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return last, seen, nil
			}
			return 0, false, err
		}
	}
}

// repairZstdTail prepares a zstd log for appending: drops a torn final frame, then adds a
// one-byte "\n" frame if the last complete frame does not already end a line. Returns
// whether anything changed.
func repairZstdTail(path string) (bool, error) {
	fh, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return false, err
	}
	defer fh.Close()
	info, err := fh.Stat()
	if err != nil {
		return false, err
	}
	size := info.Size()
	if size == 0 {
		return false, nil
	}

	lastStart, end, err := frameBounds(fh, size)
	if err != nil {
		return false, err
	}
	changed := false
	if end < size {
		if err := fh.Truncate(end); err != nil {
			return false, err
		}
		changed = true
	}
	if end == 0 {
		// Nothing but a torn frame: the file is now empty and needs no terminator.
		return changed, nil
	}

	last, seen, err := lastDecodedByte(fh, lastStart, end)
	if err != nil {
		return changed, err
	}
	if seen && last == '\n' {
		return changed, nil
	}
	frame, err := compressFrame([]byte{'\n'})
	if err != nil {
		return changed, err
	}
	if _, err := fh.WriteAt(frame, end); err != nil {
		return changed, err
	}
	return true, nil
}
