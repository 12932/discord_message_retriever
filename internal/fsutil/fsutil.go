// Package fsutil holds the small filesystem idioms the rest of dmr shares: staged atomic
// writes, tolerant reads, and the link-or-replace commit the attachment store rests on.
package fsutil

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// WriteJSONAtomic stages v as indented JSON beside path and renames it over path.
//
// A half-written state file would be discarded on the next load anyway, but silently losing
// the whole record to a crash mid-write is a worse trade than one extra rename. The staging
// name carries the pid so two processes writing the same file cannot collide on it.
func WriteJSONAtomic(path string, v any) error {
	if parent := filepath.Dir(path); parent != "" && parent != "." {
		if err := os.MkdirAll(parent, 0o755); err != nil {
			return err
		}
	}
	payload, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	partial := fmt.Sprintf("%s.%d.part", path, os.Getpid())
	if err := os.WriteFile(partial, payload, 0o644); err != nil {
		return err
	}
	if err := os.Rename(partial, path); err != nil {
		os.Remove(partial)
		return err
	}
	return nil
}

// ReadJSON decodes path into v. It reports found=false for a missing file and returns an
// error only for a file that exists but cannot be read or parsed - callers treat both as
// "start fresh", but only the second is worth a warning.
func ReadJSON(path string, v any) (bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if err := json.Unmarshal(data, v); err != nil {
		return true, err
	}
	return true, nil
}
