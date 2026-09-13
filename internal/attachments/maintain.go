package attachments

import (
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/12932/discord_message_retriever/internal/snowflake"
)

// LegacyFile is a pre-content-addressing file: `{message_id}_{attachment_id}.{ext}` at the
// top level of the store.
type LegacyFile struct {
	Name         string
	MessageID    string
	AttachmentID string
}

// LegacyFiles lists the pre-content-addressing files in outdir. Only the top level, and only
// names of that exact shape - `blobs/` is a directory and is skipped, as are staging files and
// dotfiles.
func LegacyFiles(outdir string) []LegacyFile {
	entries, err := os.ReadDir(outdir)
	if err != nil {
		return nil
	}
	var found []LegacyFile
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".part") {
			continue
		}
		stem := strings.TrimSuffix(name, filepath.Ext(name))
		messageID, attachmentID, ok := strings.Cut(stem, "_")
		if !ok || !snowflake.IsDigits(messageID) || !snowflake.IsDigits(attachmentID) {
			continue
		}
		found = append(found, LegacyFile{Name: name, MessageID: messageID, AttachmentID: attachmentID})
	}
	sort.Slice(found, func(i, j int) bool { return found[i].Name < found[j].Name })
	return found
}

// ReindexLegacy gives every pre-content-addressing file an index entry, in place. Returns how
// many were added.
//
// Those files stay exactly where they are: moving a 200 GB archive to rename it would be a
// long, risky no-op. They get `legacy` entries, which say where the bytes are without claiming
// a digest - deliberately, since a legacy file is already encoded AVIF and its hash could never
// match a freshly downloaded original. Idempotent: ids already in the index are skipped.
func ReindexLegacy(outdir string) (int, error) {
	files := LegacyFiles(outdir)
	if len(files) == 0 {
		slog.Info(fmt.Sprintf("No pre-content-addressing files found in %s", outdir))
		return 0, nil
	}
	index := LoadIndex(outdir)
	defer index.Close()
	added := 0
	for _, f := range files {
		if index.Contains(f.AttachmentID) {
			continue
		}
		if err := index.Append(LegacyRecord{MessageID: f.MessageID, AttachmentID: f.AttachmentID, Legacy: true, StoredAs: f.Name}); err != nil {
			return added, err
		}
		added++
	}
	msg := fmt.Sprintf("Recorded %d pre-existing attachment(s) in %s", added, IndexPath(outdir))
	if skipped := len(files) - added; skipped > 0 {
		msg += fmt.Sprintf("; %d already known", skipped)
	}
	slog.Info(msg)
	return added, nil
}

// VerifyReport is the result of cross-checking the index against the store.
type VerifyReport struct {
	Entries  int
	Legacy   int
	Blobs    int
	Spooled  int
	Pending  int           // entries whose bytes are still in the spool: not compressed yet, not wrong
	Orphans  []string      // stored blobs no entry refers to: bytes intact, attribution lost
	Dangling []IndexRecord // entries whose bytes are nowhere to be found
}

// Consistent reports whether the index and the store agree.
func (r VerifyReport) Consistent() bool { return len(r.Orphans) == 0 && len(r.Dangling) == 0 }

// VerifyStore cross-checks the index against the store.
//
// The one window content addressing cannot close is a crash between committing bytes and
// appending their index entry, which leaves a blob nobody claims. Nothing else in the system
// can see that - a blob's name says what it contains, not who posted it - so this exists to
// make it visible and countable rather than silent. Both kinds of disagreement are reported;
// neither is repaired here.
func VerifyStore(outdir string) VerifyReport {
	var report VerifyReport
	referenced := map[string]bool{}
	awaiting := map[string]bool{}
	for _, path := range SpooledFiles(outdir) {
		awaiting[filepath.Base(path)] = true
	}
	report.Spooled = len(awaiting)

	IterIndex(outdir, func(rec IndexRecord) {
		report.Entries++
		if rec.Legacy {
			report.Legacy++
			if _, err := os.Stat(filepath.Join(outdir, rec.StoredAs)); err != nil || rec.StoredAs == "" {
				report.Dangling = append(report.Dangling, rec)
			}
			return
		}
		if rec.SHA256 == "" || len(rec.SHA256) < 2 {
			report.Dangling = append(report.Dangling, rec)
			return
		}
		sourceExt := rec.SourceExt
		if sourceExt == "" {
			sourceExt = ".bin"
		}
		if resolved, ok := ResolveBlob(rec.SHA256, sourceExt, outdir); ok {
			referenced[canonical(resolved)] = true
		} else if awaiting[rec.SHA256] {
			report.Pending++
		} else {
			report.Dangling = append(report.Dangling, rec)
		}
	})

	_ = filepath.WalkDir(BlobDirOf(outdir), func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || strings.HasSuffix(d.Name(), ".part") {
			return nil
		}
		report.Blobs++
		if !referenced[canonical(path)] {
			report.Orphans = append(report.Orphans, path)
		}
		return nil
	})
	sort.Strings(report.Orphans)
	return report
}

func canonical(path string) string {
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		path = resolved
	}
	if abs, err := filepath.Abs(path); err == nil {
		return abs
	}
	return path
}
