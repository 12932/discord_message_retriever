//go:build !windows

package fsutil

// PlatformSafeName applies the rules a filename needs on this platform beyond the
// cross-platform character map. Unix filesystems accept trailing spaces and dots, so
// names pass through unchanged - which keeps them byte-identical to the reference
// downloader's.
func PlatformSafeName(name string) string { return name }
