//go:build windows

package fsutil

// PlatformSafeName applies the rules a filename needs on this platform beyond the
// cross-platform character map. Windows silently strips trailing spaces and dots when a
// name is created and then cannot open the result, so they are replaced one for one with
// "_" - the same substitution the character map uses, keeping the name's length so the
// id-keyed lookup (everything after the last "_" of the stem) is unaffected.
func PlatformSafeName(name string) string {
	return TrimTrailingForWindows(name)
}
