package fsutil

// TrimTrailingForWindows replaces trailing spaces and dots with "_", one for one. Exposed
// on every platform so the rule the Windows build applies can be tested anywhere.
func TrimTrailingForWindows(name string) string {
	b := []byte(name)
	for i := len(b) - 1; i >= 0 && (b[i] == ' ' || b[i] == '.'); i-- {
		b[i] = '_'
	}
	return string(b)
}
