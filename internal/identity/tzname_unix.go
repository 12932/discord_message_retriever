//go:build !windows

package identity

import (
	"os"
	"strings"
)

// TimezoneName is the system's IANA zone name, as `x-discord-timezone` wants it:
// "Region/City".
//
// Go's time.Local only knows the abbreviation ("AEST"), which is not a zone, so the zone is
// read from where the platform actually records it: the TZ variable if set, else the target
// of the /etc/localtime symlink (e.g. /var/db/timezone/zoneinfo/Australia/Sydney). Falling
// back to a plausible fixed zone is better than omitting the header.
func TimezoneName(fallback string) string {
	if configured := os.Getenv("TZ"); configured != "" {
		return strings.TrimPrefix(configured, ":")
	}
	link, err := os.Readlink("/etc/localtime")
	if err != nil {
		return fallback
	}
	return zoneFromLink(link, fallback)
}

func zoneFromLink(link, fallback string) string {
	_, zone, ok := strings.Cut(link, "/zoneinfo/")
	if !ok || zone == "" {
		return fallback
	}
	return zone
}
