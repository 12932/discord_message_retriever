//go:build windows

package identity

import (
	"os"
	"strings"

	"golang.org/x/sys/windows/registry"
)

// TimezoneName is the system's IANA zone name, as `x-discord-timezone` wants it.
//
// Windows records its zone under a Microsoft name ("AUS Eastern Standard Time") rather than
// an IANA one, so the registry value is mapped through the CLDR windowsZones table. TZ, if
// set, wins as on every other platform.
func TimezoneName(fallback string) string {
	if configured := os.Getenv("TZ"); configured != "" {
		return strings.TrimPrefix(configured, ":")
	}
	name, err := windowsZoneKeyName()
	if err != nil {
		return fallback
	}
	return ZoneFromWindowsName(strings.TrimSpace(name), fallback)
}

func windowsZoneKeyName() (string, error) {
	key, err := registry.OpenKey(registry.LOCAL_MACHINE, `SYSTEM\CurrentControlSet\Control\TimeZoneInformation`, registry.QUERY_VALUE)
	if err != nil {
		return "", err
	}
	defer key.Close()
	name, _, err := key.GetStringValue("TimeZoneKeyName")
	return name, err
}
