package identity

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	token   = "test-token"
	super   = "test-super-properties"
	install = "123.abc"
)

// What a minted installation id has to look like: a snowflake, a dot, and 27 characters of
// unpadded base64url. Shape is the whole contract - the value is random by design.
var installationIDShape = regexp.MustCompile(`^[0-9]{17,20}\.[A-Za-z0-9_-]{27}$`)

func fixture(name string) string { return filepath.Join("..", "..", "testdata", "identity", name) }

func headerMap(headers []Header) map[string]string {
	m := map[string]string{}
	for _, h := range headers {
		m[h.Key] = h.Value
	}
	return m
}

// --- referer --------------------------------------------------------------------------------

func TestTheRefererNamesWhereAClientWouldHaveBeen(t *testing.T) {
	cases := map[string]string{
		// A guild in the path names the guild, and nothing narrower is known.
		"https://discord.com/api/v9/guilds/77/channels":       "https://discord.com/channels/77",
		"https://discord.com/api/v9/guilds/77":                "https://discord.com/channels/77",
		"https://discord.com/api/v9/guilds/77/threads/active": "https://discord.com/channels/77",
		// Search scopes itself to a channel through the query string, so both ids are known.
		"https://discord.com/api/v9/guilds/77/messages/search?channel_id=100&include_nsfw=true": "https://discord.com/channels/77/100",
		// A bare channel request has to look the guild up.
		"https://discord.com/api/v9/channels/100/messages?limit=100":                 "https://discord.com/channels/77/100",
		"https://discord.com/api/v9/channels/100/threads/archived/public?limit=100":  "https://discord.com/channels/77/100",
		"https://discord.com/api/v9/channels/100/messages/900":                       "https://discord.com/channels/77/100",
		"https://discord.com/api/v9/channels/100/messages?after=1&limit=100&x=y&z=1": "https://discord.com/channels/77/100",
	}
	for url, expected := range cases {
		assert.Equal(t, expected, RefererFor(url, map[string]string{"100": "77"}), url)
	}
}

func TestAnUnknownChannelFallsBackToTheDMForm(t *testing.T) {
	// Which is not a guess for a DM - it is the correct answer.
	url := "https://discord.com/api/v9/channels/500/messages?limit=100"
	assert.Equal(t, "https://discord.com/channels/@me/500", RefererFor(url, map[string]string{"100": "77"}))
	assert.Equal(t, "https://discord.com/channels/@me/500", RefererFor(url, nil))
}

func TestAURLWithNoIDsAtAllStillProducesAReferer(t *testing.T) {
	assert.Equal(t, "https://discord.com/channels/@me", RefererFor("https://discord.com/api/v9/users/@me", nil))
}

// --- headers --------------------------------------------------------------------------------

func TestAGetCarriesNoOriginButADeleteDoes(t *testing.T) {
	// The Fetch spec omits Origin only for GET and HEAD, so the deleter needs one.
	url := "https://discord.com/api/v9/channels/100/messages/900"
	_, ok := Lookup(BuildHeaders("GET", url, token, super, install, nil), "origin")
	assert.False(t, ok)
	origin, ok := Lookup(BuildHeaders("DELETE", url, token, super, install, nil), "origin")
	assert.True(t, ok)
	assert.Equal(t, "https://discord.com", origin)
}

func TestTheNavigationOnlyHeadersAreDropped(t *testing.T) {
	// The Chrome profile describes a page load; an XHR to the API is not one.
	headers := headerMap(BuildHeaders("GET", "https://discord.com/api/v9/guilds/77", token, super, install, nil))
	assert.NotContains(t, headers, "upgrade-insecure-requests")
	assert.NotContains(t, headers, "sec-fetch-user")
	assert.Equal(t, "cors", headers["sec-fetch-mode"])
	assert.Equal(t, "empty", headers["sec-fetch-dest"])
	assert.Equal(t, "same-origin", headers["sec-fetch-site"])
	assert.Equal(t, "*/*", headers["accept"])
	assert.Equal(t, "u=1, i", headers["priority"])
}

func TestEveryDiscordSpecificHeaderIsPresent(t *testing.T) {
	headers := headerMap(BuildHeaders("GET", "https://discord.com/api/v9/guilds/77", token, super, install, nil))
	assert.Equal(t, token, headers["authorization"])
	assert.Equal(t, super, headers["x-super-properties"])
	assert.Equal(t, install, headers["x-installation-id"])
	assert.Equal(t, DiscordLocale, headers["x-discord-locale"])
	assert.Equal(t, "bugReporterEnabled", headers["x-debug-options"])
	assert.Contains(t, headers["x-discord-timezone"], "/", "an IANA zone, not an abbreviation like AEST")
	// The header that used to be there and never should have been.
	assert.NotContains(t, headers, "authority")
	assert.NotContains(t, headers, ":authority")
}

func TestHeadersMatchWhatThePythonToolSent(t *testing.T) {
	// The fixture is build_headers("DELETE", ...) as an ordered list; the Go set must carry
	// the same values, and put the Discord-specific ones in the same relative order.
	raw, err := os.ReadFile(fixture("build_headers_delete.json"))
	require.NoError(t, err)
	var pairs [][2]*string
	require.NoError(t, json.Unmarshal(raw, &pairs))

	t.Setenv("TZ", "Australia/Sydney")
	got := BuildHeaders("DELETE", "https://discord.com/api/v9/channels/100/messages/900", "TOKEN", "SUPER", "INSTALL", map[string]string{"100": "77"})
	gotMap := headerMap(got)

	var pythonOrder, goOrder []string
	for _, p := range pairs {
		key := *p[0]
		if p[1] == nil {
			assert.NotContains(t, gotMap, key, "dropped in Python, must be absent here")
			continue
		}
		assert.Equal(t, *p[1], gotMap[key], key)
		pythonOrder = append(pythonOrder, key)
	}
	for _, h := range got {
		if _, tracked := gotMap[h.Key]; tracked && contains(pythonOrder, h.Key) {
			goOrder = append(goOrder, h.Key)
		}
	}
	// Python's dict order put the profile overrides first then the custom headers; the wire
	// order (captured) interleaves the overrides into Chrome's own sequence. The custom tail
	// - authorization onwards - must match exactly.
	tail := func(order []string) []string {
		for i, k := range order {
			if k == "authorization" {
				return order[i:]
			}
		}
		return nil
	}
	assert.Equal(t, tail(pythonOrder), tail(goOrder))
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

func TestWireOrderMatchesTheCurlCffiCapture(t *testing.T) {
	// Captured from curl_cffi impersonate="chrome146" against a local server, headers only.
	expected := []string{
		"sec-ch-ua", "sec-ch-ua-mobile", "sec-ch-ua-platform", "user-agent", "accept",
		"sec-fetch-site", "sec-fetch-mode", "sec-fetch-dest", "accept-encoding", "accept-language", "priority",
		"authorization", "dnt", "x-debug-options", "x-discord-locale", "x-discord-timezone",
		"x-installation-id", "x-super-properties", "referer",
	}
	var got []string
	for _, h := range BuildHeaders("GET", "https://discord.com/api/v9/guilds/77", token, super, install, nil) {
		got = append(got, h.Key)
	}
	assert.Equal(t, expected, got)

	nav := headerMap(NavigationHeaders())
	assert.Equal(t, "1", nav["upgrade-insecure-requests"])
	assert.Equal(t, "navigate", nav["sec-fetch-mode"])
	assert.Equal(t, "?1", nav["sec-fetch-user"])
	assert.NotContains(t, nav, "authorization")
}

// --- x-super-properties ---------------------------------------------------------------------

func decoded(t *testing.T, blob string) map[string]any {
	raw, err := base64.StdEncoding.DecodeString(blob)
	require.NoError(t, err)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(raw, &payload))
	return payload
}

func TestTheSuperPropertiesAgreeWithTheUserAgent(t *testing.T) {
	// A blob claiming one Chrome version while the UA claims another is worse than none.
	payload := decoded(t, BuildSuperProperties(589089, UserAgent))
	assert.Equal(t, UserAgent, payload["browser_user_agent"])
	assert.Contains(t, UserAgent, payload["browser_version"])
	assert.Equal(t, float64(589089), payload["client_build_number"])
}

func TestThePerSessionUUIDsAreOmittedRatherThanFaked(t *testing.T) {
	payload := decoded(t, BuildSuperProperties(1, UserAgent))
	for _, field := range []string{"client_launch_id", "launch_signature", "client_heartbeat_session_id"} {
		assert.NotContains(t, payload, field)
	}
}

func TestTheRequiredFieldsAreAllThere(t *testing.T) {
	payload := decoded(t, BuildSuperProperties(1, UserAgent))
	for _, field := range []string{"os", "browser", "client_build_number", "release_channel", "system_locale"} {
		assert.NotNil(t, payload[field], field)
	}
	assert.Contains(t, payload, "client_event_source")
	assert.Nil(t, payload["client_event_source"])
}

func TestTheBlobMatchesThePythonToolByteForByte(t *testing.T) {
	golden, err := os.ReadFile(fixture("super_properties_589089.b64"))
	require.NoError(t, err)
	assert.Equal(t, strings.TrimSpace(string(golden)), BuildSuperProperties(589089, UserAgent))
}

// --- build number ---------------------------------------------------------------------------

// The shape the real login page serves, trimmed to the part that matters.
const globalEnv = `<script nonce="abc">window.GLOBAL_ENV = {"NODE_ENV":"production","BUILT_AT":"1786000772768",` +
	`"HTML_TIMESTAMP":Date.now(),"BUILD_NUMBER":"589089","PROJECT_ENV":"production","RELEASE_CHANNEL":"stable"}</script>`

func page(status int, body string) PageGetter {
	return func(string) (int, string, error) { return status, body, nil }
}

func TestTheBuildNumberIsReadOffTheLoginPage(t *testing.T) {
	// It rides in window.GLOBAL_ENV, so no script bundle ever has to be fetched.
	var asked string
	get := func(url string) (int, string, error) { asked = url; return 200, globalEnv, nil }
	assert.Equal(t, 589089, FetchBuildNumber(get))
	assert.Equal(t, "https://discord.com/login", asked)
}

func TestAFailedBuildNumberLookupIsNeverFatal(t *testing.T) {
	// A fidelity nicety must not be able to end a multi-hour run.
	for name, get := range map[string]PageGetter{
		"refuses":  page(500, ""),
		"no env":   page(200, "<html>nothing here</html>"),
		"reshaped": page(200, `window.GLOBAL_ENV = {"buildNo":589089}`),
		"transport": func(string) (int, string, error) {
			return 0, "", errors.New("connection reset")
		},
	} {
		assert.Equal(t, 0, FetchBuildNumber(get), name)
	}
}

func TestTheFallbackIsUsedWhenNothingCanBeFetched(t *testing.T) {
	id := LoadIdentity(t.TempDir())
	assert.Equal(t, FallbackBuildNumber, id.ResolveBuildNumber(page(500, ""), 1000))
	// Not recorded as checked, so the next run tries again rather than waiting a day.
	assert.Equal(t, 0.0, id.CheckedAt)
}

func TestAFreshBuildNumberIsNotRefetchedForADay(t *testing.T) {
	id := LoadIdentity(t.TempDir())
	assert.Equal(t, 111111, id.ResolveBuildNumber(page(200, strings.ReplaceAll(globalEnv, "589089", "111111")), 1000))
	// A second call inside the window must not reach the network at all.
	panicking := func(string) (int, string, error) { t.Fatal("must not fetch"); return 0, "", nil }
	assert.Equal(t, 111111, id.ResolveBuildNumber(panicking, 1000+60))
}

func TestAFailedRefreshKeepsTheLastKnownBuildNumber(t *testing.T) {
	// Yesterday's real number beats the compiled-in fallback, which is older still.
	id := LoadIdentity(t.TempDir())
	id.ResolveBuildNumber(page(200, strings.ReplaceAll(globalEnv, "589089", "111111")), 1000)
	assert.Equal(t, 111111, id.ResolveBuildNumber(page(500, ""), 1000+BuildNumberMaxAge))
}

// --- persistence ----------------------------------------------------------------------------

func TestAnIdentitySurvivesBetweenRuns(t *testing.T) {
	// The whole point: a scheduled top-up is one installation, not a new device each time.
	dir := t.TempDir()
	first := LoadIdentity(dir)
	first.BuildNumber = 123456
	first.CheckedAt = 999.0
	first.MarkDirty()
	first.Save()

	second := LoadIdentity(dir)
	assert.Equal(t, first.InstallationID, second.InstallationID)
	assert.Equal(t, 123456, second.BuildNumber)
	assert.Equal(t, 999.0, second.CheckedAt)
}

func TestAMissingIdentityMintsAnInstallation(t *testing.T) {
	id := LoadIdentity(t.TempDir())
	assert.Regexp(t, installationIDShape, id.InstallationID)
	assert.Equal(t, 0, id.BuildNumber)
}

func TestAMintedInstallationIsSavedWithoutAnythingElseChanging(t *testing.T) {
	// A minted id is only an identity if it outlives the run that made it.
	dir := t.TempDir()
	first := LoadIdentity(dir)
	first.Save()
	assert.Equal(t, first.InstallationID, LoadIdentity(dir).InstallationID)

	// A loaded identity starts clean: saving it again writes nothing.
	path := filepath.Join(dir, IdentityFilename)
	before, _ := os.Stat(path)
	loaded := LoadIdentity(dir)
	loaded.Save()
	after, _ := os.Stat(path)
	assert.Equal(t, before.ModTime(), after.ModTime())
}

func TestEveryMintDiffers(t *testing.T) {
	assert.NotEqual(t, NewInstallationID(), NewInstallationID())
}

func TestACorruptIdentityIsTreatedAsAbsent(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, IdentityFilename), []byte("{not json at all"), 0o644))
	assert.Regexp(t, installationIDShape, LoadIdentity(dir).InstallationID)
}

func TestAStateFileFromAnotherVersionIsIgnored(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, IdentityFilename), []byte(`{"version": 99, "installation_id": "nope"}`), 0o644))
	id := LoadIdentity(dir)
	assert.NotEqual(t, "nope", id.InstallationID)
	assert.Regexp(t, installationIDShape, id.InstallationID)
}

func TestIdentityFileShapeMatchesPython(t *testing.T) {
	dir := t.TempDir()
	id := LoadIdentity(dir)
	id.BuildNumber = 5
	id.CheckedAt = 7.5
	id.Save()
	raw, _ := os.ReadFile(filepath.Join(dir, IdentityFilename))
	var data map[string]any
	require.NoError(t, json.Unmarshal(raw, &data))
	assert.Equal(t, map[string]any{"version": 1.0, "installation_id": id.InstallationID, "build_number": 5.0, "checked_at": 7.5}, data)

	// A never-fetched build number is written as null, as Python did.
	fresh := LoadIdentity(t.TempDir())
	fresh.Save()
	raw, _ = os.ReadFile(fresh.Path)
	assert.Contains(t, string(raw), `"build_number": null`)
}

func TestCookiesRoundTrip(t *testing.T) {
	dir := t.TempDir()
	SaveCookies(map[string]string{"__dcfduid": "a", "locale": "en-US"}, dir)
	assert.Equal(t, map[string]string{"__dcfduid": "a", "locale": "en-US"}, LoadCookies(dir))
}

func TestCfClearanceIsNeverWrittenToDisk(t *testing.T) {
	// It is bound to the IP, UA and TLS fingerprint that earned it; a stale one is worse.
	assert.True(t, UnpersistedCookies["cf_clearance"])
}

func TestCfClearanceIsDroppedOnTheWayOutAndBack(t *testing.T) {
	dir := t.TempDir()
	SaveCookies(map[string]string{"__dcfduid": "a", "cf_clearance": "secret"}, dir)
	raw, _ := os.ReadFile(filepath.Join(dir, CookieFilename))
	assert.NotContains(t, string(raw), "cf_clearance")

	// And a file that somehow already holds one does not hand it back.
	require.NoError(t, os.WriteFile(filepath.Join(dir, CookieFilename), []byte(`{"version": 1, "cookies": {"cf_clearance": "x", "locale": "en-US", "n": 5}}`), 0o644))
	assert.Equal(t, map[string]string{"locale": "en-US"}, LoadCookies(dir))
}

func TestACorruptCookieJarReadsAsEmpty(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, CookieFilename), []byte("garbage"), 0o644))
	assert.Empty(t, LoadCookies(dir))
	assert.Empty(t, LoadCookies(filepath.Join(dir, "never")))
}

func TestAnEmptyJarWritesNothing(t *testing.T) {
	dir := t.TempDir()
	SaveCookies(map[string]string{"cf_clearance": "only"}, dir)
	_, err := os.Stat(filepath.Join(dir, CookieFilename))
	assert.True(t, os.IsNotExist(err))
}

// --- timezone -------------------------------------------------------------------------------

func TestTZEnvironmentWins(t *testing.T) {
	t.Setenv("TZ", "Europe/Berlin")
	assert.Equal(t, "Europe/Berlin", TimezoneName(DefaultTimezone))
	t.Setenv("TZ", ":Asia/Tokyo")
	assert.Equal(t, "Asia/Tokyo", TimezoneName(DefaultTimezone))
}

func TestTimezoneNameIsAlwaysARegionCity(t *testing.T) {
	t.Setenv("TZ", "")
	assert.Contains(t, TimezoneName(DefaultTimezone), "/")
}

func TestWindowsZoneMapping(t *testing.T) {
	assert.Equal(t, "Australia/Sydney", ZoneFromWindowsName("AUS Eastern Standard Time", DefaultTimezone))
	assert.Equal(t, "America/New_York", ZoneFromWindowsName("Eastern Standard Time", DefaultTimezone))
	assert.Equal(t, "Etc/UTC", ZoneFromWindowsName("UTC", DefaultTimezone))
	assert.Equal(t, DefaultTimezone, ZoneFromWindowsName("Mystery Standard Time", DefaultTimezone))
	for name, zone := range windowsZones {
		assert.Contains(t, zone, "/", name)
	}
}
