// Package identity makes the authenticated requests look like the client they claim to be.
//
// Every request to `discord.com/api/v9` carries a user token, so every request is
// attributable to one account. That makes the *shape* of those requests worth getting
// right: the TLS and HTTP/2 fingerprints (the transport's job, in package discord), and the
// identity and headers layered on top - the `x-super-properties` blob, the `x-discord-*`
// headers, the per-request `referer`, and the installation id and cookies that stop a run
// presenting as a brand-new device every time. That second half lives here, as pure
// functions and two small state files, so it can be tested directly and offline.
//
// Two things are deliberately *not* done:
//
//   - `client_launch_id`, `launch_signature` and `client_heartbeat_session_id` are omitted
//     rather than faked. A real client mints them per launch and rotates the heartbeat one
//     every half hour; hardcoding them would pin three immutable UUIDs to every request this
//     tool ever makes, which is a stabler identifier than sending nothing at all.
//   - `cf_clearance` is never persisted. It is bound to the IP, User-Agent and TLS
//     fingerprint that earned it, so replaying a stale one is worse than arriving without it.
package identity

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"path/filepath"
	"regexp"
	"strconv"
	"time"

	"github.com/12932/discord_message_retriever/internal/backoff"
	"github.com/12932/discord_message_retriever/internal/fsutil"
	"github.com/12932/discord_message_retriever/internal/snowflake"
)

// --- what we claim to be --------------------------------------------------------------------

// The impersonation profile and the User-Agent are one decision, not two: the profile fixes
// the TLS and h2 fingerprints, the User-Agent announces a version, and a mismatch between
// them is exactly the kind of cross-layer contradiction this package exists to remove. Bump
// all of these together, and only to a profile tls-client actually ships.
const (
	Impersonate = "chrome_146"
	UserAgent   = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36"
	// The client-hints trio Chrome 146 sends, captured from the curl_cffi chrome146
	// profile the Python tool used. The brand order and the GREASE brand vary per major
	// version, so these move with Impersonate.
	SecChUA         = `"Chromium";v="146", "Not-A.Brand";v="24", "Google Chrome";v="146"`
	SecChUAMobile   = "?0"
	SecChUAPlatform = `"macOS"`
	AcceptEncoding  = "gzip, deflate, br, zstd"
)

// Chrome freezes the macOS version it reports at 10.15.7, which is why this does not track
// the real OS and must not be "corrected" to it.
const (
	OSName    = "Mac OS X"
	OSVersion = "10.15.7"
)

// Origin is the web client's origin; AppBase is where its channel views live.
const (
	Origin  = "https://discord.com"
	AppBase = Origin + "/channels"
)

// `system_locale` and `x-discord-locale` genuinely disagree on a real client - the first is
// the browser's, the second is the account's - so mirroring both is more faithful than
// picking one and using it twice.
const (
	SystemLocale   = "en-AU"
	DiscordLocale  = "en-US"
	AcceptLanguage = "en-AU,en;q=0.9,en-US;q=0.8,en-GB-oxendict;q=0.7,sv;q=0.6"
)

// FallbackBuildNumber is used when the live build number cannot be fetched. It goes stale
// within days, which is the whole reason FetchBuildNumber exists, but a stale number beats
// no header at all.
const FallbackBuildNumber = 589089

// BuildNumberMaxAge is how long a fetched build number is trusted, in seconds. The web
// client's build number moves several times a week. Once a day is often enough to stay
// current and rare enough that the two extra requests do not matter.
const BuildNumberMaxAge = 24 * 60 * 60

// State file names within the data dir, and their shape version.
const (
	IdentityFilename = "identity.json"
	CookieFilename   = "cookies.json"
	StateVersion     = 1
)

// UnpersistedCookies are never written to disk, however we come by them.
var UnpersistedCookies = map[string]bool{"cf_clearance": true}

// DefaultTimezone stands in when the platform does not say. A plausible fixed zone is better
// than omitting the header or sending an abbreviation Discord's client would never produce.
const DefaultTimezone = "Australia/Sydney"

// NewInstallationID mints a fresh installation id, shaped like the one a real client mints.
//
// A real installation keeps this for months, so it is minted once and then persisted rather
// than remade per run: a brand-new installation id appearing on an established account is
// itself a signal. Deliberately generated rather than compiled in: a captured constant would
// hand every copy of this tool one real device's identifier. Shape is what has to match, not
// provenance: a snowflake, a dot, and 27 characters of base64url, which is what 20 random
// bytes encode to once the padding comes off.
func NewInstallationID() string {
	flake := snowflake.FromTime(time.Now())
	random := make([]byte, 20)
	if _, err := rand.Read(random); err != nil {
		panic("crypto/rand unavailable: " + err.Error())
	}
	suffix := base64.RawURLEncoding.EncodeToString(random)
	return fmt.Sprintf("%d.%s", int64(flake), suffix)
}

// --- x-super-properties ---------------------------------------------------------------------

// superProperties is the blob's payload in the client's own key order. A struct rather than
// a map precisely because Go serialises map keys sorted and the real client does not.
type superProperties struct {
	OS                     string  `json:"os"`
	Browser                string  `json:"browser"`
	Device                 string  `json:"device"`
	SystemLocale           string  `json:"system_locale"`
	HasClientMods          bool    `json:"has_client_mods"`
	BrowserUserAgent       string  `json:"browser_user_agent"`
	BrowserVersion         string  `json:"browser_version"`
	OSVersion              string  `json:"os_version"`
	Referrer               string  `json:"referrer"`
	ReferringDomain        string  `json:"referring_domain"`
	SearchEngine           string  `json:"search_engine"`
	ReferrerCurrent        string  `json:"referrer_current"`
	ReferringDomainCurrent string  `json:"referring_domain_current"`
	ReleaseChannel         string  `json:"release_channel"`
	ClientBuildNumber      int     `json:"client_build_number"`
	ClientEventSource      *string `json:"client_event_source"`
}

var chromeVersion = regexp.MustCompile(`Chrome/(\S+)`)

// BuildSuperProperties returns the `x-super-properties` blob: compact JSON, base64'd, in the
// client's own key order. `browser_version` is parsed back out of the User-Agent rather than
// tracked separately, so the two can never drift apart.
func BuildSuperProperties(buildNumber int, userAgent string) string {
	version := ""
	if m := chromeVersion.FindStringSubmatch(userAgent); m != nil {
		version = m[1]
	}
	payload := superProperties{
		OS:               OSName,
		Browser:          "Chrome",
		Device:           "",
		SystemLocale:     SystemLocale,
		HasClientMods:    false,
		BrowserUserAgent: userAgent,
		BrowserVersion:   version,
		OSVersion:        OSVersion,
		// First-touch attribution. A real client carries whatever brought it to Discord
		// originally and never changes it, so this stays fixed rather than being randomised.
		Referrer:               "https://www.google.com/",
		ReferringDomain:        "www.google.com",
		SearchEngine:           "google",
		ReferrerCurrent:        "https://discord.com/",
		ReferringDomainCurrent: "discord.com",
		ReleaseChannel:         "stable",
		ClientBuildNumber:      buildNumber,
		ClientEventSource:      nil,
	}
	// json.Marshal is compact and leaves non-ASCII alone, matching Python's
	// separators=(",", ":") with ensure_ascii=False. It HTML-escapes <, > and &, which none
	// of these values contain.
	encoded, err := json.Marshal(payload)
	if err != nil {
		panic(err) // a struct of strings and an int cannot fail to marshal
	}
	return base64.StdEncoding.EncodeToString(encoded)
}

// --- referer --------------------------------------------------------------------------------

var (
	guildInPath    = regexp.MustCompile(`/guilds/(\d+)`)
	channelInPath  = regexp.MustCompile(`/channels/(\d+)`)
	channelInQuery = regexp.MustCompile(`[?&]channel_id=(\d+)`)
)

// RefererFor is where a real client would have been standing when it made this request.
//
// Derived from the API URL alone, which is what keeps this out of every call site's
// signature: the ids that decide the answer are already in the URL. channelGuilds maps a
// channel id to its guild, filled in as the run learns them, so a bare `/channels/{id}`
// request can still name its guild. Unknown channels fall back to the `@me` form, which is
// also the genuinely correct answer for a DM.
func RefererFor(url string, channelGuilds map[string]string) string {
	if g := guildInPath.FindStringSubmatch(url); g != nil {
		if c := channelInQuery.FindStringSubmatch(url); c != nil {
			return AppBase + "/" + g[1] + "/" + c[1]
		}
		return AppBase + "/" + g[1]
	}
	if c := channelInPath.FindStringSubmatch(url); c != nil {
		parent := channelGuilds[c[1]]
		if parent == "" {
			parent = "@me"
		}
		return AppBase + "/" + parent + "/" + c[1]
	}
	return AppBase + "/@me"
}

// --- headers --------------------------------------------------------------------------------

// Header is one wire header. Order matters, so headers travel as a slice, never a map.
type Header struct {
	Key   string
	Value string
}

// BuildHeaders is the per-request header set for an API call, in wire order.
//
// This is exactly what the Python tool's curl_cffi chrome146 session put on the wire (captured
// against a local server): Chrome's own fetch headers in Chrome's order - the profile's
// navigation values replaced with the fetch equivalents and the navigation-only
// `upgrade-insecure-requests` and `sec-fetch-user` removed - then the Discord-specific
// headers appended. That is not quite Chrome's true order for the custom headers, but the set
// and the values are exact, which is what carries the weight.
func BuildHeaders(method, url, token, superProps, installationID string, channelGuilds map[string]string) []Header {
	headers := []Header{
		{"sec-ch-ua", SecChUA},
		{"sec-ch-ua-mobile", SecChUAMobile},
		{"sec-ch-ua-platform", SecChUAPlatform},
		{"user-agent", UserAgent},
		{"accept", "*/*"},
		{"sec-fetch-site", "same-origin"},
		{"sec-fetch-mode", "cors"},
		{"sec-fetch-dest", "empty"},
		{"accept-encoding", AcceptEncoding},
		{"accept-language", AcceptLanguage},
		{"priority", "u=1, i"},
		{"authorization", token},
		{"dnt", "1"},
		{"x-debug-options", "bugReporterEnabled"},
		{"x-discord-locale", DiscordLocale},
		{"x-discord-timezone", TimezoneName(DefaultTimezone)},
		{"x-installation-id", installationID},
		{"x-super-properties", superProps},
	}
	// Per the Fetch spec a same-origin GET carries no Origin, but every other method does -
	// so the deleter's DELETEs need one and the read path must not have one.
	if method != "GET" && method != "HEAD" {
		headers = append(headers, Header{"origin", Origin})
	}
	headers = append(headers, Header{"referer", RefererFor(url, channelGuilds)})
	return headers
}

// NavigationHeaders is the header set for an unauthenticated top-level page load - the
// login page the build number is read from. It is the chrome146 profile's own default set,
// which is correct for a navigation: a real browser loads a page before it ever calls the API.
func NavigationHeaders() []Header {
	return []Header{
		{"sec-ch-ua", SecChUA},
		{"sec-ch-ua-mobile", SecChUAMobile},
		{"sec-ch-ua-platform", SecChUAPlatform},
		{"upgrade-insecure-requests", "1"},
		{"user-agent", UserAgent},
		{"accept", "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7"},
		{"sec-fetch-site", "none"},
		{"sec-fetch-mode", "navigate"},
		{"sec-fetch-user", "?1"},
		{"sec-fetch-dest", "document"},
		{"accept-encoding", AcceptEncoding},
		{"accept-language", "en-US,en;q=0.9"},
		{"priority", "u=0, i"},
	}
}

// Lookup returns the value of key in headers, and whether it is present.
func Lookup(headers []Header, key string) (string, bool) {
	for _, h := range headers {
		if h.Key == key {
			return h.Value, true
		}
	}
	return "", false
}

// --- build number ---------------------------------------------------------------------------

var buildNumberPattern = regexp.MustCompile(`"BUILD_NUMBER"\s*:\s*"?(\d{6,9})"?`)

// PageGetter fetches an unauthenticated page and returns its status and body.
type PageGetter func(url string) (status int, body string, err error)

// FetchBuildNumber is the web client's current build number, or 0 if it could not be
// determined.
//
// Discord does not publish this, but it does not hide it either: the login page carries a
// `window.GLOBAL_ENV` blob that the client reads on boot, and `BUILD_NUMBER` is in it. So
// this is one unauthenticated page load with no JavaScript to parse.
//
// Written to never fail the run. The blob has changed shape before and will again, and a
// fidelity nicety must not be able to end a multi-hour run. Returns 0 rather than the
// fallback so the caller can tell "could not fetch" from "fetched, and it happens to equal
// the fallback", which decides whether to re-check later.
func FetchBuildNumber(get PageGetter) int {
	status, body, err := get(Origin + "/login")
	if err != nil {
		slog.Warn(fmt.Sprintf("Could not read the build number (%v); using the last known one", err))
		return 0
	}
	if status >= 400 {
		slog.Warn(fmt.Sprintf("Could not read the build number: HTTP %d from %s/login", status, Origin))
		return 0
	}
	if m := buildNumberPattern.FindStringSubmatch(body); m != nil {
		n, err := strconv.Atoi(m[1])
		if err == nil {
			return n
		}
	}
	slog.Warn("Could not find BUILD_NUMBER on the login page; GLOBAL_ENV has probably changed shape")
	return 0
}

// --- persisted identity ---------------------------------------------------------------------

// Identity is the part of "which installation is this" that must survive between runs.
//
// A real client is one long-lived installation: the same installation id for months, the
// same cookies, a build number that tracks the deployed one. Rebuilding all of that on every
// process start is what made each run look like a new device, so it is written down. Like
// the access backoff, this is an optimisation rather than a source of truth - every read path
// treats corruption and absence as "start fresh".
type Identity struct {
	Path           string
	InstallationID string
	BuildNumber    int     // 0 when unknown
	CheckedAt      float64 // Unix seconds the build number was last fetched
	dirty          bool
}

type identityFile struct {
	Version        int     `json:"version"`
	InstallationID string  `json:"installation_id"`
	BuildNumber    *int    `json:"build_number"`
	CheckedAt      float64 `json:"checked_at"`
}

// LoadIdentity reads the identity from dataDir, minting a fresh installation if there is
// none usable. A minted id only becomes an installation once it survives the run that made
// it, so a fresh one starts dirty; a loaded one is already on disk and starts clean.
func LoadIdentity(dataDir string) *Identity {
	path := filepath.Join(dataDir, IdentityFilename)
	fresh := func() *Identity {
		return &Identity{Path: path, InstallationID: NewInstallationID(), dirty: true}
	}
	var data identityFile
	found, err := fsutil.ReadJSON(path, &data)
	if !found {
		return fresh()
	}
	if err != nil {
		slog.Warn(fmt.Sprintf("Ignoring unreadable %s (%v); starting from a fresh identity", path, err))
		return fresh()
	}
	if data.Version != StateVersion || data.InstallationID == "" {
		return fresh()
	}
	id := &Identity{Path: path, InstallationID: data.InstallationID, CheckedAt: data.CheckedAt}
	if data.BuildNumber != nil {
		id.BuildNumber = *data.BuildNumber
	}
	return id
}

// MarkDirty forces the next Save to write.
func (id *Identity) MarkDirty() { id.dirty = true }

// Save writes the identity if anything changed. Failure is never fatal.
func (id *Identity) Save() {
	if !id.dirty {
		return
	}
	data := identityFile{Version: StateVersion, InstallationID: id.InstallationID, CheckedAt: id.CheckedAt}
	if id.BuildNumber != 0 {
		n := id.BuildNumber
		data.BuildNumber = &n
	}
	if err := fsutil.WriteJSONAtomic(id.Path, data); err != nil {
		slog.Warn(fmt.Sprintf("Could not save %s: %v", id.Path, err))
		return
	}
	id.dirty = false
}

// ResolveBuildNumber is the build number to advertise, refreshing it at most once a day.
// Falls back to the last known value, and then to the compiled-in one, so this always
// answers with something usable.
func (id *Identity) ResolveBuildNumber(get PageGetter, now float64) int {
	if id.BuildNumber != 0 && now-id.CheckedAt < BuildNumberMaxAge {
		return id.BuildNumber
	}
	fetched := FetchBuildNumber(get)
	if fetched != 0 {
		if fetched != id.BuildNumber {
			slog.Info(fmt.Sprintf("Discord web client build number is now %d", fetched))
		}
		id.BuildNumber = fetched
		id.CheckedAt = now
		id.dirty = true
		return fetched
	}
	if id.BuildNumber == 0 {
		// Nothing cached and nothing fetched: use the compiled-in value, but do not record
		// it as checked, so the next run tries again rather than waiting a day.
		return FallbackBuildNumber
	}
	return id.BuildNumber
}

// --- persisted cookies ----------------------------------------------------------------------

type cookieFile struct {
	Version int               `json:"version"`
	Cookies map[string]string `json:"cookies"`
}

// LoadCookies returns the cookies from a previous run. Missing or corrupt reads as empty.
func LoadCookies(dataDir string) map[string]string {
	var data struct {
		Version int                        `json:"version"`
		Cookies map[string]json.RawMessage `json:"cookies"`
	}
	found, err := fsutil.ReadJSON(filepath.Join(dataDir, CookieFilename), &data)
	if !found || err != nil || data.Version != StateVersion {
		return map[string]string{}
	}
	jar := map[string]string{}
	for name, raw := range data.Cookies {
		var value string
		if json.Unmarshal(raw, &value) != nil || UnpersistedCookies[name] {
			continue
		}
		jar[name] = value
	}
	return jar
}

// SaveCookies writes back whatever the session collected, minus the ones we refuse to keep.
// An empty jar writes nothing.
func SaveCookies(cookies map[string]string, dataDir string) {
	jar := map[string]string{}
	for name, value := range cookies {
		if !UnpersistedCookies[name] {
			jar[name] = value
		}
	}
	if len(jar) == 0 {
		return
	}
	path := filepath.Join(dataDir, CookieFilename)
	if err := fsutil.WriteJSONAtomic(path, cookieFile{Version: StateVersion, Cookies: jar}); err != nil {
		slog.Warn(fmt.Sprintf("Could not save %s: %v", path, err))
	}
}

// Now is the current time in the unit the state files store.
func Now() float64 { return backoff.Now() }
