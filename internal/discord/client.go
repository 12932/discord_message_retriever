package discord

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"sync"
	"time"

	"github.com/12932/discord_message_retriever/internal/identity"
	"github.com/12932/discord_message_retriever/internal/throttle"
)

// APIEndpoint is the API base every URL in this package is built on.
const APIEndpoint = "https://discord.com/api/v9"

// MsgLimit is the page size for the message walk: the API's maximum, and deliberately not
// what a real client asks for. The page size is one weak signal on a request whose TLS,
// HTTP/2 and header story all check out, whereas halving it would double the number of
// requests for the same messages, and sustained request rate is the thing that actually
// draws rate limits.
const MsgLimit = 100

// ArchivePageLimit is the page size for archived-thread listings; same trade.
const ArchivePageLimit = 100

// Retry policy. Discord rate limits message listing aggressively, and a 429 or a blip must
// never be mistaken for "this channel has no more messages".
var (
	MaxAttempts = 5
	BackoffBase = 1.5
	MaxBackoff  = 60.0
	// A wait the server explicitly asked for is trusted well past our own backoff cap -
	// Discord sometimes wants minutes - but still bounded, so a garbage retry-after header
	// cannot park a run for hours.
	MaxServerDelay = 15 * 60.0
)

// AccessDeniedStatus are the statuses that mean "you cannot read this", not "try again".
var AccessDeniedStatus = map[int]bool{401: true, 403: true, 404: true}

// ErrAccessDenied is matched with errors.Is against errors from this package when Discord
// refused the request outright.
var ErrAccessDenied = errors.New("access denied")

// APIError is a request that could not be completed. Denied marks an outright refusal, which
// callers distinguish from a transient failure - the access backoff depends on it.
type APIError struct {
	URL    string
	Status int
	Detail string
	Denied bool
}

func (e *APIError) Error() string {
	if e.Status > 0 && e.Detail != "" {
		return fmt.Sprintf("HTTP %d for %s: %s", e.Status, e.URL, e.Detail)
	}
	if e.Status > 0 {
		return fmt.Sprintf("HTTP %d for %s", e.Status, e.URL)
	}
	return fmt.Sprintf("%s: %s", e.URL, e.Detail)
}

// Is lets errors.Is(err, ErrAccessDenied) work.
func (e *APIError) Is(target error) bool { return target == ErrAccessDenied && e.Denied }

// IsRetryableStatus reports whether a status is worth retrying. 429 is Discord pushing back.
// Anything >= 500 covers both Discord's own 5xx and the Cloudflare edge in front of it,
// whose 520-524 blips used to be treated as fatal and truncate a channel mid-run.
func IsRetryableStatus(status int) bool { return status == 429 || status >= 500 }

// BackoffDelay is our own retry wait for the Nth attempt, in seconds.
func BackoffDelay(attempt int) float64 {
	return math.Min(math.Pow(BackoffBase, float64(attempt)), MaxBackoff)
}

// RetryDelay is how long to wait before retrying, preferring Discord's own advice. The
// server's number is honoured even when it exceeds our own backoff cap: sleeping shorter
// than asked just spends another attempt on a guaranteed 429.
func RetryDelay(resp Response, attempt int) float64 {
	for _, name := range []string{"retry-after", "x-ratelimit-reset-after"} {
		if v := resp.Header(name); v != "" {
			var f float64
			if _, err := fmt.Sscanf(v, "%g", &f); err == nil {
				return math.Min(f, MaxServerDelay)
			}
		}
	}
	return BackoffDelay(attempt)
}

// Client is an authenticated Discord API client with the request identity resolved once.
type Client struct {
	transport Transport
	token     string
	identity  *identity.Identity
	superProp string
	dataDir   string

	// Throttle is the per-route pacer every request goes through.
	Throttle *throttle.Adaptive
	// Sleep is what retries wait with; tests replace it.
	Sleep func(time.Duration)

	mu            sync.Mutex
	channelGuilds map[string]string
}

// ErrNoToken is returned by Connect when DISCORD_TOKEN is unset.
var ErrNoToken = errors.New("DISCORD_TOKEN is not set; export your Discord token in that environment variable")

// Token reads the Discord token from the environment.
func Token() (string, error) {
	token := os.Getenv("DISCORD_TOKEN")
	if token == "" {
		return "", ErrNoToken
	}
	return token, nil
}

// Connect builds the production client: identity and cookies loaded from dataDir, a
// tls-client session with the Chrome profile, and the build number resolved through that
// same session before the token is ever used - those are unauthenticated page loads, which is
// exactly what a browser does first.
func Connect(token, dataDir string) (*Client, error) {
	id := identity.LoadIdentity(dataDir)
	transport, err := NewTLSTransport(identity.LoadCookies(dataDir))
	if err != nil {
		return nil, err
	}
	c := New(transport, token)
	c.identity = id
	c.dataDir = dataDir
	build := id.ResolveBuildNumber(c.pageGetter(), identity.Now())
	c.superProp = identity.BuildSuperProperties(build, identity.UserAgent)
	return c, nil
}

// New builds a client over any Transport with a fixed identity. Tests use this with a Fake.
func New(transport Transport, token string) *Client {
	c := &Client{
		transport:     transport,
		token:         token,
		Throttle:      throttle.New(),
		Sleep:         time.Sleep,
		channelGuilds: map[string]string{},
	}
	c.identity = &identity.Identity{InstallationID: "test.installation"}
	c.superProp = identity.BuildSuperProperties(identity.FallbackBuildNumber, identity.UserAgent)
	return c
}

// pageGetter fetches an unauthenticated page with navigation-shaped headers.
func (c *Client) pageGetter() identity.PageGetter {
	return func(url string) (int, string, error) {
		resp, err := c.transport.Do(context.Background(), Request{Method: "GET", URL: url, Headers: identity.NavigationHeaders()})
		if err != nil {
			return 0, "", err
		}
		return resp.Status, string(resp.Body), nil
	}
}

// Close persists what should outlive the run - the identity and the cookie jar - and
// releases the transport. Everything it writes is an optimisation, so a path that skips it
// costs continuity, not correctness.
func (c *Client) Close() {
	if c.identity != nil && c.identity.Path != "" {
		c.identity.Save()
	}
	if c.dataDir != "" {
		identity.SaveCookies(c.transport.Cookies(), c.dataDir)
	}
	c.transport.Close()
}

// RememberGuild notes which guild a channel belongs to, for the Referer on later requests
// about it. Populated only where a guild id was already being read off a response, so it
// costs no extra requests.
func (c *Client) RememberGuild(channelID, guildID string) {
	if channelID == "" || guildID == "" {
		return
	}
	c.mu.Lock()
	c.channelGuilds[channelID] = guildID
	c.mu.Unlock()
}

// GuildOf is the guild a channel is known to belong to, or "".
func (c *Client) GuildOf(channelID string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.channelGuilds[channelID]
}

func (c *Client) headers(method, url string) []identity.Header {
	c.mu.Lock()
	guilds := make(map[string]string, len(c.channelGuilds))
	for k, v := range c.channelGuilds {
		guilds[k] = v
	}
	c.mu.Unlock()
	return identity.BuildHeaders(method, url, c.token, c.superProp, c.identity.InstallationID, guilds)
}

// Do performs one authenticated request with no retries, feeding the outcome to the
// throttle. It is the primitive the deleter uses for its DELETEs, where the status itself is
// the answer; reads should go through RequestAPIData.
func (c *Client) Do(ctx context.Context, method, url string) (Response, error) {
	c.Throttle.Wait(url)
	resp, err := c.transport.Do(ctx, Request{Method: method, URL: url, Headers: c.headers(method, url)})
	if err != nil {
		return Response{}, err
	}
	c.Throttle.Observe(url, resp.Status, throttle.Headers(resp.Headers))
	return resp, nil
}

// RequestAPIData GETs url, retrying rate limits and transient failures.
//
// Returns the raw JSON body. Returns an *APIError with Denied set if Discord refuses the
// request, or a plain *APIError if it could not be completed. Never returns a nil body with a
// nil error, so callers cannot mistake a failed request for an empty result.
func (c *Client) RequestAPIData(ctx context.Context, url string) (json.RawMessage, error) {
	var lastError string
	for attempt := 1; attempt <= MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var delay float64
		resp, err := c.Do(ctx, "GET", url)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastError = fmt.Sprintf("transport error (%v)", err)
			delay = BackoffDelay(attempt)
		} else {
			if AccessDeniedStatus[resp.Status] {
				return nil, &APIError{URL: url, Status: resp.Status, Denied: true}
			}
			if !IsRetryableStatus(resp.Status) {
				if resp.Status >= 400 {
					return nil, &APIError{URL: url, Status: resp.Status, Detail: truncate(string(resp.Body), 200)}
				}
				if !json.Valid(resp.Body) {
					return nil, &APIError{URL: url, Detail: "malformed JSON"}
				}
				return json.RawMessage(resp.Body), nil
			}
			lastError = fmt.Sprintf("HTTP %d", resp.Status)
			delay = RetryDelay(resp, attempt)
		}
		if attempt == MaxAttempts {
			break
		}
		slog.Warn(fmt.Sprintf("%s for %s - retrying in %.1fs (attempt %d/%d)", lastError, url, delay, attempt, MaxAttempts))
		c.Sleep(time.Duration(delay * float64(time.Second)))
	}
	return nil, &APIError{URL: url, Detail: fmt.Sprintf("gave up after %d attempts: %s", MaxAttempts, lastError)}
}

// GetAPIData is a best-effort GET for optional metadata, where a default is an acceptable
// answer. Returns nil on failure. Do not use on the message pagination path, where nil is
// indistinguishable from "no more messages" - use RequestAPIData there.
func (c *Client) GetAPIData(ctx context.Context, url string) json.RawMessage {
	data, err := c.RequestAPIData(ctx, url)
	if err != nil {
		slog.Error(err.Error())
		return nil
	}
	return data
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
