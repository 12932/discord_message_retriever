package discord

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/url"
	"strings"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
	tlsclient "github.com/bogdanfinn/tls-client"
	"github.com/bogdanfinn/tls-client/profiles"

	"github.com/12932/discord_message_retriever/internal/identity"
)

// Timeouts, both bounded, which is the part that matters: an unbounded read can hang a run
// indefinitely now that failures retry instead of bailing out on the first error.
const (
	ConnectTimeout = 3300 * time.Millisecond
	TotalTimeout   = 30 * time.Second
)

// pseudoHeaderOrder is Chrome's HTTP/2 pseudo-header order.
var pseudoHeaderOrder = []string{":method", ":authority", ":scheme", ":path"}

// tlsTransport is the production Transport: a tls-client session speaking with the Chrome
// profile that matches identity.UserAgent, so the TLS ClientHello and the HTTP/2 SETTINGS
// frame agree with what the headers claim. Headers are sent exactly as given, in the order
// given - tls-client adds nothing of its own, which is why identity.BuildHeaders carries the
// full Chrome set rather than only the Discord-specific tail.
type tlsTransport struct {
	client tlsclient.HttpClient
	origin *url.URL
}

// NewTLSTransport opens a session with the pinned Chrome profile, seeded with cookies from a
// previous run so it presents as one long-lived installation.
func NewTLSTransport(cookies map[string]string) (Transport, error) {
	profile, ok := profiles.MappedTLSClients[identity.Impersonate]
	if !ok {
		return nil, fmt.Errorf("tls-client has no profile named %q", identity.Impersonate)
	}
	jar := tlsclient.NewCookieJar()
	client, err := tlsclient.NewHttpClient(tlsclient.NewNoopLogger(),
		tlsclient.WithClientProfile(profile),
		tlsclient.WithCookieJar(jar),
		tlsclient.WithTimeoutMilliseconds(int(TotalTimeout/time.Millisecond)),
		tlsclient.WithDialer(net.Dialer{Timeout: ConnectTimeout}),
		// The tool follows a redirect only where a browser would; the API never redirects
		// and the login page is fetched at its final URL.
		tlsclient.WithNotFollowRedirects(),
	)
	if err != nil {
		return nil, err
	}
	origin, _ := url.Parse(identity.Origin)
	t := &tlsTransport{client: client, origin: origin}
	if len(cookies) > 0 {
		seeded := make([]*fhttp.Cookie, 0, len(cookies))
		for name, value := range cookies {
			seeded = append(seeded, &fhttp.Cookie{Name: name, Value: value, Domain: "discord.com", Path: "/"})
		}
		client.SetCookies(origin, seeded)
	}
	return t, nil
}

// Do implements Transport.
func (t *tlsTransport) Do(ctx context.Context, req Request) (Response, error) {
	var body io.Reader
	if req.Body != nil {
		body = bytes.NewReader(req.Body)
	}
	hreq, err := fhttp.NewRequestWithContext(ctx, req.Method, req.URL, body)
	if err != nil {
		return Response{}, err
	}
	header := fhttp.Header{}
	order := make([]string, 0, len(req.Headers))
	for _, h := range req.Headers {
		header[h.Key] = []string{h.Value}
		order = append(order, h.Key)
	}
	header[fhttp.HeaderOrderKey] = order
	header[fhttp.PHeaderOrderKey] = pseudoHeaderOrder
	hreq.Header = header

	resp, err := t.client.Do(hreq)
	if err != nil {
		return Response{}, err
	}
	defer resp.Body.Close()
	decoded := fhttp.DecompressBody(resp)
	payload, err := io.ReadAll(decoded)
	if err != nil {
		return Response{}, err
	}
	headers := make(map[string]string, len(resp.Header))
	for k, v := range resp.Header {
		if len(v) > 0 {
			headers[strings.ToLower(k)] = v[0]
		}
	}
	return Response{Status: resp.StatusCode, Headers: headers, Body: payload}, nil
}

// Cookies implements Transport.
func (t *tlsTransport) Cookies() map[string]string {
	out := map[string]string{}
	for _, c := range t.client.GetCookies(t.origin) {
		out[c.Name] = c.Value
	}
	return out
}

// Close implements Transport.
func (t *tlsTransport) Close() { t.client.CloseIdleConnections() }
