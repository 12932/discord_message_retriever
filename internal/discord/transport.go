package discord

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"

	"github.com/12932/discord_message_retriever/internal/identity"
)

// Request is one HTTP exchange as the client sees it: headers travel in wire order.
type Request struct {
	Method  string
	URL     string
	Headers []identity.Header
	Body    []byte
}

// Response is what came back. Header keys are lower-cased; the body is fully read and
// decompressed.
type Response struct {
	Status  int
	Headers map[string]string
	Body    []byte
}

// Header looks a response header up case-insensitively.
func (r Response) Header(name string) string {
	if v, ok := r.Headers[strings.ToLower(name)]; ok {
		return v
	}
	for k, v := range r.Headers {
		if strings.EqualFold(k, name) {
			return v
		}
	}
	return ""
}

// Transport performs requests. Production uses the tls-client adapter; tests use a Fake.
// An error from Do is a transport failure (connection, timeout); an HTTP error status is a
// normal Response.
type Transport interface {
	Do(ctx context.Context, req Request) (Response, error)
	// Cookies is the jar's current contents for discord.com, for persistence between runs.
	Cookies() map[string]string
	Close()
}

// Handler answers a request in a Fake. Returning a non-nil error simulates a transport
// failure.
type Handler func(req Request) (Response, error)

// Fake is an in-memory Transport backed by a Handler. It records every request so tests can
// assert on what was asked, and how often.
type Fake struct {
	Handler Handler

	mu       sync.Mutex
	requests []Request
	cookies  map[string]string
}

// NewFake returns a Fake answering with handler.
func NewFake(handler Handler) *Fake {
	return &Fake{Handler: handler, cookies: map[string]string{}}
}

// Do implements Transport.
func (f *Fake) Do(_ context.Context, req Request) (Response, error) {
	f.mu.Lock()
	f.requests = append(f.requests, req)
	f.mu.Unlock()
	if f.Handler == nil {
		return Response{}, errors.New("fake transport has no handler")
	}
	resp, err := f.Handler(req)
	if err != nil {
		return Response{}, err
	}
	if resp.Headers == nil {
		resp.Headers = map[string]string{}
	}
	return resp, nil
}

// Cookies implements Transport.
func (f *Fake) Cookies() map[string]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]string, len(f.cookies))
	for k, v := range f.cookies {
		out[k] = v
	}
	return out
}

// SetCookie plants a cookie the fake will report, for persistence tests.
func (f *Fake) SetCookie(name, value string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cookies[name] = value
}

// Close implements Transport.
func (f *Fake) Close() {}

// Requests is every request made so far, in order.
func (f *Fake) Requests() []Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Request(nil), f.requests...)
}

// URLs is every requested URL, in order.
func (f *Fake) URLs() []string {
	reqs := f.Requests()
	out := make([]string, len(reqs))
	for i, r := range reqs {
		out[i] = r.URL
	}
	return out
}

// Count is how many requests matched the substring.
func (f *Fake) Count(substr string) int {
	n := 0
	for _, u := range f.URLs() {
		if strings.Contains(u, substr) {
			n++
		}
	}
	return n
}

// JSON builds a 200 response carrying v as JSON. Panics if v cannot be marshalled, which in
// a test is the right answer.
func JSON(v any) Response {
	body, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return Response{Status: 200, Headers: map[string]string{"content-type": "application/json"}, Body: body}
}

// Status builds an empty response with the given status.
func Status(code int) Response {
	return Response{Status: code, Headers: map[string]string{}}
}

// WithHeader returns a copy of r with one header set.
func (r Response) WithHeader(name, value string) Response {
	headers := make(map[string]string, len(r.Headers)+1)
	for k, v := range r.Headers {
		headers[k] = v
	}
	headers[strings.ToLower(name)] = value
	r.Headers = headers
	return r
}
