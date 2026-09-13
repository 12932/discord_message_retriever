// Package testutil holds the fake Discord the tests run against - a port of the Python
// suite's conftest.py - so no test needs a token and none ever touches a real guild.
package testutil

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/12932/discord_message_retriever/internal/discord"
	"github.com/12932/discord_message_retriever/internal/snowflake"
)

// Message is a minimal message shaped like Discord's, for building fixtures.
func Message(id int64, channelID, content, username string) map[string]any {
	return map[string]any{
		"id":          strconv.FormatInt(id, 10),
		"channel_id":  channelID,
		"content":     content,
		"author":      map[string]any{"id": "999", "username": username, "discriminator": "0"},
		"attachments": []any{},
	}
}

// Msg is Message with the usual defaults: channel 100, "hello", alice.
func Msg(id int64) map[string]any { return Message(id, "100", "hello", "alice") }

// ThreadObject is a thread shaped like Discord's, as the /threads/* listings return them.
func ThreadObject(threadID, parentID string, lastMessageID int64, threadType int) map[string]any {
	thread := map[string]any{"id": threadID, "parent_id": parentID, "type": threadType}
	if lastMessageID > 0 {
		thread["last_message_id"] = strconv.FormatInt(lastMessageID, 10)
	}
	return thread
}

// SnowflakeAt is a message id whose encoded creation time is daysAgo days in the past.
//
// Worth knowing before writing any test that touches the dormancy schedule: small ids like
// 1000 shift right to zero, so they all decode to the Discord epoch, 2015-01-01. Every stock
// fixture is therefore over a decade "old" and lands in the slowest re-check tier. Use this
// to build a cursor that is genuinely recent.
func SnowflakeAt(daysAgo float64) int64 {
	when := time.Now().Add(-time.Duration(daysAgo * 24 * float64(time.Hour)))
	return int64(snowflake.FromTime(when))
}

// Options tunes the fake Discord.
type Options struct {
	// DieAfterPages makes message requests answer 503 after this many pages (0 = never).
	DieAfterPages int
	// Denied channels answer 403 to message requests.
	Denied []string
	// GuildName is what /guilds/{id} answers.
	GuildName string
	// Threads, if set, are returned by the guild-wide active listing.
	ActiveThreads []map[string]any
	// ArchivedThreads, keyed by parent channel id, are returned by the archived listing.
	ArchivedThreads map[string][]map[string]any
	// Override lets a test take over any URL containing the key. It runs first. An override
	// that returns a zero Response (Status 0) and nil error declines, and the request falls
	// through to the fake's normal handling.
	Override map[string]discord.Handler
}

// Paging is a fake Discord that implements real after/limit pagination over live messages,
// plus the listings the retriever and top-up consult.
type Paging struct {
	opts      Options
	byChannel map[string][]map[string]any
	mu        sync.Mutex
	pages     int
}

// NewPaging builds a fake Discord over the given live messages.
func NewPaging(live []map[string]any, opts Options) *Paging {
	p := &Paging{opts: opts, byChannel: map[string][]map[string]any{}}
	for _, m := range live {
		cid := m["channel_id"].(string)
		p.byChannel[cid] = append(p.byChannel[cid], m)
	}
	if p.opts.GuildName == "" {
		p.opts.GuildName = "TestGuild"
	}
	return p
}

// Pages is how many message pages have been served.
func (p *Paging) Pages() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pages
}

func msgID(m map[string]any) int64 {
	id, _ := strconv.ParseInt(m["id"].(string), 10, 64)
	return id
}

func query(u, key string) (string, bool) {
	_, q, ok := strings.Cut(u, "?")
	if !ok {
		return "", false
	}
	for _, part := range strings.Split(q, "&") {
		if k, v, ok := strings.Cut(part, "="); ok && k == key {
			return v, true
		}
	}
	return "", false
}

func pathOf(u string) string {
	path, _, _ := strings.Cut(u, "?")
	return path
}

// Handler is the discord.Handler for this fake.
func (p *Paging) Handler(req discord.Request) (discord.Response, error) {
	u := req.URL
	for key, h := range p.opts.Override {
		if strings.Contains(u, key) {
			resp, err := h(req)
			if err != nil || resp.Status != 0 {
				return resp, err
			}
		}
	}
	path := pathOf(u)

	// Guild search carries the channel in the query string; DM search in the path.
	if strings.Contains(path, "/messages/search") {
		channelID, ok := query(u, "channel_id")
		if !ok {
			channelID = strings.Split(strings.SplitN(u, "/channels/", 2)[1], "/")[0]
		}
		var minID int64
		if v, ok := query(u, "min_id"); ok {
			minID, _ = strconv.ParseInt(v, 10, 64)
		}
		count := 0
		for _, m := range p.byChannel[channelID] {
			if msgID(m) > minID {
				count++
			}
		}
		return discord.JSON(map[string]any{"total_results": count}), nil
	}

	if strings.HasSuffix(path, "/threads/active") {
		threads := p.opts.ActiveThreads
		if threads == nil {
			threads = []map[string]any{}
		}
		return discord.JSON(map[string]any{"threads": threads}), nil
	}
	if strings.Contains(path, "/threads/archived/") {
		channelID := strings.Split(strings.SplitN(u, "/channels/", 2)[1], "/")[0]
		threads := p.opts.ArchivedThreads[channelID]
		if threads == nil {
			threads = []map[string]any{}
		}
		return discord.JSON(map[string]any{"threads": threads, "has_more": false}), nil
	}

	// The guild's channel listing: every channel this fake holds messages for.
	if strings.Contains(path, "/guilds/") && strings.HasSuffix(path, "/channels") {
		ids := make([]string, 0, len(p.byChannel))
		for cid := range p.byChannel {
			ids = append(ids, cid)
		}
		sort.Strings(ids)
		listing := make([]map[string]any, 0, len(ids))
		for _, cid := range ids {
			listing = append(listing, map[string]any{"id": cid, "type": 0, "name": "chan-" + cid})
		}
		return discord.JSON(listing), nil
	}

	if !strings.Contains(path, "/channels/") {
		return discord.JSON(map[string]any{"name": p.opts.GuildName}), nil
	}

	channelID := strings.Split(strings.SplitN(path, "/channels/", 2)[1], "/")[0]
	if !strings.Contains(path, "/messages") {
		// The honest fake: last_message_id is what real Discord reports, the channel's true
		// newest id, as a string just like the real API sends it. Channels this fake holds
		// nothing for omit the field, like a channel that never held a message.
		channel := map[string]any{"id": channelID, "name": "chan-" + channelID, "guild_id": "1", "type": 0}
		if msgs := p.byChannel[channelID]; len(msgs) > 0 {
			var newest int64
			for _, m := range msgs {
				newest = max(newest, msgID(m))
			}
			channel["last_message_id"] = strconv.FormatInt(newest, 10)
		}
		return discord.JSON(channel), nil
	}
	for _, d := range p.opts.Denied {
		if d == channelID {
			return discord.Status(403), nil
		}
	}

	p.mu.Lock()
	p.pages++
	pages := p.pages
	p.mu.Unlock()
	if p.opts.DieAfterPages > 0 && pages > p.opts.DieAfterPages {
		return discord.Status(503), nil
	}

	afterText, _ := query(u, "after")
	after, _ := strconv.ParseInt(afterText, 10, 64)
	var newer []map[string]any
	for _, m := range p.byChannel[channelID] {
		if msgID(m) > after {
			newer = append(newer, m)
		}
	}
	sort.Slice(newer, func(i, j int) bool { return msgID(newer[i]) < msgID(newer[j]) })
	if len(newer) > 100 {
		newer = newer[:100]
	}
	// Discord returns newest-first.
	for i, j := 0, len(newer)-1; i < j; i, j = i+1, j-1 {
		newer[i], newer[j] = newer[j], newer[i]
	}
	if newer == nil {
		newer = []map[string]any{}
	}
	return discord.JSON(newer), nil
}

// NewClient wires a discord.Client to this fake with retries that never sleep.
func (p *Paging) NewClient() (*discord.Client, *discord.Fake) {
	fake := discord.NewFake(p.Handler)
	return InstantClient(fake), fake
}

// InstantClient builds a client over fake whose retries and throttle never sleep.
func InstantClient(fake *discord.Fake) *discord.Client {
	c := discord.New(fake, "test-token")
	c.Sleep = func(time.Duration) {}
	c.Throttle = NoSleepThrottle()
	return c
}

// RawMessages marshals maps into the raw form the API layer hands out.
func RawMessages(msgs []map[string]any) []json.RawMessage {
	out := make([]json.RawMessage, len(msgs))
	for i, m := range msgs {
		out[i], _ = json.Marshal(m)
	}
	return out
}

// IDs is a helper for assertions: the ids in a page, as int64s.
func IDs(page []discord.Message) []int64 {
	out := make([]int64, len(page))
	for i, m := range page {
		out[i] = int64(m.ID)
	}
	return out
}

// Sprintf is fmt.Sprintf, re-exported so fixture builders read tersely.
var Sprintf = fmt.Sprintf
