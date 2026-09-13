package discord

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"

	"github.com/12932/discord_message_retriever/internal/snowflake"
)

// Message is one message from the API: the raw bytes, which are what the log stores, plus
// the id every caller keys on.
type Message struct {
	Raw json.RawMessage
	ID  snowflake.ID
}

// MessageView is the slice of a message the tools read. Decode it from Message.Raw (or a
// logfile.Message) when the id and channel are not enough.
type MessageView struct {
	ID        string `json:"id"`
	ChannelID string `json:"channel_id"`
	Content   string `json:"content"`
	Timestamp string `json:"timestamp"`
	Author    struct {
		ID            string `json:"id"`
		Username      string `json:"username"`
		Discriminator string `json:"discriminator"`
	} `json:"author"`
	Attachments  []Attachment  `json:"attachments"`
	Reactions    []Reaction    `json:"reactions"`
	StickerItems []StickerItem `json:"sticker_items"`
}

// Attachment is one entry of a message's attachments list.
type Attachment struct {
	ID          string `json:"id"`
	Filename    string `json:"filename"`
	Size        int64  `json:"size"`
	URL         string `json:"url"`
	ProxyURL    string `json:"proxy_url"`
	ContentType string `json:"content_type"`
}

// Reaction is one entry of a message's reactions list.
type Reaction struct {
	Emoji struct {
		ID       *string `json:"id"`
		Name     *string `json:"name"`
		Animated bool    `json:"animated"`
	} `json:"emoji"`
	Count int `json:"count"`
}

// StickerItem is one entry of a message's sticker_items list.
type StickerItem struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	FormatType int    `json:"format_type"`
}

// --- guilds and channels ------------------------------------------------------------------

// GetGuildChannels is every channel object in the guild.
//
// Fails if the listing could not be fetched. An empty guild and a failed request must not
// look alike, or a guild run would exit 0 having read nothing.
func (c *Client) GetGuildChannels(ctx context.Context, guildID string) ([]json.RawMessage, error) {
	data, err := c.RequestAPIData(ctx, fmt.Sprintf("%s/guilds/%s/channels", APIEndpoint, guildID))
	if err != nil {
		return nil, err
	}
	var channels []json.RawMessage
	if err := json.Unmarshal(data, &channels); err != nil {
		return nil, &APIError{URL: guildID, Detail: "channel listing is not a list"}
	}
	for _, raw := range channels {
		var obj channelObject
		if json.Unmarshal(raw, &obj) == nil && obj.GuildID != nil {
			c.RememberGuild(obj.ID, *obj.GuildID)
		} else if obj.ID != "" {
			c.RememberGuild(obj.ID, guildID)
		}
	}
	return channels, nil
}

// MessageChannelIDs are the ids of the channels that can be asked for messages directly.
// Forums and media channels are skipped here but not lost: their content lives in threads,
// which CollectThreads picks up.
func MessageChannelIDs(channels []json.RawMessage) []string {
	var ids []string
	for _, raw := range channels {
		var obj channelObject
		if json.Unmarshal(raw, &obj) != nil || obj.ID == "" || obj.Type == nil {
			continue
		}
		if MessageChannelTypes[*obj.Type] {
			ids = append(ids, obj.ID)
		}
	}
	if skipped := len(channels) - len(ids); skipped > 0 {
		slog.Info(fmt.Sprintf("Skipping %d channel(s) that cannot hold messages directly", skipped))
	}
	return ids
}

// GetGuildName is the guild's name, or "Unknown Guild".
func (c *Client) GetGuildName(ctx context.Context, guildID string) string {
	data := c.GetAPIData(ctx, fmt.Sprintf("%s/guilds/%s", APIEndpoint, guildID))
	var guild struct {
		Name *string `json:"name"`
	}
	if data == nil || json.Unmarshal(data, &guild) != nil || guild.Name == nil {
		return "Unknown Guild"
	}
	return *guild.Name
}

// GetChannel is the raw channel object, or nil if it could not be fetched.
func (c *Client) GetChannel(ctx context.Context, channelID string) json.RawMessage {
	return c.GetAPIData(ctx, fmt.Sprintf("%s/channels/%s", APIEndpoint, channelID))
}

// DescribeChannelObject reduces a channel object already in hand.
//
// DM-ness is decided by the type field, with the presence of a recipients list as a
// fallback - never by the absence of a "name" key, which is how unnamed group DMs (name:
// null, the default) used to crash the run with a nil channel name.
func (c *Client) DescribeChannelObject(data json.RawMessage) ChannelDescription {
	var obj channelObject
	if len(data) == 0 || json.Unmarshal(data, &obj) != nil {
		return ChannelDescription{Name: "Unknown Channel"}
	}
	if obj.GuildID != nil {
		c.RememberGuild(obj.ID, *obj.GuildID)
	}
	last, hasLast := parseSnowflake(obj.LastMessageID)
	isDM := (obj.Type != nil && DMChannelTypes[*obj.Type]) || obj.Recipients != nil
	if isDM {
		// Group DMs may carry a custom name; without one, label them by their members.
		name := ""
		if obj.Name != nil {
			name = *obj.Name
		}
		if name == "" && obj.Recipients != nil {
			var names []string
			for _, r := range *obj.Recipients {
				if r.Username != nil {
					names = append(names, *r.Username)
				} else {
					names = append(names, "Unknown User")
				}
			}
			name = strings.Join(names, ", ")
		}
		if name == "" {
			name = "Unknown User"
		}
		return ChannelDescription{Name: name, IsDM: true, LastMessageID: last, HasLastMessage: hasLast}
	}
	name := "Unknown Channel"
	if obj.Name != nil && *obj.Name != "" {
		name = *obj.Name
	}
	guild := ""
	if obj.GuildID != nil {
		guild = *obj.GuildID
	}
	return ChannelDescription{Name: name, GuildID: guild, LastMessageID: last, HasLastMessage: hasLast}
}

// DescribeChannel describes a channel from a single request, flattening every failure into
// the "Unknown Channel" description.
func (c *Client) DescribeChannel(ctx context.Context, channelID string) ChannelDescription {
	return c.DescribeChannelObject(c.GetChannel(ctx, channelID))
}

// Probe is what TryDescribeChannel learned about a channel's reachability.
type Probe int

const (
	// ProbeOK: the channel answered.
	ProbeOK Probe = iota
	// ProbeNoAccess: an outright refusal - the only outcome the access backoff may record.
	ProbeNoAccess
	// ProbeError: a rate limit or transport failure; says nothing about access.
	ProbeError
)

// TryDescribeChannel describes a channel and says why if it could not.
//
// The distinction is what the top-up's access backoff turns on: treating a 429 as lost access
// would silently stop reading channels we can still read.
func (c *Client) TryDescribeChannel(ctx context.Context, channelID string) (ChannelDescription, Probe) {
	data, err := c.RequestAPIData(ctx, fmt.Sprintf("%s/channels/%s", APIEndpoint, channelID))
	if err != nil {
		if errors.Is(err, ErrAccessDenied) {
			return ChannelDescription{}, ProbeNoAccess
		}
		slog.Warn(fmt.Sprintf("Could not describe channel %s: %v", channelID, err))
		return ChannelDescription{}, ProbeError
	}
	return c.DescribeChannelObject(data), ProbeOK
}

// GetMessage is one message by id, or nil if it - or the channel - can no longer be read.
//
// Exists to mint a freshly signed attachment URL when a stored one has expired: the message
// object carries the same attachments with a newly signed `url`. A deleted message and a
// channel we have lost access to look the same here, so both come back as nil.
func (c *Client) GetMessage(ctx context.Context, channelID, messageID string) json.RawMessage {
	data, err := c.RequestAPIData(ctx, fmt.Sprintf("%s/channels/%s/messages/%s", APIEndpoint, channelID, messageID))
	if err != nil {
		if !errors.Is(err, ErrAccessDenied) {
			slog.Warn(fmt.Sprintf("Could not refresh message %s: %v", messageID, err))
		}
		return nil
	}
	return data
}

// --- threads ------------------------------------------------------------------------------

func threadSummary(raw json.RawMessage) (ThreadSummary, bool) {
	var obj channelObject
	if json.Unmarshal(raw, &obj) != nil || obj.ID == "" {
		return ThreadSummary{}, false
	}
	last, hasLast := parseSnowflake(obj.LastMessageID)
	parent := ""
	if obj.ParentID != nil {
		parent = *obj.ParentID
	}
	return ThreadSummary{
		ID:             obj.ID,
		LastMessageID:  last,
		HasLastMessage: hasLast,
		IsThread:       obj.Type == nil || ThreadTypes[*obj.Type],
		ParentID:       parent,
	}, true
}

type threadListing struct {
	Threads []json.RawMessage `json:"threads"`
	HasMore bool              `json:"has_more"`
}

// GetActiveThreads is the guild's active threads, optionally only those under parentID.
// One request covers the whole guild. Fails like RequestAPIData: a listing that failed must
// not read as a guild with no threads.
func (c *Client) GetActiveThreads(ctx context.Context, guildID, parentID string) ([]ThreadSummary, error) {
	data, err := c.RequestAPIData(ctx, fmt.Sprintf("%s/guilds/%s/threads/active", APIEndpoint, guildID))
	if err != nil {
		return nil, err
	}
	var listing threadListing
	_ = json.Unmarshal(data, &listing)
	var out []ThreadSummary
	for _, raw := range listing.Threads {
		t, ok := threadSummary(raw)
		if !ok {
			continue
		}
		if parentID != "" && t.ParentID != parentID {
			continue
		}
		out = append(out, t)
	}
	return out, nil
}

// GetArchivedThreads is channelID's public archived threads, walking the pagination.
//
// Pages are keyed by archive timestamp, newest first. Private archived threads use a
// different, membership-based endpoint and are not covered. archive_timestamp drives the
// pagination and deliberately does not reach the record: it dates the archiving rather than
// the last message, and last_message_id answers that question exactly.
func (c *Client) GetArchivedThreads(ctx context.Context, channelID string) ([]ThreadSummary, error) {
	var found []ThreadSummary
	seen := map[string]bool{}
	before := ""
	for {
		u := fmt.Sprintf("%s/channels/%s/threads/archived/public?limit=%d", APIEndpoint, channelID, ArchivePageLimit)
		if before != "" {
			// The cursor is an ISO timestamp whose "+00:00" would decode as a space.
			u += "&before=" + url.QueryEscape(before)
		}
		data, err := c.RequestAPIData(ctx, u)
		if err != nil {
			return found, err
		}
		var listing threadListing
		_ = json.Unmarshal(data, &listing)
		for _, raw := range listing.Threads {
			t, ok := threadSummary(raw)
			if ok && !seen[t.ID] {
				seen[t.ID] = true
				found = append(found, t)
			}
		}
		if len(listing.Threads) == 0 || !listing.HasMore {
			return found, nil
		}
		var last struct {
			ThreadMetadata struct {
				ArchiveTimestamp string `json:"archive_timestamp"`
			} `json:"thread_metadata"`
		}
		_ = json.Unmarshal(listing.Threads[len(listing.Threads)-1], &last)
		cursor := last.ThreadMetadata.ArchiveTimestamp
		if cursor == "" || cursor == before {
			// A page that does not advance would walk against Discord forever.
			slog.Error(fmt.Sprintf("Archive cursor stuck in channel %s; stopping", channelID))
			return found, nil
		}
		before = cursor
	}
}

// CollectThreads is every reachable thread under channels: active plus publicly archived.
//
// Returns the threads and a list of failures. Access denials are skipped quietly - a channel
// we cannot read has unreadable threads too - but API failures are reported, because a
// thread listing that quietly vanished would make the archive incomplete without saying so.
// guildID may be ""; the guild-wide active listing is skipped then.
//
// On a duplicate the first record wins, and the guild-wide active listing runs first, so a
// thread appearing in both keeps the active one - which is the fresher of the two.
func (c *Client) CollectThreads(ctx context.Context, guildID string, channels []json.RawMessage, parentID string) ([]ThreadSummary, []string) {
	var found []ThreadSummary
	var failures []string
	seen := map[string]bool{}
	add := func(threads []ThreadSummary) {
		for _, t := range threads {
			if !seen[t.ID] {
				seen[t.ID] = true
				found = append(found, t)
			}
		}
	}

	if guildID != "" {
		threads, err := c.GetActiveThreads(ctx, guildID, parentID)
		switch {
		case err == nil:
			add(threads)
		case errors.Is(err, ErrAccessDenied):
		default:
			failures = append(failures, fmt.Sprintf("active threads: %v", err))
		}
	}

	for _, raw := range channels {
		var obj channelObject
		if json.Unmarshal(raw, &obj) != nil || obj.ID == "" || obj.Type == nil || !ThreadParentTypes[*obj.Type] {
			continue
		}
		threads, err := c.GetArchivedThreads(ctx, obj.ID)
		switch {
		case err == nil:
			add(threads)
		case errors.Is(err, ErrAccessDenied):
		default:
			failures = append(failures, fmt.Sprintf("archived threads of channel %s: %v", obj.ID, err))
		}
	}
	return found, failures
}

// --- counting -----------------------------------------------------------------------------

// GetMessageCount is roughly how many messages the search index holds for this channel above
// minID (pass hasMin=false for no bound).
//
// The result is an estimate: search is indexed rather than live. It sizes a progress bar and
// nothing else. Returns ok=false when the count could not be obtained - search needs
// permissions plain message listing does not - as distinct from 0, which means the channel
// really has nothing new.
func (c *Client) GetMessageCount(ctx context.Context, channelID string, isDM bool, guildID string, minID snowflake.ID, hasMin bool) (int, bool) {
	var u string
	if isDM {
		// max_id is an upper snowflake bound on the search. This constant decodes to
		// 2030-02-09, i.e. "everything" - it is a far-future sentinel, not a real limit.
		u = fmt.Sprintf("%s/channels/%s/messages/search?max_id=1999999992378852352&include_nsfw=true", APIEndpoint, channelID)
	} else {
		u = fmt.Sprintf("%s/guilds/%s/messages/search?channel_id=%s&include_nsfw=true", APIEndpoint, guildID, channelID)
	}
	if hasMin && minID > 0 {
		u += fmt.Sprintf("&min_id=%d", minID)
	}
	data := c.GetAPIData(ctx, u)
	if data == nil {
		return 0, false
	}
	var result struct {
		TotalResults int `json:"total_results"`
	}
	_ = json.Unmarshal(data, &result)
	return result.TotalResults, true
}

// --- the message walk ---------------------------------------------------------------------

// GetFirstMessageID is a cursor positioned just before the first message we want.
//
// With afterID this is the first message past that cursor; without it, the channel id minus
// one is a snowflake predating every message in the channel. Returns ok=false (and no error)
// when the channel is inaccessible or genuinely empty.
func (c *Client) GetFirstMessageID(ctx context.Context, channelID string, afterID *snowflake.ID) (snowflake.ID, bool, error) {
	u := fmt.Sprintf("%s/channels/%s/messages?limit=%d", APIEndpoint, channelID, MsgLimit)
	if afterID != nil {
		// Explicitly against nil: zero is a legitimate cursor meaning "older than any
		// message", which is what a pre-2015 --after clamps to.
		u += fmt.Sprintf("&after=%d", *afterID)
	} else {
		cid, err := snowflake.Parse(channelID)
		if err != nil {
			return 0, false, &APIError{URL: u, Detail: "channel id is not a snowflake"}
		}
		u += fmt.Sprintf("&after=%d", int64(cid)-1)
	}
	data, err := c.RequestAPIData(ctx, u)
	if err != nil {
		if errors.Is(err, ErrAccessDenied) {
			return 0, false, nil
		}
		return 0, false, err
	}
	page, err := decodePage(data)
	if err != nil || len(page) == 0 {
		return 0, false, err
	}
	// Discord returns the messages closest to the cursor, newest first, so the last entry is
	// the oldest one we want; step back by one to make the cursor exclusive.
	return page[len(page)-1].ID - 1, true, nil
}

// decodePage reads a page of messages, newest first as Discord sends them. Messages without
// a usable id are dropped: one malformed entry hours into a run must not end it, and an
// id-less message cannot steer the walk anyway.
func decodePage(data json.RawMessage) ([]Message, error) {
	var raws []json.RawMessage
	if err := json.Unmarshal(data, &raws); err != nil {
		return nil, &APIError{Detail: "message page is not a list"}
	}
	page := make([]Message, 0, len(raws))
	for _, raw := range raws {
		var probe struct {
			ID *string `json:"id"`
		}
		if json.Unmarshal(raw, &probe) != nil || probe.ID == nil {
			continue
		}
		id, err := snowflake.Parse(*probe.ID)
		if err != nil {
			continue
		}
		page = append(page, Message{Raw: raw, ID: id})
	}
	return page, nil
}

// ErrStop may be returned by a page callback to end the walk without error.
var ErrStop = errors.New("stop")

// IterMessagePages walks a channel forwards from afterID, handing pages to fn oldest-first.
//
// Stops when the channel runs out, or once untilID is passed if one is given. Errors
// propagate as *APIError: what a failure means depends on the caller, so this deliberately
// does not decide.
func (c *Client) IterMessagePages(ctx context.Context, channelID string, afterID snowflake.ID, untilID *snowflake.ID, fn func(page []Message) error) error {
	cursor := afterID
	for {
		u := fmt.Sprintf("%s/channels/%s/messages?after=%d&limit=%d", APIEndpoint, channelID, cursor, MsgLimit)
		data, err := c.RequestAPIData(ctx, u)
		if err != nil {
			return err
		}
		page, err := decodePage(data)
		if err != nil {
			return err
		}
		if len(page) == 0 {
			return nil
		}
		// Discord returns newest-first; callers want chronological.
		for i, j := 0, len(page)-1; i < j; i, j = i+1, j-1 {
			page[i], page[j] = page[j], page[i]
		}
		advanced := page[len(page)-1].ID
		reachedBound := false
		if untilID != nil {
			kept := page[:0]
			for _, m := range page {
				if m.ID > *untilID {
					reachedBound = true
					continue
				}
				kept = append(kept, m)
			}
			page = kept
		}
		if len(page) > 0 {
			if advanced <= cursor {
				// Cannot happen against a healthy API, but a stuck cursor would spin this
				// loop against Discord forever, so refuse to continue.
				slog.Error(fmt.Sprintf("Cursor stuck at %d in channel %s; stopping", cursor, channelID))
				return nil
			}
			cursor = advanced
			if err := fn(page); err != nil {
				if errors.Is(err, ErrStop) {
					return nil
				}
				return err
			}
		}
		if reachedBound {
			return nil
		}
	}
}
