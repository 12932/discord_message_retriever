// Package discord is the API client: the session that looks like a real client, the
// request loop with its retries and pacing, and the listings and message walk every tool
// builds on. This file holds the value types those share.
package discord

import (
	"strconv"

	"github.com/12932/discord_message_retriever/internal/snowflake"
)

// Channel types from Discord's channel-type enum. Categories (4) and directories (14) hold
// nothing; forums (15) and media (16) hold their content in threads, which the guild channel
// listing does not include - those are reached through the thread listings instead.
const (
	TypeGuildText          = 0
	TypeDM                 = 1
	TypeGuildVoice         = 2
	TypeGroupDM            = 3
	TypeGuildCategory      = 4
	TypeGuildAnnouncement  = 5
	TypeAnnouncementThread = 10
	TypePublicThread       = 11
	TypePrivateThread      = 12
	TypeGuildStageVoice    = 13
	TypeGuildDirectory     = 14
	TypeGuildForum         = 15
	TypeGuildMedia         = 16
)

// MessageChannelTypes can be asked for messages directly.
var MessageChannelTypes = map[int]bool{
	TypeGuildText: true, TypeGuildVoice: true, TypeGuildAnnouncement: true, TypeGuildStageVoice: true,
}

// DMChannelTypes decide DM-ness. It used to be inferred from a missing "name" key, which
// broke on group DMs: their objects carry name: null until someone sets one.
var DMChannelTypes = map[int]bool{TypeDM: true, TypeGroupDM: true}

// ThreadTypes are threads. Threads are ordinary channels once their ids are known - same
// /messages endpoint, same pagination - they are just listed differently.
var ThreadTypes = map[int]bool{TypeAnnouncementThread: true, TypePublicThread: true, TypePrivateThread: true}

// ThreadParentTypes can have their threads listed. Voice channels cannot hold threads; for
// forums and media the threads are the only content there is.
var ThreadParentTypes = map[int]bool{TypeGuildText: true, TypeGuildAnnouncement: true, TypeGuildForum: true, TypeGuildMedia: true}

// ThreadSummary is what a thread listing already told us, reduced to the fields callers use.
//
// These listings are walked on every top-up anyway. Extracting only the id threw away
// last_message_id, which is the whole difference between a thread that has gone quiet and
// one that has just been revived - and it costs nothing to keep.
type ThreadSummary struct {
	ID string
	// Highest message snowflake Discord reports for the thread; HasLastMessage is false when
	// absent. Compared against the log's cursor it is a free "there is something new here"
	// signal; absent means "no idea", never "nothing".
	LastMessageID  snowflake.ID
	HasLastMessage bool
	// Whether the object's declared type really is a thread type. These endpoints return
	// threads by definition, so a missing type is trusted; a present and wrong one is not.
	// This may only ever withhold a deferral, never a fetch.
	IsThread bool
	// The parent channel's id, or "" when the listing omitted it. Carried so a thread can
	// be excluded along with its parent without a second lookup.
	ParentID string
}

// ChannelDescription is what one `GET /channels/{id}` answers, reduced to what callers use.
type ChannelDescription struct {
	Name    string
	IsDM    bool
	GuildID string
	// Highest message snowflake Discord reports for the channel. Moves forward on every
	// message create, but may point at a since-deleted message - it can overstate activity,
	// so it is a hint for planning, never a gate on fetching.
	LastMessageID  snowflake.ID
	HasLastMessage bool
}

// channelObject is the projection of a channel or thread object the client reads.
type channelObject struct {
	ID            string       `json:"id"`
	Type          *int         `json:"type"`
	Name          *string      `json:"name"`
	GuildID       *string      `json:"guild_id"`
	ParentID      *string      `json:"parent_id"`
	LastMessageID *string      `json:"last_message_id"`
	Recipients    *[]recipient `json:"recipients"`
}

type recipient struct {
	Username *string `json:"username"`
}

// parseSnowflake reads an optional string snowflake, reporting absence rather than erroring.
func parseSnowflake(value *string) (snowflake.ID, bool) {
	if value == nil {
		return 0, false
	}
	id, err := snowflake.Parse(*value)
	if err != nil {
		return 0, false
	}
	return id, true
}

// itoa is strconv.Itoa, named for readability at call sites building URLs.
func itoa(i int) string { return strconv.Itoa(i) }
