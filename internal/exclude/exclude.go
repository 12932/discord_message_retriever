// Package exclude skips channels you do not want in the archive, by id or by name.
//
// Both the retriever and the top-up build their target list from a guild's channel listing;
// this filters that list before a single message is fetched. Two ways to name a channel:
//
//   - by id, exact and unambiguous. Needs no channel names and works even when the listing
//     cannot be read, so it is the robust core.
//   - by name, a case-insensitive substring, matched against the channel names the guild
//     listing already carries, so it costs no extra request.
//
// A name pattern only ever matches top-level channels, never threads. A thread is skipped
// when its parent channel is skipped, or by giving its own id. That is what makes name
// matching a one-time step: a matched name becomes an id here, and from then on every
// downstream check keys on ids.
//
// Reported, never silent: a substring is easy to make too broad, so a run says which
// channels it dropped and why rather than quietly returning less than you asked for.
package exclude

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"

	"github.com/12932/discord_message_retriever/internal/discord"
)

// Filter is the set of exclusion rules for one run: literal ids plus name substrings.
type Filter struct {
	IDs   map[string]bool
	Names []string // lower-cased once, so matching is a plain substring test
}

// New builds a filter, dropping blank rules and trimming the rest.
func New(ids, names []string) *Filter {
	f := &Filter{IDs: map[string]bool{}}
	for _, id := range ids {
		if id = strings.TrimSpace(id); id != "" {
			f.IDs[id] = true
		}
	}
	for _, name := range names {
		if name = strings.TrimSpace(name); name != "" {
			f.Names = append(f.Names, strings.ToLower(name))
		}
	}
	return f
}

// Empty reports whether the filter has no rules at all.
func (f *Filter) Empty() bool { return f == nil || (len(f.IDs) == 0 && len(f.Names) == 0) }

func (f *Filter) nameHit(name string) bool {
	if len(f.Names) == 0 {
		return false
	}
	low := strings.ToLower(name)
	for _, pattern := range f.Names {
		if strings.Contains(low, pattern) {
			return true
		}
	}
	return false
}

// Match is one channel the listing named that the filter caught, for reporting.
type Match struct {
	ID   string
	Name string
}

// Resolve, given channel objects (carrying id and name), returns the ids to skip.
//
// The excluded set is every id to drop - the literal ones plus every channel whose name
// matched - and matches are the (id, name) pairs found in the listing, for reporting. The
// literal ids are always included even when the listing does not mention them, so an id
// for a channel we cannot see is still skipped.
func (f *Filter) Resolve(channels []json.RawMessage) (map[string]bool, []Match) {
	excluded := map[string]bool{}
	var matched []Match
	if f == nil {
		return excluded, matched
	}
	for id := range f.IDs {
		excluded[id] = true
	}
	for _, raw := range channels {
		var c struct {
			ID   *string `json:"id"`
			Name *string `json:"name"`
		}
		if json.Unmarshal(raw, &c) != nil || c.ID == nil || *c.ID == "" {
			continue
		}
		name := ""
		if c.Name != nil {
			name = *c.Name
		}
		if f.IDs[*c.ID] || f.nameHit(name) {
			excluded[*c.ID] = true
			matched = append(matched, Match{ID: *c.ID, Name: name})
		}
	}
	return excluded, matched
}

// FilterThreads splits threads into the ones to keep and the ids dropped.
//
// A thread goes when its own id is excluded or its parent channel's is - the latter is how
// excluding a forum or text channel takes its posts and threads with it.
func FilterThreads(threads []discord.ThreadSummary, excluded map[string]bool) ([]discord.ThreadSummary, []string) {
	var kept []discord.ThreadSummary
	var dropped []string
	for _, t := range threads {
		if excluded[t.ID] || (t.ParentID != "" && excluded[t.ParentID]) {
			dropped = append(dropped, t.ID)
		} else {
			kept = append(kept, t)
		}
	}
	return kept, dropped
}

// Report logs which channels are being skipped, or nothing when the filter is empty.
//
// matched names the channels found in the listing; excluded may be larger when a literal id
// was given for a channel the listing did not include (a since-hidden channel, or a thread
// named by id), so any surplus is reported as a bare count.
func Report(matched []Match, excluded map[string]bool) {
	if len(excluded) == 0 {
		return
	}
	named := map[string]bool{}
	for _, m := range matched {
		named[m.ID] = true
	}
	unmatched := len(excluded) - len(named)
	if len(matched) == 0 {
		slog.Info(fmt.Sprintf("Excluding %d channel id(s) and their threads", len(excluded)))
		return
	}
	shown := matched
	if len(shown) > 8 {
		shown = shown[:8]
	}
	parts := make([]string, 0, len(shown))
	for _, m := range shown {
		name := m.Name
		if name == "" {
			name = "?"
		}
		parts = append(parts, fmt.Sprintf("#%s (%s)", name, m.ID))
	}
	more := ""
	if len(matched) > 8 {
		more = fmt.Sprintf(", +%d more", len(matched)-8)
	}
	tail := ""
	if unmatched > 0 {
		tail = fmt.Sprintf("; %d more id(s) not in the listing", unmatched)
	}
	slog.Info(fmt.Sprintf("Excluding %d channel(s) and their threads: %s%s%s", len(excluded), strings.Join(parts, ", "), more, tail))
}
