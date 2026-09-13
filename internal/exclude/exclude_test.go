package exclude

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/12932/discord_message_retriever/internal/discord"
)

func channel(id int, name string) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"id": "%d", "name": %q}`, id, name))
}

func idsOf(matched []Match) map[string]bool {
	out := map[string]bool{}
	for _, m := range matched {
		out[m.ID] = true
	}
	return out
}

func TestAnEmptyFilterMatchesNothing(t *testing.T) {
	f := New(nil, nil)
	assert.True(t, f.Empty())
	excluded, matched := f.Resolve([]json.RawMessage{channel(1, "general"), channel(2, "mod-log")})
	assert.Empty(t, excluded)
	assert.Empty(t, matched)
	var nilFilter *Filter
	assert.True(t, nilFilter.Empty())
	excluded, _ = nilFilter.Resolve(nil)
	assert.Empty(t, excluded)
}

func TestALiteralIDIsExcluded(t *testing.T) {
	f := New([]string{"2"}, nil)
	excluded, matched := f.Resolve([]json.RawMessage{channel(1, "general"), channel(2, "mod-log")})
	assert.Equal(t, map[string]bool{"2": true}, excluded)
	assert.Equal(t, []Match{{ID: "2", Name: "mod-log"}}, matched)
}

func TestANameSubstringIsMatchedCaseInsensitively(t *testing.T) {
	f := New(nil, []string{"MOD"})
	excluded, matched := f.Resolve([]json.RawMessage{channel(1, "general"), channel(2, "mod-log"), channel(3, "Moderators")})
	assert.Equal(t, map[string]bool{"2": true, "3": true}, excluded)
	assert.Equal(t, map[string]bool{"2": true, "3": true}, idsOf(matched))
}

func TestIDsAndNamesCombine(t *testing.T) {
	f := New([]string{"1"}, []string{"log"})
	excluded, _ := f.Resolve([]json.RawMessage{channel(1, "general"), channel(2, "mod-log"), channel(3, "chat")})
	assert.Equal(t, map[string]bool{"1": true, "2": true}, excluded)
}

func TestALiteralIDAbsentFromTheListingIsStillExcluded(t *testing.T) {
	// An id for a channel the listing does not mention - hidden, or a thread - still counts.
	f := New([]string{"999"}, nil)
	excluded, matched := f.Resolve([]json.RawMessage{channel(1, "general")})
	assert.Equal(t, map[string]bool{"999": true}, excluded)
	assert.Empty(t, matched, "nothing in the listing matched, so nothing to name")
}

func TestWhitespaceAndBlanksInRulesAreIgnored(t *testing.T) {
	f := New([]string{" 2 ", "", "  "}, []string{"  ", "Log "})
	assert.Equal(t, map[string]bool{"2": true}, f.IDs)
	assert.Equal(t, []string{"log"}, f.Names)
}

func TestNullNamesInTheListingAreTolerated(t *testing.T) {
	f := New(nil, []string{"x"})
	excluded, matched := f.Resolve([]json.RawMessage{json.RawMessage(`{"id": "5", "name": null}`), json.RawMessage(`not json`), json.RawMessage(`{"name": "orphan"}`)})
	assert.Empty(t, excluded)
	assert.Empty(t, matched)
}

func TestFilterThreadsDropsAThreadWhoseParentIsExcluded(t *testing.T) {
	threads := []discord.ThreadSummary{
		{ID: "900", IsThread: true, ParentID: "2"}, // under excluded parent
		{ID: "901", IsThread: true, ParentID: "1"}, // under a kept parent
	}
	kept, dropped := FilterThreads(threads, map[string]bool{"2": true})
	assert.Equal(t, []discord.ThreadSummary{threads[1]}, kept)
	assert.Equal(t, []string{"900"}, dropped)
}

func TestFilterThreadsDropsAThreadNamedByItsOwnID(t *testing.T) {
	threads := []discord.ThreadSummary{{ID: "900", IsThread: true, ParentID: "1"}}
	kept, dropped := FilterThreads(threads, map[string]bool{"900": true})
	assert.Empty(t, kept)
	assert.Equal(t, []string{"900"}, dropped)
}

func TestFilterThreadsKeepsAThreadWithNoParentRecorded(t *testing.T) {
	threads := []discord.ThreadSummary{{ID: "900", IsThread: true}}
	kept, dropped := FilterThreads(threads, map[string]bool{"2": true, "": true})
	assert.Equal(t, threads, kept)
	assert.Empty(t, dropped)
}

func TestReportDoesNotPanicOnAnyShape(t *testing.T) {
	Report(nil, nil)
	Report(nil, map[string]bool{"1": true})
	Report([]Match{{ID: "1", Name: ""}}, map[string]bool{"1": true, "2": true})
	many := make([]Match, 12)
	excluded := map[string]bool{}
	for i := range many {
		many[i] = Match{ID: fmt.Sprint(i), Name: fmt.Sprintf("c%d", i)}
		excluded[many[i].ID] = true
	}
	Report(many, excluded)
}
