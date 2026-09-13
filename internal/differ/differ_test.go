package differ

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/12932/discord_message_retriever/internal/logfile"
	"github.com/12932/discord_message_retriever/internal/snowflake"
	"github.com/12932/discord_message_retriever/internal/testutil"
)

var ctx = context.Background()

// logged is 250 messages, which forces pagination.
func logged() []map[string]any {
	var out []map[string]any
	for i := int64(1000); i < 1250; i++ {
		out = append(out, testutil.Msg(i))
	}
	return out
}

func toLogged(messages []map[string]any) map[string]map[snowflake.ID]logfile.Message {
	var list []logfile.Message
	for _, m := range messages {
		raw, _ := json.Marshal(m)
		id, _ := snowflake.Parse(m["id"].(string))
		list = append(list, logfile.Message{Raw: raw, ID: id, ChannelID: m["channel_id"].(string)})
	}
	return logfile.GroupByChannel(list)
}

func without(messages []map[string]any, ids ...string) []map[string]any {
	drop := map[string]bool{}
	for _, id := range ids {
		drop[id] = true
	}
	var out []map[string]any
	for _, m := range messages {
		if !drop[m["id"].(string)] {
			out = append(out, m)
		}
	}
	return out
}

func diffAgainst(t *testing.T, live []map[string]any, opts testutil.Options) ChannelReport {
	t.Helper()
	client, _ := testutil.NewPaging(live, opts).NewClient()
	return DiffChannel(ctx, client, "100", toLogged(logged())["100"], nil)
}

func missingIDs(r ChannelReport) []string {
	var ids []string
	for _, m := range r.Missing {
		ids = append(ids, m.ID.String())
	}
	return ids
}

// --- finding real deletions ------------------------------------------------------------------

func TestFindsExactlyTheDeletedMessages(t *testing.T) {
	report := diffAgainst(t, without(logged(), "1005", "1100"), testutil.Options{})
	assert.Equal(t, []string{"1005", "1100"}, missingIDs(report))
	assert.Equal(t, 248, report.PresentCount)
	assert.True(t, report.Verified)
	assert.Equal(t, "chan-100", report.Name)
}

func TestUnchangedLogReportsNothing(t *testing.T) {
	report := diffAgainst(t, logged(), testutil.Options{})
	assert.Equal(t, 0, report.MissingCount())
	assert.True(t, report.Verified)
	assert.Empty(t, report.Note)
}

func TestEditsAreReportedSeparatelyFromDeletions(t *testing.T) {
	live := logged()
	for _, m := range live {
		if m["id"] == "1042" {
			m["content"] = "CHANGED"
		}
	}
	report := diffAgainst(t, live, testutil.Options{})
	assert.Equal(t, 0, report.MissingCount(), "an edited message is still there")
	require.Len(t, report.Edited, 1)
	assert.Equal(t, "hello", content(report.Edited[0].Old.Raw))
	assert.Equal(t, "CHANGED", content(report.Edited[0].New.Raw))
}

// --- refusing to invent deletions --------------------------------------------------------------

func TestDeniedChannelReportsZeroMissingNotEverything(t *testing.T) {
	// A permission change must not read as "all 250 messages were deleted".
	report := diffAgainst(t, logged(), testutil.Options{Denied: []string{"100"}})
	assert.Equal(t, 0, report.MissingCount())
	assert.False(t, report.Verified)
	assert.Contains(t, report.Note, "no access")
	assert.Contains(t, report.Note, "250 message(s) never checked")
}

func TestPartialScrapeOnlyReportsWhatItActuallyRead(t *testing.T) {
	report := diffAgainst(t, without(logged(), "1005", "1100"), testutil.Options{DieAfterPages: 1})
	assert.False(t, report.Verified)
	// The first page of 100 live messages reaches id 1101, so both deletions sit inside the
	// verified window; the 148 messages past it were never read and are not called missing.
	assert.Equal(t, 2, report.MissingCount(), "must not claim the unread tail was deleted")
	assert.Equal(t, 100, report.PresentCount)
	assert.Contains(t, report.Note, "never checked")
	assert.Contains(t, report.Note, "stopped early")
}

func TestMessagesNewerThanTheLogAreIgnored(t *testing.T) {
	live := logged()
	for i := int64(2000); i < 2300; i++ {
		live = append(live, testutil.Msg(i))
	}
	report := diffAgainst(t, live, testutil.Options{})
	assert.Equal(t, 0, report.MissingCount())
	assert.Equal(t, 250, report.PresentCount)
}

// --- grouping ----------------------------------------------------------------------------------

func TestDeletionsAreAttributedToTheRightChannel(t *testing.T) {
	var messages []map[string]any
	for i := int64(1000); i < 1010; i++ {
		messages = append(messages, testutil.Message(i, "100", "hello", "alice"))
	}
	for i := int64(3000); i < 3010; i++ {
		messages = append(messages, testutil.Message(i, "200", "hello", "alice"))
	}
	client, _ := testutil.NewPaging(without(messages, "3005"), testutil.Options{}).NewClient()
	grouped := toLogged(messages)
	assert.Equal(t, 0, DiffChannel(ctx, client, "100", grouped["100"], nil).MissingCount())
	assert.Equal(t, 1, DiffChannel(ctx, client, "200", grouped["200"], nil).MissingCount())
}

// --- the report ----------------------------------------------------------------------------------

var checkedAt = time.Date(2026, 9, 13, 6, 0, 0, 0, time.UTC)

func TestReportMarksUnverifiedChannelsAndExcludesThemFromMissing(t *testing.T) {
	report := diffAgainst(t, logged(), testutil.Options{Denied: []string{"100"}})
	text := strings.Join(BuildReport([]ChannelReport{report}, "some.jsonl", 250, checkedAt), "\n")
	assert.Contains(t, text, "UNVERIFIED")
	assert.Contains(t, text, "NOT counted as missing")
	assert.Contains(t, text, "0 MISSING")
}

func TestReportRendersUTCTimestampsAndContent(t *testing.T) {
	report := diffAgainst(t, without(logged(), "1005"), testutil.Options{})
	text := strings.Join(BuildReport([]ChannelReport{report}, "some.jsonl", 250, checkedAt), "\n")
	assert.Contains(t, text, "UTC")
	assert.Contains(t, text, "SUMMARY")
	assert.Contains(t, text, "hello", "the deleted message's content should be shown")
	assert.Contains(t, text, "Checked at: 2026-09-13 06:00:00 UTC")
	assert.Contains(t, text, "1 MISSING  ·  0 edited")
	assert.Contains(t, text, "Missing messages span")
}

func TestMultilineContentAndAttachmentsRender(t *testing.T) {
	m := testutil.Message(1191168914227200000, "100", "first line\nsecond line", "alice")
	m["attachments"] = []map[string]any{{"url": "https://cdn.discordapp.com/a.png"}}
	raw, _ := json.Marshal(m)
	rendered := FormatMessage(logfile.Message{Raw: raw, ID: 1191168914227200000, ChannelID: "100"}, "    ")
	assert.Contains(t, rendered, "[2024-01-01 00:00:00 UTC] alice <999>")
	assert.Contains(t, rendered, "      first line")
	assert.Contains(t, rendered, "      second line")
	assert.Contains(t, rendered, "[attachment] https://cdn.discordapp.com/a.png")
}

func TestRunOverALogFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "log.jsonl.zst")
	w := logfile.NewWriter(path)
	for _, m := range logged()[:20] {
		raw, _ := json.Marshal(m)
		require.NoError(t, w.WriteLine(raw))
	}
	require.NoError(t, w.Close())
	client, _ := testutil.NewPaging(without(logged()[:20], "1003", "1004"), testutil.Options{}).NewClient()
	result, err := Run(ctx, client, path, nil, checkedAt)
	require.NoError(t, err)
	assert.True(t, result.AnyMissing())
	assert.Equal(t, 20, result.LoggedTotal)
	assert.Contains(t, strings.Join(result.Lines, "\n"), "2 MISSING")

	empty := filepath.Join(dir, "empty.jsonl")
	require.NoError(t, os.WriteFile(empty, []byte("junk\n"), 0o644))
	_, err = Run(ctx, client, empty, nil, checkedAt)
	assert.ErrorIs(t, err, logfile.ErrNoMessages, "an empty log must not report a clean bill")
}
