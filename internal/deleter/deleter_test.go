package deleter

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

	"github.com/12932/discord_message_retriever/internal/discord"
	"github.com/12932/discord_message_retriever/internal/logfile"
	"github.com/12932/discord_message_retriever/internal/snowflake"
	"github.com/12932/discord_message_retriever/internal/testutil"
)

var ctx = context.Background()

func authored(id int64, channel, author string) map[string]any {
	m := testutil.Message(id, channel, "hello", "user"+author)
	m["author"] = map[string]any{"id": author, "username": "user" + author, "discriminator": "0"}
	return m
}

// mixed is two messages by 111, one by 222, one by 333, out of chronological order.
func mixed() []map[string]any {
	a := authored(1002, "100", "111")
	a["attachments"] = []map[string]any{{"filename": "a.png", "url": "u"}}
	return []map[string]any{a, authored(1000, "100", "111"), authored(1001, "200", "222"), authored(1003, "100", "333")}
}

func writeLog(t *testing.T, dir string, messages []map[string]any) string {
	t.Helper()
	path := filepath.Join(dir, "log.jsonl")
	w := logfile.NewWriter(path)
	for _, m := range messages {
		raw, _ := json.Marshal(m)
		require.NoError(t, w.WriteLine(raw))
	}
	require.NoError(t, w.Close())
	return path
}

func ids(targets []Target) []string {
	var out []string
	for _, t := range targets {
		out = append(out, t.ID.String())
	}
	return out
}

func clientWith(handler discord.Handler) (*discord.Client, *discord.Fake) {
	fake := discord.NewFake(handler)
	return testutil.InstantClient(fake), fake
}

func noSleep(time.Duration) {}

// --- choosing what to delete -----------------------------------------------------------------

func TestOnlyTheNamedAuthorsAreSelectedOldestFirst(t *testing.T) {
	targets, total, err := TargetsFromLog(writeLog(t, t.TempDir(), mixed()), []string{"111"})
	require.NoError(t, err)
	assert.Equal(t, 4, total)
	assert.Equal(t, []string{"1000", "1002"}, ids(targets))
	assert.Equal(t, []string{"a.png"}, targets[1].Attachments)
	assert.Equal(t, "user111", targets[0].Username)
}

func TestSeveralAuthorsCanBeWipedAtOnce(t *testing.T) {
	targets, _, err := TargetsFromLog(writeLog(t, t.TempDir(), mixed()), []string{"111", " 222"})
	require.NoError(t, err)
	assert.Equal(t, []string{"1000", "1001", "1002"}, ids(targets))
}

func TestAnUnknownAuthorSelectsNothing(t *testing.T) {
	targets, total, err := TargetsFromLog(writeLog(t, t.TempDir(), mixed()), []string{"999"})
	require.NoError(t, err)
	assert.Empty(t, targets)
	assert.Equal(t, 4, total)
}

func TestAuthorIDsMatchAsStringsOrNumbers(t *testing.T) {
	m := authored(1000, "100", "111")
	m["author"] = map[string]any{"id": 111, "username": "n"}
	targets, _, err := TargetsFromLog(writeLog(t, t.TempDir(), []map[string]any{m}), []string{"111"})
	require.NoError(t, err)
	assert.Len(t, targets, 1)
}

// --- per-message outcomes ----------------------------------------------------------------------

func TestPerMessageOutcomes(t *testing.T) {
	cases := map[int]Status{204: StatusDeleted, 404: StatusAlreadyGone, 403: StatusNoAccess, 400: StatusFailed}
	for status, expected := range cases {
		client, fake := clientWith(func(discord.Request) (discord.Response, error) { return discord.Status(status), nil })
		outcome, err := DeleteMessage(ctx, client, "100", "1000")
		require.NoError(t, err, status)
		assert.Equal(t, expected, outcome.Status, status)
		assert.Len(t, fake.Requests(), 1, "%d is a per-message answer, not retried", status)
	}
}

func TestADeadTokenAbortsInsteadOfGrinding(t *testing.T) {
	client, fake := clientWith(func(discord.Request) (discord.Response, error) { return discord.Status(401), nil })
	_, err := DeleteMessage(ctx, client, "100", "1000")
	assert.ErrorIs(t, err, ErrTokenRejected)
	assert.Len(t, fake.Requests(), 1)
}

func TestRateLimitsAreRetriedAndCounted(t *testing.T) {
	attempts := 0
	client, _ := clientWith(func(discord.Request) (discord.Response, error) {
		attempts++
		if attempts < 3 {
			return discord.Status(429).WithHeader("retry-after", "0"), nil
		}
		return discord.Status(204), nil
	})
	outcome, err := DeleteMessage(ctx, client, "100", "1000")
	require.NoError(t, err)
	assert.Equal(t, StatusDeleted, outcome.Status)
	assert.Equal(t, 2, outcome.RateLimitHits)
}

func TestAPersistentFailureGivesUpAndSaysSo(t *testing.T) {
	client, _ := clientWith(func(discord.Request) (discord.Response, error) { return discord.Status(500), nil })
	outcome, err := DeleteMessage(ctx, client, "100", "1000")
	require.NoError(t, err)
	assert.Equal(t, StatusFailed, outcome.Status)
	assert.Contains(t, outcome.Detail, "gave up after")
}

func TestDeleteUsesTheDeleteVerbOnTheRightURLWithAnOrigin(t *testing.T) {
	client, fake := clientWith(func(discord.Request) (discord.Response, error) { return discord.Status(204), nil })
	_, _ = DeleteMessage(ctx, client, "100", "1000")
	req := fake.Requests()[0]
	assert.Equal(t, "DELETE", req.Method)
	assert.Equal(t, discord.APIEndpoint+"/channels/100/messages/1000", req.URL)
	found := false
	for _, h := range req.Headers {
		if h.Key == "origin" {
			found = true
		}
	}
	assert.True(t, found, "a browser deleting a message always sends an Origin")
}

// --- the run -------------------------------------------------------------------------------------

func TestRunRecordsEveryOutcomeInAManifest(t *testing.T) {
	dir := t.TempDir()
	targets, _, _ := TargetsFromLog(writeLog(t, dir, mixed()), []string{"111", "222"})
	client, _ := clientWith(func(req discord.Request) (discord.Response, error) {
		if strings.HasSuffix(req.URL, "/1001") {
			return discord.Status(403), nil
		}
		return discord.Status(204), nil
	})
	manifest := filepath.Join(dir, "m.jsonl")
	result, err := RunDeletion(ctx, client, targets, 0, manifest, nil, noSleep)
	require.NoError(t, err)
	assert.Equal(t, map[Status]int{StatusDeleted: 2, StatusNoAccess: 1}, result.Counts)
	assert.Empty(t, result.Aborted)

	data, _ := os.ReadFile(manifest)
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	require.Len(t, lines, 3)
	var rec map[string]any
	require.NoError(t, json.Unmarshal([]byte(lines[2]), &rec))
	assert.Equal(t, "1002", rec["id"])
	assert.Equal(t, "deleted", rec["status"])
	assert.Equal(t, []any{"a.png"}, rec["attachments"])
	assert.Contains(t, rec["posted"], "2015-01-01T00:00:00")
	assert.Equal(t, `{"id":"1000","channel_id":"100","author_id":"111","posted":"2015-01-01T00:00:00+00:00","content":"hello","attachments":[],"status":"deleted","detail":""}`, lines[0], "the Python field order")
}

func TestAnAbortedRunStopsAndRecordsNothingForTheRest(t *testing.T) {
	dir := t.TempDir()
	targets, _, _ := TargetsFromLog(writeLog(t, dir, mixed()), []string{"111", "222", "333"})
	calls := 0
	client, _ := clientWith(func(discord.Request) (discord.Response, error) {
		calls++
		if calls == 2 {
			return discord.Status(401), nil
		}
		return discord.Status(204), nil
	})
	manifest := filepath.Join(dir, "m.jsonl")
	result, err := RunDeletion(ctx, client, targets, 0, manifest, nil, noSleep)
	require.NoError(t, err)
	assert.NotEmpty(t, result.Aborted)
	assert.Equal(t, 1, result.Counts[StatusDeleted])
	assert.Len(t, AlreadyDone(manifest), 1, "nothing is recorded for the unattempted messages")
}

func TestRateLimitsWidenThePaceAndACleanStreakEasesIt(t *testing.T) {
	dir := t.TempDir()
	var targets []Target
	for i := int64(1000); i < 1000+RecoveryStreak+5; i++ {
		targets = append(targets, Target{ID: snowflake.ID(i), ChannelID: "100", AuthorID: "111"})
	}
	calls := 0
	client, _ := clientWith(func(discord.Request) (discord.Response, error) {
		calls++
		if calls == 1 {
			return discord.Status(429).WithHeader("retry-after", "0"), nil
		}
		return discord.Status(204), nil
	})
	var sleeps []time.Duration
	_, err := RunDeletion(ctx, client, targets, 1.0, filepath.Join(dir, "m.jsonl"), nil, func(d time.Duration) { sleeps = append(sleeps, d) })
	require.NoError(t, err)
	require.NotEmpty(t, sleeps)
	assert.Equal(t, 1500*time.Millisecond, sleeps[0], "one 429 widens 1.0s to 1.5s")
	assert.Less(t, sleeps[len(sleeps)-1], sleeps[0], "a clean streak eases back toward the floor")
	assert.GreaterOrEqual(t, sleeps[len(sleeps)-1], time.Second, "but never below it")
	assert.Len(t, sleeps, len(targets)-1, "no pointless wait after the last deletion")
}

// --- resuming -------------------------------------------------------------------------------------

func TestManifestNameIsStableAcrossRuns(t *testing.T) {
	assert.Equal(t, "deleted_111_222.jsonl", ManifestFilename([]string{"111", "222"}))
	assert.Equal(t, "deleted_111_222.jsonl", ManifestFilename([]string{"222", "111"}))
}

func TestAlreadyDoneCountsOnlySettledOutcomesAndToleratesTornLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "m.jsonl")
	require.NoError(t, os.WriteFile(path, []byte(`{"id": "1", "status": "deleted"}`+"\n"+`{"id": "2", "status": "failed"}`+"\n"+`{"id": "3", "status": "already-gone"}`+"\n"+`{"id": "4", "sta`), 0o644))
	assert.Equal(t, map[string]bool{"1": true, "3": true}, AlreadyDone(path))
	assert.Empty(t, AlreadyDone(filepath.Join(t.TempDir(), "nope.jsonl")))
}

func TestRemainingSkipsSettledTargets(t *testing.T) {
	targets := []Target{{ID: 1000}, {ID: 1002}}
	assert.Equal(t, []Target{{ID: 1002}}, Remaining(targets, map[string]bool{"1000": true}))
}

// --- rendering ------------------------------------------------------------------------------------

func TestPreviewReportsAttachmentsAndAuthorsAndChannels(t *testing.T) {
	targets, _, _ := TargetsFromLog(writeLog(t, t.TempDir(), mixed()), []string{"111"})
	text := strings.Join(BuildPreview(targets, []string{"111"}), "\n")
	assert.Contains(t, text, "DELETION PREVIEW  (nothing has been deleted)")
	assert.Contains(t, text, "user111 <111>: 2 message(s)")
	assert.Contains(t, text, "100: 2 message(s)")
	assert.Contains(t, text, "2 message(s) would be deleted")
	assert.Contains(t, text, "1 of them carry attachments")
	assert.Contains(t, text, "Re-run with --confirm")
}

func TestPreviewOfNothingSaysSo(t *testing.T) {
	text := strings.Join(BuildPreview(nil, []string{"111", "222"}), "\n")
	assert.Contains(t, text, "No logged messages by: 111, 222")
}

func TestSummaryListsEachOutcome(t *testing.T) {
	text := strings.Join(BuildSummary(map[Status]int{StatusDeleted: 1200, StatusFailed: 2}, "deleted_111.jsonl"), "\n")
	assert.Contains(t, text, "DELETION SUMMARY")
	assert.Contains(t, text, "deleted")
	assert.Contains(t, text, "1,200")
	assert.Contains(t, text, "FAILED - re-run to retry")
	assert.NotContains(t, text, "already gone")
	assert.Contains(t, text, "Record of what was removed: deleted_111.jsonl")
}
