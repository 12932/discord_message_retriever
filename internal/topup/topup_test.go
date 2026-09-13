package topup

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/12932/discord_message_retriever/internal/backoff"
	"github.com/12932/discord_message_retriever/internal/discord"
	"github.com/12932/discord_message_retriever/internal/dormancy"
	"github.com/12932/discord_message_retriever/internal/exclude"
	"github.com/12932/discord_message_retriever/internal/logfile"
	"github.com/12932/discord_message_retriever/internal/snowflake"
	"github.com/12932/discord_message_retriever/internal/testutil"
)

var ctx = context.Background()

func msgs(channel string, from, to int64) []map[string]any {
	var out []map[string]any
	for i := from; i < to; i++ {
		out = append(out, testutil.Message(i, channel, "hello", "alice"))
	}
	return out
}

// logged is the stock fixture: channel 100 with messages 1000-1099.
func logged() []map[string]any { return msgs("100", 1000, 1100) }

func writeLog(t *testing.T, dir string, messages []map[string]any, compress bool) string {
	t.Helper()
	name := "log.jsonl"
	if compress {
		name = "log.jsonl.zst"
	}
	path := filepath.Join(dir, name)
	w := logfile.NewWriter(path)
	for _, m := range messages {
		raw, _ := json.Marshal(m)
		require.NoError(t, w.WriteLine(raw))
	}
	require.NoError(t, w.Close())
	return path
}

func idsIn(t *testing.T, path string) []int64 {
	t.Helper()
	var ids []int64
	require.NoError(t, logfile.Iter(path, func(m logfile.Message) error {
		ids = append(ids, int64(m.ID))
		return nil
	}))
	return ids
}

func hashFile(t *testing.T, path string) [32]byte {
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return sha256.Sum256(data)
}

func runTopup(t *testing.T, client *discord.Client, dir string, opts Options) Result {
	t.Helper()
	if opts.DataDir == "" {
		opts.DataDir = filepath.Join(dir, ".data")
	}
	result, err := Run(ctx, client, opts)
	require.NoError(t, err)
	return result
}

// --- fetching only what is new -------------------------------------------------------------

func TestOnlyNewerMessagesAreFetchedAndAppended(t *testing.T) {
	dir := t.TempDir()
	log := writeLog(t, dir, logged(), false)
	live := msgs("100", 1000, 1130)
	client, fake := testutil.NewPaging(live, testutil.Options{}).NewClient()
	result := runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.Equal(t, 30, result.TotalNew)
	assert.False(t, result.Truncated())
	ids := idsIn(t, log)
	assert.Len(t, ids, 130)
	assert.Equal(t, int64(1129), ids[len(ids)-1])
	for _, u := range fake.URLs() {
		if strings.Contains(u, "/messages?") {
			assert.Contains(t, u, "after=1099", "the walk starts at the log's cursor")
			break
		}
	}
	assert.Equal(t, 1, fake.Count("min_id=1099"), "the estimate is bounded by the cursor")
}

func TestNothingNewLeavesTheLogByteForByteUnchanged(t *testing.T) {
	for _, compress := range []bool{false, true} {
		dir := t.TempDir()
		log := writeLog(t, dir, logged(), compress)
		before := hashFile(t, log)
		client, fake := testutil.NewPaging(logged(), testutil.Options{}).NewClient()
		result := runTopup(t, client, dir, Options{LogPath: log, Append: true})
		assert.Equal(t, 0, result.TotalNew)
		assert.Equal(t, before, hashFile(t, log), "compress=%v", compress)
		assert.Equal(t, 0, fake.Count("/messages/search"), "an idle channel skips the search")
		assert.Contains(t, strings.Join(result.Summary(), "\n"), "Nothing new; the log is unchanged")
	}
}

func TestToppingUpTwiceIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	log := writeLog(t, dir, logged(), true)
	live := msgs("100", 1000, 1120)
	server := testutil.NewPaging(live, testutil.Options{})
	client, _ := server.NewClient()
	first := runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.Equal(t, 20, first.TotalNew)
	client, _ = server.NewClient()
	second := runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.Equal(t, 0, second.TotalNew)
	assert.Len(t, idsIn(t, log), 120)
}

func TestAppendRepairsALogWhoseFinalLineHasNoNewline(t *testing.T) {
	dir := t.TempDir()
	log := writeLog(t, dir, logged(), false)
	data, _ := os.ReadFile(log)
	require.NoError(t, os.WriteFile(log, append(data, []byte(`{"id":"1099","chan`)...), 0o644))
	client, _ := testutil.NewPaging(msgs("100", 1000, 1102), testutil.Options{}).NewClient()
	result := runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.Equal(t, 2, result.TotalNew)
	ids := idsIn(t, log)
	assert.Equal(t, int64(1101), ids[len(ids)-1])
	assert.Len(t, ids, 102, "the torn fragment costs one junk line, and the new messages are clean")
}

func TestNoAppendWritesOnlyTheNewMessagesToASnapshot(t *testing.T) {
	dir := t.TempDir()
	log := writeLog(t, dir, logged(), false)
	before := hashFile(t, log)
	client, _ := testutil.NewPaging(msgs("100", 1000, 1110), testutil.Options{}).NewClient()
	cwd, _ := os.Getwd()
	require.NoError(t, os.Chdir(dir))
	t.Cleanup(func() { _ = os.Chdir(cwd) })
	result := runTopup(t, client, dir, Options{LogPath: log, Append: false})
	assert.Equal(t, 10, result.TotalNew)
	assert.Equal(t, before, hashFile(t, log), "the log is untouched")
	assert.Contains(t, result.OutputPath, filepath.Join("logs", "discord_topup_1_TestGuild_"))
	assert.Len(t, idsIn(t, result.OutputPath), 10)
	assert.Contains(t, strings.Join(result.Summary(), "\n"), "Written to: ")
}

func TestNothingNewWithNoAppendLeavesNoFile(t *testing.T) {
	dir := t.TempDir()
	log := writeLog(t, dir, logged(), false)
	client, _ := testutil.NewPaging(logged(), testutil.Options{}).NewClient()
	cwd, _ := os.Getwd()
	require.NoError(t, os.Chdir(dir))
	t.Cleanup(func() { _ = os.Chdir(cwd) })
	result := runTopup(t, client, dir, Options{LogPath: log, Append: false})
	assert.False(t, result.Written)
	assert.Empty(t, result.Outputs())
	_, err := os.Stat(filepath.Join(dir, "logs"))
	assert.True(t, os.IsNotExist(err))
	assert.Contains(t, strings.Join(result.Summary(), "\n"), "Nothing new; no file written")
}

func TestASnapshotFollowsTheLogsCompression(t *testing.T) {
	dir := t.TempDir()
	log := writeLog(t, dir, logged(), true)
	client, _ := testutil.NewPaging(msgs("100", 1000, 1105), testutil.Options{}).NewClient()
	cwd, _ := os.Getwd()
	require.NoError(t, os.Chdir(dir))
	t.Cleanup(func() { _ = os.Chdir(cwd) })
	result := runTopup(t, client, dir, Options{LogPath: log, Append: false})
	assert.True(t, strings.HasSuffix(result.OutputPath, ".jsonl.zst"))
	assert.True(t, logfile.IsCompressedFile(result.OutputPath))
}

func TestNoAccessIsReportedWithoutFailingTheRun(t *testing.T) {
	dir := t.TempDir()
	log := writeLog(t, dir, logged(), false)
	client, _ := testutil.NewPaging(msgs("100", 1000, 1110), testutil.Options{Denied: []string{"100"}}).NewClient()
	result := runTopup(t, client, dir, Options{LogPath: log, Append: true})
	// The describe succeeds (the fake only denies /messages), so the channel is planned and
	// then refuses the fetch; that refusal is what the backoff records.
	require.Len(t, result.Results, 1)
	assert.Equal(t, StatusNoAccess, result.Results[0].Status)
	assert.False(t, result.Truncated())
	bo := backoff.Load(filepath.Join(dir, ".data"))
	assert.Equal(t, 1, bo.Failures("100"))
	assert.Contains(t, strings.Join(result.Summary(), "\n"), "no access")
}

func TestAPIFailureIsReportedAsTruncated(t *testing.T) {
	dir := t.TempDir()
	log := writeLog(t, dir, logged(), false)
	client, _ := testutil.NewPaging(msgs("100", 1000, 1400), testutil.Options{DieAfterPages: 1}).NewClient()
	result := runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.True(t, result.Truncated())
	assert.Equal(t, 100, result.TotalNew, "the first page is kept")
	assert.Contains(t, strings.Join(result.Summary(), "\n"), "INCOMPLETE - run again")
	bo := backoff.Load(filepath.Join(dir, ".data"))
	assert.Equal(t, 0, bo.Failures("100"), "a blip is not a refusal")
}

// --- estimating and idle channels -----------------------------------------------------------

func TestPlanSearchesOnlyChannelsWithSomethingNew(t *testing.T) {
	// 100 is idle (the fake reports last_message_id == cursor); 200 has news.
	live := append(logged(), msgs("200", 2000, 2010)...)
	dir := t.TempDir()
	log := writeLog(t, dir, append(logged(), msgs("200", 2000, 2005)...), false)
	client, fake := testutil.NewPaging(live, testutil.Options{}).NewClient()
	result := runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.Equal(t, 5, result.TotalNew)
	assert.Equal(t, 0, fake.Count("search?channel_id=100"), "idle: the search could only answer 0")
	assert.Equal(t, 1, fake.Count("search?channel_id=200"))
	assert.Equal(t, 1, fake.Count("/channels/100/messages?"), "but the fetch still runs; it is the ground truth")
}

func TestRecheckAllForcesTheSearchOnIdleChannels(t *testing.T) {
	dir := t.TempDir()
	log := writeLog(t, dir, logged(), false)
	client, fake := testutil.NewPaging(logged(), testutil.Options{}).NewClient()
	runTopup(t, client, dir, Options{LogPath: log, Append: true, RecheckAll: true})
	assert.Equal(t, 1, fake.Count("search?channel_id=100"))
}

func TestAStaleIdleVerdictCannotLoseMessages(t *testing.T) {
	// The channel object lags: it still reports the cursor as newest, but the fetch finds
	// more. The verdict gated only the search, so the messages arrive anyway.
	live := msgs("100", 1000, 1103)
	dir := t.TempDir()
	log := writeLog(t, dir, logged(), false)
	server := testutil.NewPaging(live, testutil.Options{Override: map[string]discord.Handler{
		"/channels/100": func(req discord.Request) (discord.Response, error) {
			if strings.HasSuffix(req.URL, "/channels/100") {
				return discord.JSON(map[string]any{"id": "100", "name": "chan", "guild_id": "1", "last_message_id": "1099"}), nil
			}
			return discord.Response{}, nil
		},
	}})
	client, fake := server.NewClient()
	result := runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.Equal(t, 3, result.TotalNew)
	assert.Equal(t, 0, fake.Count("/messages/search"))
}

func TestPlanDoesNotSearchAChannelWithNoGuild(t *testing.T) {
	dir := t.TempDir()
	log := writeLog(t, dir, logged(), false)
	server := testutil.NewPaging(msgs("100", 1000, 1105), testutil.Options{Override: map[string]discord.Handler{
		"/channels/100": func(req discord.Request) (discord.Response, error) {
			if strings.HasSuffix(req.URL, "/channels/100") {
				return discord.JSON(map[string]any{"id": "100", "name": "orphan", "type": 0, "last_message_id": "1104"}), nil
			}
			return discord.Response{}, nil
		},
	}})
	client, fake := server.NewClient()
	result := runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.Equal(t, 5, result.TotalNew)
	assert.Equal(t, 0, fake.Count("/guilds//messages/search"), "no invented /guilds// URL")
	assert.Equal(t, 0, fake.Count("/messages/search"))
}

// --- discovery -------------------------------------------------------------------------------

func TestNewChannelsAreFoundAndReadFromTheStart(t *testing.T) {
	dir := t.TempDir()
	log := writeLog(t, dir, logged(), false)
	// Channel 2000's id is newer than anything in the log (1099), so it is genuinely new.
	live := append(logged(), msgs("2000", 2000, 2007)...)
	client, _ := testutil.NewPaging(live, testutil.Options{}).NewClient()
	result := runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.Equal(t, 7, result.TotalNew)
	var note string
	for _, r := range result.Results {
		if r.ChannelID == "2000" {
			note = r.Note
		}
	}
	assert.Equal(t, "NEW CHANNEL", note, "its id is newer than anything in the log")
	assert.Contains(t, idsIn(t, log), int64(2000))
}

func TestNewThreadsAreDiscoveredAndFetched(t *testing.T) {
	dir := t.TempDir()
	log := writeLog(t, dir, logged(), false)
	live := append(logged(), msgs("9000", 9000, 9003)...)
	server := testutil.NewPaging(live, testutil.Options{
		ActiveThreads: []map[string]any{testutil.ThreadObject("9000", "100", 9002, 11)},
	})
	client, _ := server.NewClient()
	result := runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.Equal(t, 3, result.TotalNew)
	summary := strings.Join(result.Summary(), "\n")
	assert.Contains(t, summary, "NEW THREAD")
	schedule := dormancy.Load(filepath.Join(dir, ".data"))
	assert.Contains(t, schedule.Tracked(), "9000", "a completed thread check is recorded")
}

func TestDiscoveryReportsAFailedListingInsteadOfShrugging(t *testing.T) {
	dir := t.TempDir()
	log := writeLog(t, dir, logged(), false)
	server := testutil.NewPaging(logged(), testutil.Options{Override: map[string]discord.Handler{
		"/guilds/1/channels": func(discord.Request) (discord.Response, error) { return discord.Status(500), nil },
	}})
	client, _ := server.NewClient()
	result := runTopup(t, client, dir, Options{LogPath: log, Append: true})
	require.Len(t, result.DiscoveryFailures, 1)
	assert.Contains(t, result.DiscoveryFailures[0], "channel listing")
	assert.Len(t, result.Results, 1, "what the log covers is still topped up")
}

func TestDiscoveryDegradesGracefullyWithoutAGuild(t *testing.T) {
	dir := t.TempDir()
	log := writeLog(t, dir, logged(), false)
	server := testutil.NewPaging(logged(), testutil.Options{Override: map[string]discord.Handler{
		"/channels/100": func(req discord.Request) (discord.Response, error) {
			if strings.HasSuffix(req.URL, "/channels/100") {
				return discord.JSON(map[string]any{"id": "100", "name": "dm", "type": 1, "recipients": []any{}}), nil
			}
			return discord.Response{}, nil
		},
	}})
	client, fake := server.NewClient()
	result := runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.Empty(t, result.DiscoveryFailures)
	assert.Equal(t, 0, fake.Count("/guilds/"))
	assert.Len(t, result.Results, 1)
}

func TestExclusionsDropChannelsInTheLogAndNewlyDiscoveredOnes(t *testing.T) {
	dir := t.TempDir()
	log := writeLog(t, dir, append(logged(), msgs("300", 3000, 3005)...), false)
	live := append(logged(), msgs("300", 3000, 3010)...) // in the log, excluded by id
	live = append(live, msgs("200", 2000, 2005)...)      // new, excluded by name
	live = append(live, msgs("900", 9000, 9003)...)      // thread under excluded 200
	live = append(live, msgs("901", 9100, 9102)...)      // thread under kept 100
	server := testutil.NewPaging(live, testutil.Options{
		ActiveThreads: []map[string]any{testutil.ThreadObject("900", "200", 9002, 11), testutil.ThreadObject("901", "100", 9101, 11)},
		Override: map[string]discord.Handler{
			"/guilds/1/channels": func(discord.Request) (discord.Response, error) {
				return discord.JSON([]map[string]any{
					{"id": "100", "type": 0, "name": "general"},
					{"id": "200", "type": 0, "name": "mod-log"},
					{"id": "300", "type": 0, "name": "spam"},
				}), nil
			},
		},
	})
	client, fake := server.NewClient()
	result := runTopup(t, client, dir, Options{LogPath: log, Append: true, Exclude: exclude.New([]string{"300"}, []string{"mod"})})
	channels := map[string]bool{}
	for _, r := range result.Results {
		channels[r.ChannelID] = true
	}
	assert.Equal(t, map[string]bool{"100": true, "901": true}, channels)
	assert.Equal(t, 2, result.TotalNew)
	assert.Equal(t, 0, fake.Count("/channels/300/"), "an excluded channel already in the log costs nothing")
	assert.Equal(t, 0, fake.Count("/channels/200/"), "nor does a newly discovered one")
}

// --- access backoff --------------------------------------------------------------------------

func hiddenGuild(live []map[string]any, hidden map[string]bool) (*testutil.Paging, *[]string) {
	asked := &[]string{}
	server := testutil.NewPaging(live, testutil.Options{Override: map[string]discord.Handler{
		"/channels/": func(req discord.Request) (discord.Response, error) {
			path := strings.SplitN(req.URL, "/channels/", 2)[1]
			channel := strings.Split(strings.Split(path, "/")[0], "?")[0]
			if hidden[channel] {
				*asked = append(*asked, req.URL)
				return discord.Status(403), nil
			}
			return discord.Response{}, nil
		},
	}})
	return server, asked
}

func TestHiddenChannelsAreNotAskedAboutTwice(t *testing.T) {
	hidden := map[string]bool{"200": true, "300": true, "400": true}
	live := logged()
	for i, cid := range []string{"200", "300", "400"} {
		live = append(live, testutil.Message(int64(1000+i), cid, "x", "alice"))
	}
	dir := t.TempDir()
	log := writeLog(t, dir, live, false)
	server, asked := hiddenGuild(live, hidden)
	client, _ := server.NewClient()
	first := runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.False(t, first.Truncated())
	firstRun := len(*asked)
	assert.GreaterOrEqual(t, firstRun, 3, "the first run has to find out the hard way")

	client, _ = server.NewClient()
	second := runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.Equal(t, firstRun, len(*asked), "the second run must not ask about them at all")
	assert.Len(t, second.Deferred, 3)
	summary := strings.Join(second.Summary(), "\n")
	assert.Contains(t, summary, "3 channel(s) not asked about (no access recently)")
	assert.Contains(t, summary, "--recheck-all")

	bo := backoff.Load(filepath.Join(dir, ".data"))
	assert.Equal(t, map[string]bool{"200": true, "300": true, "400": true}, bo.Tracked())
	for id := range hidden {
		assert.Equal(t, 1, bo.Failures(id))
	}

	// --recheck-all asks regardless of the schedule.
	client, _ = server.NewClient()
	runTopup(t, client, dir, Options{LogPath: log, Append: true, RecheckAll: true})
	assert.Greater(t, len(*asked), firstRun)
}

func TestRegainingAccessClearsTheBackoff(t *testing.T) {
	dir := t.TempDir()
	log := writeLog(t, dir, logged(), false)
	denied := true
	server := testutil.NewPaging(msgs("100", 1000, 1101), testutil.Options{Override: map[string]discord.Handler{
		"/channels/100": func(req discord.Request) (discord.Response, error) {
			if denied && strings.HasSuffix(req.URL, "/channels/100") {
				return discord.Status(403), nil
			}
			return discord.Response{}, nil
		},
	}})
	client, _ := server.NewClient()
	runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.NotEmpty(t, backoff.Load(filepath.Join(dir, ".data")).Tracked())

	denied = false
	client, _ = server.NewClient()
	result := runTopup(t, client, dir, Options{LogPath: log, Append: true, RecheckAll: true})
	assert.Equal(t, 1, result.TotalNew)
	assert.Empty(t, backoff.Load(filepath.Join(dir, ".data")).Tracked(), "one good answer wipes the record, not one step of it")
}

func TestARateLimitNeverCountsAsLostAccess(t *testing.T) {
	dir := t.TempDir()
	log := writeLog(t, dir, logged(), false)
	server := testutil.NewPaging(logged(), testutil.Options{Override: map[string]discord.Handler{
		"/channels/100": func(req discord.Request) (discord.Response, error) {
			if strings.HasSuffix(req.URL, "/channels/100") {
				return discord.Status(429).WithHeader("retry-after", "0"), nil
			}
			return discord.Response{}, nil
		},
	}})
	client, _ := server.NewClient()
	runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.Empty(t, backoff.Load(filepath.Join(dir, ".data")).Tracked(), "a 429 must never widen the backoff schedule")
}

// --- threads that have gone quiet -----------------------------------------------------------

// touching is the per-target requests naming channelID: its describe and its message walk.
// Thread listings are excluded; discovery enumerates threads whatever the schedule says.
func touching(fake *discord.Fake, channelID string) []string {
	var out []string
	for _, u := range fake.URLs() {
		if strings.Contains(u, "/channels/"+channelID) && !strings.Contains(u, "/threads/") {
			out = append(out, u)
		}
	}
	return out
}

func threadGuild(live []map[string]any, threads []map[string]any) *testutil.Paging {
	return testutil.NewPaging(live, testutil.Options{ActiveThreads: threads})
}

func TestADormantThreadCostsNoRequestsAtAll(t *testing.T) {
	// Small ids decode to 2015, so thread 900 is a decade quiet: the slowest tier.
	live := append(logged(), testutil.Message(7000, "900", "old", "alice"))
	dir := t.TempDir()
	log := writeLog(t, dir, live, false)
	server := threadGuild(live, []map[string]any{testutil.ThreadObject("900", "100", 7000, 11)})
	client, fake := server.NewClient()
	runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.NotEmpty(t, touching(fake, "900"), "the first run has to look at it to learn anything")

	client, fake = server.NewClient()
	result := runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.Empty(t, touching(fake, "900"), "a deferred thread must cost nothing whatsoever")
	assert.NotEmpty(t, touching(fake, "100"), "channel 100 is ancient but must still be checked")
	summary := strings.Join(result.Summary(), "\n")
	assert.Contains(t, summary, "1 thread(s) not checked (nothing new for a long time)")
	assert.Contains(t, summary, "--recheck-threads")
}

func TestAnActiveThreadIsCheckedOnEveryRun(t *testing.T) {
	recent := testutil.SnowflakeAt(2)
	live := append(logged(), testutil.Message(recent, "900", "fresh", "alice"))
	dir := t.TempDir()
	log := writeLog(t, dir, live, false)
	server := threadGuild(live, []map[string]any{testutil.ThreadObject("900", "100", recent, 11)})
	client, _ := server.NewClient()
	runTopup(t, client, dir, Options{LogPath: log, Append: true})
	client, fake := server.NewClient()
	runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.NotEmpty(t, touching(fake, "900"), "two days quiet is not dormant")
}

func TestARevivedThreadIsCheckedDespiteItsTier(t *testing.T) {
	live := append(logged(), testutil.Message(7000, "900", "old", "alice"))
	dir := t.TempDir()
	log := writeLog(t, dir, live, false)
	// The listing reports a newer message than the log holds, so the thread has woken up.
	server := threadGuild(live, []map[string]any{testutil.ThreadObject("900", "100", 9999, 11)})
	client, _ := server.NewClient()
	runTopup(t, client, dir, Options{LogPath: log, Append: true})
	client, fake := server.NewClient()
	runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.NotEmpty(t, touching(fake, "900"), "revival outranks the schedule")
}

func TestAnUnknownLastMessageIDLeavesTheTierInCharge(t *testing.T) {
	live := append(logged(), testutil.Message(7000, "900", "old", "alice"))
	dir := t.TempDir()
	log := writeLog(t, dir, live, false)
	server := threadGuild(live, []map[string]any{testutil.ThreadObject("900", "100", 0, 11)}) // no last_message_id
	client, _ := server.NewClient()
	runTopup(t, client, dir, Options{LogPath: log, Append: true})
	client, fake := server.NewClient()
	runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.Empty(t, touching(fake, "900"))
}

func TestADeferredThreadNeverLosesAMessage(t *testing.T) {
	live := append(logged(), testutil.Message(7000, "900", "old", "alice"))
	dir := t.TempDir()
	log := writeLog(t, dir, live, false)
	threads := []map[string]any{testutil.ThreadObject("900", "100", 7000, 11)}
	client, _ := threadGuild(live, threads).NewClient()
	runTopup(t, client, dir, Options{LogPath: log, Append: true})

	// It goes quiet, gets deferred, and only then does someone post in it.
	client, fake := threadGuild(live, threads).NewClient()
	runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.Empty(t, touching(fake, "900"), "deferred, as expected")

	live = append(live, testutil.Message(7001, "900", "new", "alice"))
	client, _ = threadGuild(live, threads).NewClient()
	result := runTopup(t, client, dir, Options{LogPath: log, Append: true, RecheckThreads: true})
	assert.Equal(t, 1, result.TotalNew)
	assert.Contains(t, idsIn(t, log), int64(7001), "the message waited, it was never lost")
}

func TestATruncatedThreadIsNotRecordedAsChecked(t *testing.T) {
	live := append(logged(), msgs("900", 7000, 7250)...)
	dir := t.TempDir()
	log := writeLog(t, dir, append(logged(), testutil.Message(7000, "900", "x", "alice")), false)
	server := testutil.NewPaging(live, testutil.Options{
		ActiveThreads: []map[string]any{testutil.ThreadObject("900", "100", 7249, 11)},
		DieAfterPages: 2, // channel 100 takes one page; thread 900's second page dies
	})
	client, _ := server.NewClient()
	result := runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.True(t, result.Truncated())
	schedule := dormancy.Load(filepath.Join(dir, ".data"))
	assert.NotContains(t, schedule.Tracked(), "900", "a rate limit must not put a thread to sleep")
}

func TestDeletingTheScheduleCostsOneSlowRunNotAFailedOne(t *testing.T) {
	live := append(logged(), testutil.Message(7000, "900", "old", "alice"))
	dir := t.TempDir()
	log := writeLog(t, dir, live, false)
	server := threadGuild(live, []map[string]any{testutil.ThreadObject("900", "100", 7000, 11)})
	client, _ := server.NewClient()
	runTopup(t, client, dir, Options{LogPath: log, Append: true})
	require.NoError(t, os.Remove(filepath.Join(dir, ".data", dormancy.StateFilename)))
	client, fake := server.NewClient()
	result := runTopup(t, client, dir, Options{LogPath: log, Append: true})
	assert.False(t, result.Truncated())
	assert.NotEmpty(t, touching(fake, "900"), "re-checked, then recorded again")
	assert.Contains(t, dormancy.Load(filepath.Join(dir, ".data")).Tracked(), "900")
}

// --- summary and notes -----------------------------------------------------------------------

func TestAbsenceNote(t *testing.T) {
	threads := map[string]ThreadInfo{"900": {}}
	assert.Equal(t, "no messages logged", AbsenceNote("900", 5000, threads), "a thread older than the log is not news")
	assert.Equal(t, "no messages logged", AbsenceNote("200", 5000, threads))
	assert.Equal(t, "NEW THREAD", AbsenceNote("900", 800, threads))
	assert.Equal(t, "NEW CHANNEL", AbsenceNote("200", 100, threads))
}

func TestChannelLabelTrimsTheNameNeverTheID(t *testing.T) {
	assert.Equal(t, "#general (100)", ChannelLabel("general", "100", MaxLabelWidth))
	long := ChannelLabel(strings.Repeat("x", 80), "123456789012345678", MaxLabelWidth)
	assert.LessOrEqual(t, len([]rune(long)), MaxLabelWidth)
	assert.True(t, strings.HasSuffix(long, "… (123456789012345678)"))
}

func TestSummaryFlagsIncompleteAndNewChannels(t *testing.T) {
	results := []ChannelResult{
		{Name: "general", ChannelID: "100", Count: 5, Status: StatusOK},
		{Name: "new", ChannelID: "200", Count: 1200, Status: StatusOK, Note: "NEW CHANNEL"},
		{Name: "flaky", ChannelID: "300", Count: 3, Status: StatusTruncated},
		{Name: "hidden", ChannelID: "400", Count: 0, Status: StatusNoAccess},
	}
	deferred := []Deferral{
		{ChannelID: "500", WaitSeconds: 7200, HasWait: true, Reason: ReasonNoAccess},
		{ChannelID: "600", Reason: ReasonNoAccess}, // an unknown wait must not crash the summary
		{ChannelID: "900", WaitSeconds: 3 * 86400, HasWait: true, Reason: ReasonDormant},
	}
	lines := BuildSummary(results, 1208, "logs/x.jsonl", deferred, true)
	text := strings.Join(lines, "\n")
	assert.Contains(t, text, "TOP-UP SUMMARY")
	assert.Contains(t, text, "1,200 new   [NEW CHANNEL]")
	assert.Contains(t, text, "[INCOMPLETE - run again]")
	assert.Contains(t, text, "[no access]")
	assert.Contains(t, text, "1,208 new message(s) across 4 channel(s)")
	assert.Contains(t, text, "1 channel(s) skipped for lack of access")
	assert.Contains(t, text, "2 channel(s) not asked about (no access recently); next check in 2h")
	assert.Contains(t, text, "1 thread(s) not checked (nothing new for a long time); next check in 3d")
	assert.Contains(t, text, "1 channel(s) INCOMPLETE - re-run to finish them")
	assert.Contains(t, text, "Written to: logs/x.jsonl")
	assert.True(t, strings.Index(text, "#new (200)") < strings.Index(text, "#general (100)"), "ordered by gain")
}

func TestContentAge(t *testing.T) {
	now := 1_700_000_000.0
	id := snowflake.FromTime(snowflake.ID(0).Time().Add(0)) // the epoch
	assert.InDelta(t, now-1420070400, ContentAgeSeconds(id, now), 1)
}

func TestARunOnAnUnusableLogFails(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "junk.jsonl")
	require.NoError(t, os.WriteFile(path, []byte("junk\n"), 0o644))
	client, _ := testutil.NewPaging(nil, testutil.Options{}).NewClient()
	_, err := Run(ctx, client, Options{LogPath: path, Append: true, DataDir: filepath.Join(dir, ".data")})
	assert.ErrorIs(t, err, logfile.ErrNoMessages)
}

func TestInterruptDuringTheWalkStillSavesState(t *testing.T) {
	dir := t.TempDir()
	log := writeLog(t, dir, logged(), false)
	cancelled, cancel := context.WithCancel(ctx)
	live := msgs("100", 1000, 1350)
	server := testutil.NewPaging(live, testutil.Options{Override: map[string]discord.Handler{
		"/channels/100/messages?after=1199": func(discord.Request) (discord.Response, error) {
			cancel()
			return discord.Response{}, nil
		},
	}})
	client, _ := server.NewClient()
	result, err := Run(cancelled, client, Options{LogPath: log, Append: true, DataDir: filepath.Join(dir, ".data")})
	require.NoError(t, err)
	assert.True(t, result.Interrupted)
	assert.GreaterOrEqual(t, len(idsIn(t, log)), 200, "what was fetched before the interrupt is on disk")
}
