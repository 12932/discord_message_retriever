package retrieve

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

func idsIn(t *testing.T, path string) (ids, channels map[string]bool) {
	ids, channels = map[string]bool{}, map[string]bool{}
	require.NoError(t, logfile.Iter(path, func(m logfile.Message) error {
		ids[m.ID.String()] = true
		channels[m.ChannelID] = true
		return nil
	}))
	return ids, channels
}

func onlyFile(t *testing.T, dir string) string {
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1, "expected exactly one output file")
	return filepath.Join(dir, entries[0].Name())
}

func run(t *testing.T, client *discord.Client, opts Options) Result {
	result, err := Run(ctx, client, opts)
	require.NoError(t, err)
	return result
}

// --- filenames -------------------------------------------------------------------------------

func TestLongGuildNameIsTruncatedToAUsableFilename(t *testing.T) {
	path := LogFilename("discord_log", "600000000000000005", strings.Repeat("A", 400), "jsonl", DefaultLogDir, time.Now())
	// The 255-byte cap is per path component, so it is the name that has to fit.
	assert.LessOrEqual(t, len(filepath.Base(path)), MaxFilenameBytes)
	target := filepath.Join(t.TempDir(), path)
	require.NoError(t, os.MkdirAll(filepath.Dir(target), 0o755))
	require.NoError(t, os.WriteFile(target, []byte("works"), 0o644), "the real proof: it can actually be created")
}

func TestTruncationDoesNotSplitMultibyteCharacters(t *testing.T) {
	path := LogFilename("discord_log", "600000000000000005", strings.Repeat("日本語", 200), "jsonl", DefaultLogDir, time.Now())
	name := filepath.Base(path)
	assert.LessOrEqual(t, len(name), MaxFilenameBytes)
	assert.True(t, strings.ToValidUTF8(name, "\uFFFD") == name, "no character was cut in half")
	assert.Equal(t, "日本語", TruncateToBytes("日本語日本語", 10))
}

func TestFilenameKeepsIDAndExtension(t *testing.T) {
	path := LogFilename("discord_log", "123", "general", "jsonl.zst", DefaultLogDir, time.Date(2026, 7, 28, 7, 58, 26, 0, time.UTC))
	assert.Equal(t, filepath.Join("logs", "discord_log_123_general_2026-07-28_07_58_26.jsonl.zst"), path)
	assert.Empty(t, filepath.Dir(LogFilename("discord_log", "123", "general", "jsonl", "", time.Now())) != ".", "an empty dir means the working directory")
}

func TestSanitiseStripsEmojiButKeepsOtherScripts(t *testing.T) {
	assert.Equal(t, "日本語 chat ", Sanitise("日本語 chat 🎉👨‍👩‍👧"))
	assert.Equal(t, "ab", Sanitise(`a<>:"/\|?*〡·b`))
}

// --- end to end -------------------------------------------------------------------------------

func guildServer() *testutil.Paging {
	live := append(msgs("10", 1000, 1010), msgs("20", 3000, 3010)...)
	return testutil.NewPaging(live, testutil.Options{})
}

func TestGuildRunWritesExactlyOneNonEmptyFile(t *testing.T) {
	for _, compress := range []bool{true, false} {
		dir := t.TempDir()
		client, _ := guildServer().NewClient()
		result := run(t, client, Options{ID: "600000000000000005", Kind: "guild", OutputDir: filepath.Join(dir, "logs"), Compress: compress})
		assert.Empty(t, result.Truncated)
		assert.Empty(t, result.ThreadFailures)
		assert.True(t, result.Written)
		assert.Equal(t, 2, result.ChannelCount)

		entries, _ := os.ReadDir(dir)
		require.Len(t, entries, 1, "logs land in the log directory, not scattered across the working directory")
		path := onlyFile(t, filepath.Join(dir, "logs"))
		assert.Equal(t, compress, logfile.IsCompressedPath(path))
		assert.Contains(t, filepath.Base(path), "discord_log_600000000000000005_TestGuild_")
		count, _, err := logfile.Scan(path)
		require.NoError(t, err)
		assert.Equal(t, 20, count, "both channels should be present")
		assert.Equal(t, []string{path}, result.Outputs())
	}
}

func TestOutputIsValidJSONLWithTheAPIsBytes(t *testing.T) {
	dir := t.TempDir()
	client, _ := guildServer().NewClient()
	result := run(t, client, Options{ID: "1", Kind: "guild", OutputDir: dir, Compress: false})
	data, err := os.ReadFile(result.LogPath)
	require.NoError(t, err)
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var m map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &m))
		assert.Contains(t, m, "id")
	}
	// The exact bytes the fake produced, not a re-serialisation.
	want, _ := json.Marshal(testutil.Message(1000, "10", "hello", "alice"))
	assert.Contains(t, string(data), string(want))
}

func TestARunThatWritesNothingLeavesNoDirectory(t *testing.T) {
	// The lazy-open rule extends to the directory: no output, no artefacts at all.
	dir := t.TempDir()
	client, _ := testutil.NewPaging(nil, testutil.Options{}).NewClient()
	result := run(t, client, Options{ID: "100", Kind: "channel", OutputDir: filepath.Join(dir, "logs")})
	assert.False(t, result.Written)
	assert.Empty(t, result.Outputs())
	entries, _ := os.ReadDir(dir)
	assert.Empty(t, entries)
}

func TestFailedChannelListingStopsTheGuildRun(t *testing.T) {
	// A guild whose channels cannot be listed must not exit 0 having read nothing.
	dir := t.TempDir()
	client := testutil.InstantClient(discord.NewFake(func(discord.Request) (discord.Response, error) { return discord.Status(500), nil }))
	_, err := Run(ctx, client, Options{ID: "1", Kind: "guild", OutputDir: dir})
	require.ErrorIs(t, err, ErrListingFailed)
	entries, _ := os.ReadDir(dir)
	assert.Empty(t, entries, "no output file should pretend to be the guild")
}

func TestGuildRunIncludesThreadMessages(t *testing.T) {
	// Active and archived threads are fetched like channels, so nothing in them is lost.
	live := append(msgs("10", 1000, 1005), msgs("900", 2000, 2003)...) // active thread
	live = append(live, msgs("800", 3000, 3002)...)                    // archived thread
	server := testutil.NewPaging(live, testutil.Options{
		ActiveThreads:   []map[string]any{{"id": "900", "parent_id": "10"}},
		ArchivedThreads: map[string][]map[string]any{"10": {{"id": "800", "thread_metadata": map[string]any{"archive_timestamp": "2024-01-01T00:00:00+00:00"}}}},
		Override: map[string]discord.Handler{
			"/guilds/1/channels": func(discord.Request) (discord.Response, error) {
				return discord.JSON([]map[string]any{{"id": "10", "type": 0}}), nil
			},
		},
	})
	client, _ := server.NewClient()
	result := run(t, client, Options{ID: "1", Kind: "guild", OutputDir: t.TempDir()})
	ids, _ := idsIn(t, result.LogPath)
	expected := map[string]bool{}
	for _, i := range []int{1000, 1001, 1002, 1003, 1004, 2000, 2001, 2002, 3000, 3001} {
		expected[strings.TrimSpace(testutil.Sprintf("%d", i))] = true
	}
	assert.Equal(t, expected, ids)
}

func TestGuildRunExcludesChannelsByIDAndNameWithTheirThreads(t *testing.T) {
	live := append(msgs("10", 1000, 1005), msgs("20", 2000, 2005)...) // keep; exclude by name "mod"
	live = append(live, msgs("30", 3000, 3005)...)                    // exclude by id
	live = append(live, msgs("900", 4000, 4003)...)                   // thread under excluded 20
	live = append(live, msgs("901", 5000, 5003)...)                   // thread under kept 10
	server := testutil.NewPaging(live, testutil.Options{
		ActiveThreads: []map[string]any{{"id": "900", "parent_id": "20", "type": 11}, {"id": "901", "parent_id": "10", "type": 11}},
		Override: map[string]discord.Handler{
			"/guilds/1/channels": func(discord.Request) (discord.Response, error) {
				return discord.JSON([]map[string]any{
					{"id": "10", "type": 0, "name": "general"},
					{"id": "20", "type": 0, "name": "mod-log"},
					{"id": "30", "type": 0, "name": "announcements"},
				}), nil
			},
		},
	})
	client, fake := server.NewClient()
	result := run(t, client, Options{ID: "1", Kind: "guild", OutputDir: t.TempDir(), Exclude: exclude.New([]string{"30"}, []string{"mod"})})
	_, channels := idsIn(t, result.LogPath)
	assert.Equal(t, map[string]bool{"10": true, "901": true}, channels, "excluded channels and the thread under one of them are all skipped")
	assert.Equal(t, 0, fake.Count("/channels/20/threads"), "an excluded channel's threads are never even listed")
}

func TestForumContentIsReachedThroughItsThreads(t *testing.T) {
	// A forum cannot be asked for messages itself; its posts are threads.
	server := testutil.NewPaging(msgs("800", 3000, 3003), testutil.Options{
		ArchivedThreads: map[string][]map[string]any{"50": {{"id": "800", "thread_metadata": map[string]any{"archive_timestamp": "2024-01-01T00:00:00+00:00"}}}},
		Override: map[string]discord.Handler{
			"/guilds/1/channels": func(discord.Request) (discord.Response, error) {
				return discord.JSON([]map[string]any{{"id": "50", "type": 15}}), nil // forum only
			},
		},
	})
	client, fake := server.NewClient()
	result := run(t, client, Options{ID: "1", Kind: "guild", OutputDir: t.TempDir()})
	ids, _ := idsIn(t, result.LogPath)
	assert.Equal(t, map[string]bool{"3000": true, "3001": true, "3002": true}, ids)
	assert.Equal(t, 0, fake.Count("/channels/50/messages"), "the forum itself is never asked for messages")
}

func TestChannelRunIncludesItsOwnThreadsOnly(t *testing.T) {
	live := append(msgs("10", 1000, 1003), msgs("900", 2000, 2002)...)
	live = append(live, msgs("901", 4000, 4002)...) // another channel's
	server := testutil.NewPaging(live, testutil.Options{
		ActiveThreads: []map[string]any{{"id": "900", "parent_id": "10"}, {"id": "901", "parent_id": "20"}},
	})
	client, _ := server.NewClient()
	result := run(t, client, Options{ID: "10", Kind: "channel", OutputDir: t.TempDir()})
	ids, _ := idsIn(t, result.LogPath)
	assert.Equal(t, map[string]bool{"1000": true, "1001": true, "1002": true, "2000": true, "2001": true}, ids)
	assert.Contains(t, result.LogPath, "discord_log_10_chan-10_")
}

func TestAForumChannelRunHasNoMessagesOfItsOwn(t *testing.T) {
	server := testutil.NewPaging(msgs("800", 3000, 3002), testutil.Options{
		ArchivedThreads: map[string][]map[string]any{"50": {{"id": "800"}}},
		Override: map[string]discord.Handler{
			"/channels/50": func(req discord.Request) (discord.Response, error) {
				if strings.HasSuffix(req.URL, "/channels/50") {
					return discord.JSON(map[string]any{"id": "50", "name": "forum", "type": 15, "guild_id": "1"}), nil
				}
				return discord.Response{}, nil // fall through to the listings
			},
		},
	})
	client, fake := server.NewClient()
	result := run(t, client, Options{ID: "50", Kind: "channel", OutputDir: t.TempDir()})
	ids, _ := idsIn(t, result.LogPath)
	assert.Equal(t, map[string]bool{"3000": true, "3001": true}, ids)
	assert.Equal(t, 0, fake.Count("/channels/50/messages"))
}

func TestADMRunNamesTheLogAfterTheRecipient(t *testing.T) {
	server := testutil.NewPaging(msgs("77", 1000, 1002), testutil.Options{
		Override: map[string]discord.Handler{
			"/channels/77": func(req discord.Request) (discord.Response, error) {
				if strings.HasSuffix(req.URL, "/channels/77") {
					return discord.JSON(map[string]any{"id": "77", "type": 1, "recipients": []map[string]any{{"username": "bob"}}}), nil
				}
				return discord.Response{}, nil
			},
		},
	})
	client, fake := server.NewClient()
	result := run(t, client, Options{ID: "77", Kind: "dm", OutputDir: t.TempDir()})
	assert.Contains(t, result.LogPath, "discord_log_77_bobDM_")
	assert.Equal(t, 0, fake.Count("/threads/"), "DMs have no threads to list")
	assert.Equal(t, 1, fake.Count("/channels/77/messages/search"), "a DM's count uses the channel search")
}

func TestFailedThreadListingMarksTheRunIncomplete(t *testing.T) {
	// Messages still arrive, but the run must not claim to be a complete archive.
	server := testutil.NewPaging(msgs("10", 1000, 1003), testutil.Options{
		Override: map[string]discord.Handler{
			"/threads/": func(discord.Request) (discord.Response, error) { return discord.Status(500), nil },
		},
	})
	client, _ := server.NewClient()
	result := run(t, client, Options{ID: "1", Kind: "guild", OutputDir: t.TempDir()})
	assert.NotEmpty(t, result.ThreadFailures)
	assert.True(t, result.Written, "the messages that could be read are still written")
	ids, _ := idsIn(t, result.LogPath)
	assert.Len(t, ids, 3)
}

func TestTruncatedChannelIsReportedButPartialResultsAreKept(t *testing.T) {
	server := testutil.NewPaging(msgs("100", 1000, 1250), testutil.Options{DieAfterPages: 2})
	client, _ := server.NewClient()
	result := run(t, client, Options{ID: "100", Kind: "channel", OutputDir: t.TempDir()})
	assert.Equal(t, []string{"100"}, result.Truncated)
	count, _, err := logfile.Scan(result.LogPath)
	require.NoError(t, err)
	assert.Equal(t, 100, count, "the first page is kept even though the second died")
}

func TestADeniedChannelIsCompleteNotTruncated(t *testing.T) {
	// A channel we cannot read at all is reported as such, not as a truncated archive.
	server := testutil.NewPaging(msgs("100", 1000, 1010), testutil.Options{Denied: []string{"100"}})
	client, _ := server.NewClient()
	result := run(t, client, Options{ID: "100", Kind: "channel", OutputDir: t.TempDir()})
	assert.Empty(t, result.Truncated)
	assert.False(t, result.Written)
}

func TestAfterSeedsTheCursorAndNeverDuplicatesTheParam(t *testing.T) {
	server := testutil.NewPaging(msgs("100", 9000, 9500), testutil.Options{})
	client, fake := server.NewClient()
	after := snowflake.ID(9199)
	result := run(t, client, Options{ID: "100", Kind: "channel", OutputDir: t.TempDir(), After: &after})
	ids, _ := idsIn(t, result.LogPath)
	assert.Len(t, ids, 300)
	assert.False(t, ids["9199"], "after is exclusive")
	assert.True(t, ids["9200"])
	for _, u := range fake.URLs() {
		if strings.Contains(u, "/messages?") && !strings.Contains(u, "search") {
			assert.Equal(t, 1, strings.Count(u, "after="), "duplicate after= breaks pagination")
		}
	}
	assert.Equal(t, 1, fake.Count("min_id=9199"), "the count is bounded by the cursor")
}

type recordingPipeline struct {
	submitted []int64
	drains    int
}

func (r *recordingPipeline) Submit(m discord.Message) { r.submitted = append(r.submitted, int64(m.ID)) }
func (r *recordingPipeline) Drain()                   { r.drains++ }

func TestPipelinesSeeEveryMessageAfterItIsWritten(t *testing.T) {
	server := testutil.NewPaging(msgs("100", 1000, 1150), testutil.Options{})
	client, _ := server.NewClient()
	p := &recordingPipeline{}
	result := run(t, client, Options{ID: "100", Kind: "channel", OutputDir: t.TempDir(), Pipelines: []Pipeline{p}})
	assert.Len(t, p.submitted, 150)
	assert.Equal(t, 2, p.drains, "once per page")
	count, _, _ := logfile.Scan(result.LogPath)
	assert.Equal(t, 150, count)
}

func TestCancellationMarksTheRunInterrupted(t *testing.T) {
	cancelled, cancel := context.WithCancel(ctx)
	server := testutil.NewPaging(msgs("100", 1000, 1300), testutil.Options{})
	client, _ := server.NewClient()
	pages := 0
	stopper := &funcPipeline{drain: func() {
		pages++
		if pages == 2 {
			cancel()
		}
	}}
	result, err := Run(cancelled, client, Options{ID: "100", Kind: "channel", OutputDir: t.TempDir(), Pipelines: []Pipeline{stopper}})
	require.NoError(t, err)
	assert.True(t, result.Interrupted)
	count, _, _ := logfile.Scan(result.LogPath)
	assert.Equal(t, 200, count, "everything fetched before the interrupt is flushed")
}

type funcPipeline struct{ drain func() }

func (f *funcPipeline) Submit(discord.Message) {}
func (f *funcPipeline) Drain()                 { f.drain() }

func TestWriterFailureIsReported(t *testing.T) {
	dir := t.TempDir()
	// A file where the log directory should be makes every open fail.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "logs"), []byte("in the way"), 0o644))
	client, _ := guildServer().NewClient()
	result := run(t, client, Options{ID: "1", Kind: "guild", OutputDir: filepath.Join(dir, "logs")})
	assert.Error(t, result.WriterErr)
	assert.Empty(t, result.Outputs())
}
