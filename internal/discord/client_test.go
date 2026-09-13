package discord_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/12932/discord_message_retriever/internal/discord"
	"github.com/12932/discord_message_retriever/internal/snowflake"
	"github.com/12932/discord_message_retriever/internal/testutil"
	"github.com/12932/discord_message_retriever/internal/throttle"
)

var ctx = context.Background()

const someURL = "https://discord.com/api/v9/x"

func clientWith(handler discord.Handler) (*discord.Client, *discord.Fake) {
	fake := discord.NewFake(handler)
	return testutil.InstantClient(fake), fake
}

func messages(from, to int64) []map[string]any {
	var out []map[string]any
	for i := from; i < to; i++ {
		out = append(out, testutil.Msg(i))
	}
	return out
}

// --- request layer: a failure must never look like an empty result ------------------------

func TestRetriesThenSucceeds(t *testing.T) {
	attempts := 0
	c, _ := clientWith(func(discord.Request) (discord.Response, error) {
		attempts++
		if attempts < 3 {
			return discord.Status(429).WithHeader("retry-after", "0"), nil
		}
		return discord.JSON([]map[string]any{{"id": "42"}}), nil
	})
	data, err := c.RequestAPIData(ctx, someURL)
	require.NoError(t, err)
	assert.JSONEq(t, `[{"id":"42"}]`, string(data))
	assert.Equal(t, 3, attempts)
}

func TestPersistentServerErrorFails(t *testing.T) {
	c, fake := clientWith(func(discord.Request) (discord.Response, error) { return discord.Status(500), nil })
	_, err := c.RequestAPIData(ctx, someURL)
	var apiErr *discord.APIError
	require.ErrorAs(t, err, &apiErr)
	assert.False(t, errors.Is(err, discord.ErrAccessDenied))
	assert.Equal(t, discord.MaxAttempts, len(fake.Requests()))
}

func TestTransientServerAndEdgeErrorsAreRetried(t *testing.T) {
	// Discord sits behind Cloudflare, whose 52x blips used to truncate a channel.
	for _, status := range []int{500, 502, 520, 522, 524} {
		attempts := 0
		c, _ := clientWith(func(discord.Request) (discord.Response, error) {
			attempts++
			if attempts < 3 {
				return discord.Status(status), nil
			}
			return discord.JSON(map[string]any{"ok": true}), nil
		})
		data, err := c.RequestAPIData(ctx, someURL)
		require.NoError(t, err, status)
		assert.JSONEq(t, `{"ok":true}`, string(data))
		assert.Equal(t, 3, attempts)
	}
}

func TestServerAdviceBeyondOurBackoffCapIsHonoured(t *testing.T) {
	// Sleeping shorter than asked just spends another attempt on a guaranteed 429.
	assert.Equal(t, 300.0, discord.RetryDelay(discord.Status(429).WithHeader("retry-after", "300"), 1))
}

func TestServerAdviceIsStillBounded(t *testing.T) {
	// A garbage or hostile retry-after header must not park a run for hours.
	assert.Equal(t, discord.MaxServerDelay, discord.RetryDelay(discord.Status(429).WithHeader("retry-after", "999999"), 1))
	assert.Equal(t, discord.BackoffDelay(2), discord.RetryDelay(discord.Status(429).WithHeader("retry-after", "soon"), 2))
}

func TestAccessErrorsAreNotRetried(t *testing.T) {
	for _, status := range []int{401, 403, 404} {
		attempts := 0
		c, _ := clientWith(func(discord.Request) (discord.Response, error) {
			attempts++
			return discord.Status(status), nil
		})
		_, err := c.RequestAPIData(ctx, someURL)
		assert.ErrorIs(t, err, discord.ErrAccessDenied, status)
		assert.Equal(t, 1, attempts, "access denials should fail fast, not burn the retry budget")
	}
}

func TestOtherClientErrorsFailWithoutRetry(t *testing.T) {
	attempts := 0
	c, _ := clientWith(func(discord.Request) (discord.Response, error) {
		attempts++
		return discord.Response{Status: 400, Body: []byte(`{"message": "bad request"}`)}, nil
	})
	_, err := c.RequestAPIData(ctx, someURL)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "HTTP 400")
	assert.Contains(t, err.Error(), "bad request")
	assert.Equal(t, 1, attempts)
}

func TestGetAPIDataStaysTolerant(t *testing.T) {
	c, _ := clientWith(func(discord.Request) (discord.Response, error) { return discord.Status(500), nil })
	assert.Nil(t, c.GetAPIData(ctx, someURL))
}

func TestTransportErrorIsRetriedThenFails(t *testing.T) {
	c, fake := clientWith(func(discord.Request) (discord.Response, error) { return discord.Response{}, errors.New("boom") })
	_, err := c.RequestAPIData(ctx, someURL)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "transport error")
	assert.Equal(t, discord.MaxAttempts, len(fake.Requests()))
}

func TestMalformedJSONIsAnError(t *testing.T) {
	c, _ := clientWith(func(discord.Request) (discord.Response, error) {
		return discord.Response{Status: 200, Body: []byte(`{not json`)}, nil
	})
	_, err := c.RequestAPIData(ctx, someURL)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "malformed JSON")
}

func TestA429TeachesTheRouteToPaceItself(t *testing.T) {
	// The proactive half: every outcome feeds the throttle, so the route that just 429'd
	// carries a non-zero spacing into the next request.
	calls := 0
	c, _ := clientWith(func(discord.Request) (discord.Response, error) {
		calls++
		if calls == 1 {
			// No retry-after, so the reactive retry sleeps ~nothing here; the throttle still
			// learns from the 429 and floors the spacing at MinStep.
			return discord.Response{Status: 429, Body: []byte("{}")}, nil
		}
		return discord.JSON(map[string]any{"ok": true}), nil
	})
	url := "https://discord.com/api/v9/guilds/1/messages/search?channel_id=2"
	data, err := c.RequestAPIData(ctx, url)
	require.NoError(t, err, "it still recovers on the retry")
	assert.JSONEq(t, `{"ok":true}`, string(data))
	assert.Equal(t, throttle.MinStep, c.Throttle.Spacing(url), "and the route now paces itself")
}

func TestContextCancellationStopsTheRetryLoop(t *testing.T) {
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	c, fake := clientWith(func(discord.Request) (discord.Response, error) { return discord.Status(500), nil })
	_, err := c.RequestAPIData(cancelled, someURL)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, fake.Requests())
}

// --- the headers every request carries ----------------------------------------------------

func TestEveryRequestCarriesTheIdentityHeaders(t *testing.T) {
	c, fake := clientWith(func(discord.Request) (discord.Response, error) { return discord.JSON(map[string]any{}), nil })
	c.RememberGuild("100", "77")
	_, err := c.RequestAPIData(ctx, "https://discord.com/api/v9/channels/100/messages?limit=100")
	require.NoError(t, err)
	req := fake.Requests()[0]
	assert.Equal(t, "GET", req.Method)
	headers := map[string]string{}
	for _, h := range req.Headers {
		headers[h.Key] = h.Value
	}
	assert.Equal(t, "test-token", headers["authorization"])
	assert.Equal(t, "https://discord.com/channels/77/100", headers["referer"])
	assert.NotEmpty(t, headers["x-super-properties"])
	assert.NotContains(t, headers, "origin")
}

// --- the shared page walker -----------------------------------------------------------------

func collect(t *testing.T, c *discord.Client, channel string, after int64, until *int64) []int64 {
	var ids []int64
	var untilID *snowflake.ID
	if until != nil {
		u := snowflake.ID(*until)
		untilID = &u
	}
	err := c.IterMessagePages(ctx, channel, snowflake.ID(after), untilID, func(page []discord.Message) error {
		ids = append(ids, testutil.IDs(page)...)
		return nil
	})
	require.NoError(t, err)
	return ids
}

func TestPagesArriveOldestFirst(t *testing.T) {
	c, _ := testutil.NewPaging(messages(1000, 1250), testutil.Options{}).NewClient()
	ids := collect(t, c, "100", 999, nil)
	var expected []int64
	for i := int64(1000); i < 1250; i++ {
		expected = append(expected, i)
	}
	assert.Equal(t, expected, ids)
}

func TestUntilIDStopsAtTheBoundary(t *testing.T) {
	c, _ := testutil.NewPaging(messages(1000, 1250), testutil.Options{}).NewClient()
	until := int64(1150)
	ids := collect(t, c, "100", 999, &until)
	assert.Len(t, ids, 151, "must not yield past until_id")
	assert.Equal(t, int64(1150), ids[len(ids)-1])
}

func TestEmptyChannelYieldsNothing(t *testing.T) {
	c, _ := testutil.NewPaging(nil, testutil.Options{}).NewClient()
	assert.Empty(t, collect(t, c, "100", 0, nil))
}

func TestStuckCursorDoesNotLoopForever(t *testing.T) {
	// A server that never advances the cursor must not spin the loop indefinitely.
	calls := 0
	c, _ := clientWith(func(discord.Request) (discord.Response, error) {
		calls++
		return discord.JSON([]map[string]any{{"id": "500"}}), nil // always the same id
	})
	pages := 0
	err := c.IterMessagePages(ctx, "100", 999, nil, func([]discord.Message) error { pages++; return nil })
	require.NoError(t, err)
	assert.Less(t, calls, 5, "should bail out, not hammer the API")
	assert.Equal(t, 0, pages)
}

func TestRawBytesAreHandedOverUnchanged(t *testing.T) {
	// The log stores what the API sent. A walk over three pages must deliver every message's
	// bytes exactly as the server produced them.
	live := messages(1000, 1250)
	live[7]["content"] = "unicode ✓ and \"quotes\" and a\tTAB"
	live[8]["extra"] = map[string]any{"nested": []any{1.5, "x", nil, map[string]any{"big": "12345678901234567890"}}}
	server := testutil.NewPaging(live, testutil.Options{})
	c, fake := server.NewClient()
	byID := map[int64]json.RawMessage{}
	err := c.IterMessagePages(ctx, "100", 999, nil, func(page []discord.Message) error {
		for _, m := range page {
			byID[int64(m.ID)] = m.Raw
		}
		return nil
	})
	require.NoError(t, err)
	assert.Len(t, byID, 250)
	assert.Equal(t, 4, fake.Count("/channels/100/messages?"), "three full pages and the empty one that ends the walk")

	// Rebuild what the server sent for two messages and compare bytes, not structure.
	for _, i := range []int{7, 8} {
		want, _ := json.Marshal(live[i])
		got := byID[int64(1000+i)]
		assert.Equal(t, string(want), string(got))
	}
}

func TestErrStopEndsTheWalkCleanly(t *testing.T) {
	c, fake := testutil.NewPaging(messages(1000, 1250), testutil.Options{}).NewClient()
	err := c.IterMessagePages(ctx, "100", 999, nil, func([]discord.Message) error { return discord.ErrStop })
	require.NoError(t, err)
	assert.Equal(t, 1, fake.Count("/messages?"))
}

func TestGetFirstMessageID(t *testing.T) {
	c, fake := testutil.NewPaging(messages(1000, 1050), testutil.Options{}).NewClient()
	id, ok, err := c.GetFirstMessageID(ctx, "100", nil)
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, snowflake.ID(999), id, "one before the oldest message, so the cursor is exclusive")
	assert.Contains(t, fake.URLs()[0], "after=99", "channel id minus one predates every message")

	after := snowflake.ID(1020)
	id, ok, err = c.GetFirstMessageID(ctx, "100", &after)
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, snowflake.ID(1020), id)

	_, ok, err = c.GetFirstMessageID(ctx, "200", nil)
	require.NoError(t, err)
	assert.False(t, ok, "an empty channel has no first message")

	denied, _ := testutil.NewPaging(messages(1000, 1050), testutil.Options{Denied: []string{"100"}}).NewClient()
	_, ok, err = denied.GetFirstMessageID(ctx, "100", nil)
	require.NoError(t, err)
	assert.False(t, ok, "a refusal is not an error here")
}

// --- channel metadata and counts ------------------------------------------------------------

func TestGetMessageReturnsTheRawMessage(t *testing.T) {
	c, fake := clientWith(func(discord.Request) (discord.Response, error) {
		return discord.JSON(map[string]any{"id": "200", "channel_id": "100", "attachments": []any{}}), nil
	})
	raw := c.GetMessage(ctx, "100", "200")
	assert.JSONEq(t, `{"id":"200","channel_id":"100","attachments":[]}`, string(raw))
	assert.Equal(t, discord.APIEndpoint+"/channels/100/messages/200", fake.URLs()[0])
}

func TestGetMessageReturnsNilWhenTheMessageOrChannelIsGone(t *testing.T) {
	for _, status := range []int{403, 404, 500} {
		c, _ := clientWith(func(discord.Request) (discord.Response, error) { return discord.Status(status), nil })
		assert.Nil(t, c.GetMessage(ctx, "100", "200"), status)
	}
}

func TestDescribeChannelReturnsNameDMFlagAndGuildInOneRequest(t *testing.T) {
	c, fake := clientWith(func(discord.Request) (discord.Response, error) {
		return discord.JSON(map[string]any{"id": "100", "name": "general", "guild_id": "77"}), nil
	})
	d := c.DescribeChannel(ctx, "100")
	assert.Equal(t, discord.ChannelDescription{Name: "general", GuildID: "77"}, d)
	assert.Len(t, fake.Requests(), 1)
	assert.Equal(t, "77", c.GuildOf("100"), "the guild is remembered for later referers")
}

func TestDescribeChannelHandlesADM(t *testing.T) {
	c, _ := clientWith(func(discord.Request) (discord.Response, error) {
		return discord.JSON(map[string]any{"recipients": []map[string]any{{"username": "bob"}}}), nil
	})
	assert.Equal(t, discord.ChannelDescription{Name: "bob", IsDM: true}, c.DescribeChannel(ctx, "100"))
}

func TestUnnamedGroupDMIsLabelledByItsMembers(t *testing.T) {
	// Group DM objects carry name: null until someone sets one - which is the default.
	c, _ := clientWith(func(discord.Request) (discord.Response, error) {
		return discord.JSON(map[string]any{"type": 3, "name": nil, "recipients": []map[string]any{{"username": "alice"}, {"username": "bob"}}}), nil
	})
	d := c.DescribeChannel(ctx, "100")
	assert.True(t, d.IsDM)
	assert.Empty(t, d.GuildID)
	assert.Contains(t, d.Name, "alice")
	assert.Contains(t, d.Name, "bob")
}

func TestNamedGroupDMKeepsItsNameAndCountsAsADM(t *testing.T) {
	c, _ := clientWith(func(discord.Request) (discord.Response, error) {
		return discord.JSON(map[string]any{"type": 3, "name": "the gang", "recipients": []map[string]any{{"username": "alice"}}}), nil
	})
	assert.Equal(t, discord.ChannelDescription{Name: "the gang", IsDM: true}, c.DescribeChannel(ctx, "100"))
}

func TestGroupDMWithNoRecipientsStillGetsAName(t *testing.T) {
	c, _ := clientWith(func(discord.Request) (discord.Response, error) {
		return discord.JSON(map[string]any{"type": 3, "name": nil, "recipients": []any{}}), nil
	})
	d := c.DescribeChannel(ctx, "100")
	assert.NotEmpty(t, d.Name)
	assert.True(t, d.IsDM)
}

func TestNullNamedGuildChannelGetsAPlaceholder(t *testing.T) {
	c, _ := clientWith(func(discord.Request) (discord.Response, error) {
		return discord.JSON(map[string]any{"type": 0, "name": nil, "guild_id": "1"}), nil
	})
	assert.Equal(t, discord.ChannelDescription{Name: "Unknown Channel", GuildID: "1"}, c.DescribeChannel(ctx, "100"))
}

func TestDescribeChannelCarriesLastMessageIDParsed(t *testing.T) {
	c, _ := clientWith(func(discord.Request) (discord.Response, error) {
		return discord.JSON(map[string]any{"name": "general", "guild_id": "77", "last_message_id": "1234"}), nil
	})
	d := c.DescribeChannel(ctx, "100")
	assert.True(t, d.HasLastMessage)
	assert.Equal(t, snowflake.ID(1234), d.LastMessageID)
}

func TestUnparsableLastMessageIDReadsAsUnknown(t *testing.T) {
	c, _ := clientWith(func(discord.Request) (discord.Response, error) {
		return discord.JSON(map[string]any{"name": "general", "guild_id": "77", "last_message_id": "not-a-snowflake"}), nil
	})
	assert.False(t, c.DescribeChannel(ctx, "100").HasLastMessage)
}

func TestDescribeChannelFlattensFailures(t *testing.T) {
	c, _ := clientWith(func(discord.Request) (discord.Response, error) { return discord.Status(500), nil })
	assert.Equal(t, "Unknown Channel", c.DescribeChannel(ctx, "100").Name)
}

func TestTryDescribeChannelDistinguishesRefusalFromError(t *testing.T) {
	c, _ := clientWith(func(discord.Request) (discord.Response, error) { return discord.Status(403), nil })
	_, probe := c.TryDescribeChannel(ctx, "100")
	assert.Equal(t, discord.ProbeNoAccess, probe)

	c, _ = clientWith(func(discord.Request) (discord.Response, error) { return discord.Status(429), nil })
	_, probe = c.TryDescribeChannel(ctx, "100")
	assert.Equal(t, discord.ProbeError, probe, "a rate limit is not evidence access is gone")

	c, _ = clientWith(func(discord.Request) (discord.Response, error) {
		return discord.JSON(map[string]any{"name": "general", "guild_id": "77"}), nil
	})
	d, probe := c.TryDescribeChannel(ctx, "100")
	assert.Equal(t, discord.ProbeOK, probe)
	assert.Equal(t, "general", d.Name)
}

func TestMessageCountBoundsTheSearchBySnowflake(t *testing.T) {
	// min_id is what lets a top-up estimate only what is new.
	c, fake := clientWith(func(discord.Request) (discord.Response, error) {
		return discord.JSON(map[string]any{"total_results": 42}), nil
	})
	count, ok := c.GetMessageCount(ctx, "100", false, "77", 1099, true)
	assert.True(t, ok)
	assert.Equal(t, 42, count)
	assert.Contains(t, fake.URLs()[0], "min_id=1099")
	assert.Contains(t, fake.URLs()[0], "channel_id=100")
	assert.Contains(t, fake.URLs()[0], "/guilds/77/messages/search")
}

func TestMessageCountOmitsMinIDWhenUnbounded(t *testing.T) {
	c, fake := clientWith(func(discord.Request) (discord.Response, error) {
		return discord.JSON(map[string]any{"total_results": 7}), nil
	})
	c.GetMessageCount(ctx, "100", false, "77", 0, false)
	assert.NotContains(t, fake.URLs()[0], "min_id")
}

func TestMessageCountForADMUsesTheChannelSearch(t *testing.T) {
	c, fake := clientWith(func(discord.Request) (discord.Response, error) {
		return discord.JSON(map[string]any{"total_results": 7}), nil
	})
	c.GetMessageCount(ctx, "100", true, "", 0, false)
	assert.Contains(t, fake.URLs()[0], "/channels/100/messages/search?max_id=")
}

func TestMessageCountSeparatesUnavailableFromGenuinelyZero(t *testing.T) {
	c, _ := clientWith(func(discord.Request) (discord.Response, error) { return discord.Status(403), nil })
	_, ok := c.GetMessageCount(ctx, "100", false, "77", 0, false)
	assert.False(t, ok)

	c, _ = clientWith(func(discord.Request) (discord.Response, error) {
		return discord.JSON(map[string]any{"total_results": 0}), nil
	})
	count, ok := c.GetMessageCount(ctx, "100", false, "77", 0, false)
	assert.True(t, ok)
	assert.Equal(t, 0, count)
}

func TestGuildListingsAndNames(t *testing.T) {
	c, _ := testutil.NewPaging(append(messages(1000, 1002), testutil.Message(2000, "200", "x", "bob")), testutil.Options{GuildName: "My Guild"}).NewClient()
	assert.Equal(t, "My Guild", c.GetGuildName(ctx, "1"))
	channels, err := c.GetGuildChannels(ctx, "1")
	require.NoError(t, err)
	assert.Equal(t, []string{"100", "200"}, discord.MessageChannelIDs(channels))
	assert.Equal(t, "1", c.GuildOf("100"))

	failing, _ := clientWith(func(discord.Request) (discord.Response, error) { return discord.Status(500), nil })
	_, err = failing.GetGuildChannels(ctx, "1")
	assert.Error(t, err, "a failed listing must not read as an empty guild")
	assert.Equal(t, "Unknown Guild", failing.GetGuildName(ctx, "1"))
}

func TestMessageChannelIDsSkipsWhatCannotHoldMessages(t *testing.T) {
	channels := testutil.RawMessages([]map[string]any{
		{"id": "1", "type": 0}, {"id": "2", "type": 4}, {"id": "3", "type": 15}, {"id": "4", "type": 2}, {"id": "5"}, {"type": 0},
	})
	assert.Equal(t, []string{"1", "4"}, discord.MessageChannelIDs(channels))
}

// --- threads ----------------------------------------------------------------------------------

func TestCollectThreadsMergesActiveAndArchivedFirstWins(t *testing.T) {
	server := testutil.NewPaging(nil, testutil.Options{
		ActiveThreads: []map[string]any{testutil.ThreadObject("900", "100", 5000, 11), testutil.ThreadObject("901", "100", 0, 11)},
		ArchivedThreads: map[string][]map[string]any{
			"100": {testutil.ThreadObject("900", "100", 4000, 11), testutil.ThreadObject("902", "100", 0, 12)},
			"300": {testutil.ThreadObject("950", "300", 0, 11)},
		},
	})
	c, fake := server.NewClient()
	channels := testutil.RawMessages([]map[string]any{{"id": "100", "type": 0}, {"id": "200", "type": 2}, {"id": "300", "type": 15}})
	threads, failures := c.CollectThreads(ctx, "1", channels, "")
	assert.Empty(t, failures)
	var ids []string
	for _, th := range threads {
		ids = append(ids, th.ID)
	}
	assert.Equal(t, []string{"900", "901", "902", "950"}, ids)
	assert.Equal(t, snowflake.ID(5000), threads[0].LastMessageID, "the active listing's record wins over the archived one")
	assert.True(t, threads[0].HasLastMessage)
	assert.False(t, threads[1].HasLastMessage)
	assert.Equal(t, "100", threads[0].ParentID)
	assert.True(t, threads[2].IsThread)
	assert.Equal(t, 0, fake.Count("/channels/200/threads"), "voice channels cannot hold threads")
	assert.Equal(t, 1, fake.Count("/channels/300/threads"), "forums are walked for their posts")
}

func TestCollectThreadsReportsFailuresButSkipsRefusals(t *testing.T) {
	server := testutil.NewPaging(nil, testutil.Options{Override: map[string]discord.Handler{
		"/channels/100/threads": func(discord.Request) (discord.Response, error) { return discord.Status(403), nil },
		"/channels/200/threads": func(discord.Request) (discord.Response, error) { return discord.Status(500), nil },
	}})
	c, _ := server.NewClient()
	channels := testutil.RawMessages([]map[string]any{{"id": "100", "type": 0}, {"id": "200", "type": 0}})
	_, failures := c.CollectThreads(ctx, "1", channels, "")
	require.Len(t, failures, 1)
	assert.Contains(t, failures[0], "channel 200")
}

func TestCollectThreadsWithoutAGuildSkipsTheActiveListing(t *testing.T) {
	c, fake := testutil.NewPaging(nil, testutil.Options{}).NewClient()
	channels := testutil.RawMessages([]map[string]any{{"id": "100", "type": 0}})
	_, failures := c.CollectThreads(ctx, "", channels, "")
	assert.Empty(t, failures)
	assert.Equal(t, 0, fake.Count("/threads/active"))
}

func TestActiveThreadsCanBeScopedToAParent(t *testing.T) {
	server := testutil.NewPaging(nil, testutil.Options{
		ActiveThreads: []map[string]any{testutil.ThreadObject("900", "100", 0, 11), testutil.ThreadObject("901", "200", 0, 11)},
	})
	c, _ := server.NewClient()
	threads, err := c.GetActiveThreads(ctx, "1", "200")
	require.NoError(t, err)
	require.Len(t, threads, 1)
	assert.Equal(t, "901", threads[0].ID)
}

func TestArchivedThreadsWalkThePagination(t *testing.T) {
	pages := 0
	c, fake := clientWith(func(req discord.Request) (discord.Response, error) {
		pages++
		switch pages {
		case 1:
			return discord.JSON(map[string]any{
				"threads":  []map[string]any{{"id": "900", "thread_metadata": map[string]any{"archive_timestamp": "2024-01-01T00:00:00+00:00"}}},
				"has_more": true,
			}), nil
		case 2:
			assert.Contains(t, req.URL, "before=2024-01-01T00%3A00%3A00%2B00%3A00", "the cursor is URL-escaped")
			return discord.JSON(map[string]any{
				"threads":  []map[string]any{{"id": "901", "thread_metadata": map[string]any{"archive_timestamp": "2023-01-01T00:00:00+00:00"}}},
				"has_more": false,
			}), nil
		}
		return discord.Status(500), nil
	})
	threads, err := c.GetArchivedThreads(ctx, "100")
	require.NoError(t, err)
	assert.Len(t, threads, 2)
	assert.Len(t, fake.Requests(), 2)
}

func TestArchivedThreadsStuckCursorStops(t *testing.T) {
	calls := 0
	c, _ := clientWith(func(discord.Request) (discord.Response, error) {
		calls++
		return discord.JSON(map[string]any{
			"threads":  []map[string]any{{"id": fmt.Sprint(900 + calls), "thread_metadata": map[string]any{"archive_timestamp": "same"}}},
			"has_more": true,
		}), nil
	})
	threads, err := c.GetArchivedThreads(ctx, "100")
	require.NoError(t, err)
	assert.Equal(t, 2, calls, "one page to learn the cursor, one to see it did not move")
	assert.Len(t, threads, 2)
}

// --- Do, the primitive the deleter uses ---------------------------------------------------

func TestDoSendsOriginOnNonGetAndFeedsTheThrottle(t *testing.T) {
	c, fake := clientWith(func(discord.Request) (discord.Response, error) {
		return discord.Status(429).WithHeader("retry-after", "2"), nil
	})
	url := "https://discord.com/api/v9/channels/100/messages/900"
	resp, err := c.Do(ctx, "DELETE", url)
	require.NoError(t, err)
	assert.Equal(t, 429, resp.Status)
	assert.Equal(t, 2.0, c.Throttle.Spacing(url))
	var origin string
	for _, h := range fake.Requests()[0].Headers {
		if h.Key == "origin" {
			origin = h.Value
		}
	}
	assert.Equal(t, "https://discord.com", origin)
}
