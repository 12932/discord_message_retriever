package emotes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/12932/discord_message_retriever/internal/fsutil"
	"github.com/12932/discord_message_retriever/internal/testutil"
)

// Real ids from the project's logs, so the shapes under test are the shapes Discord sends.
const (
	staticID     = "957722431030722620"  // <:flushedbread:...>
	animatedID   = "613796798795874362"  // <a:widePeepoHappyRightHeart:...>
	reactionID   = "866550832170270761"  // OMEGALUL
	lottieID     = "749054660769218631"  // "Wave", format_type 3
	pngStickerID = "1463687676313211012" // "examplesticker ", format_type 1
	gifStickerID = "1417580160856887406" // "example cat", format_type 4
)

var (
	png    = append([]byte("\x89PNG\r\n\x1a\n"), []byte("payload")...)
	gif    = []byte("GIF89apayload")
	webp   = []byte("RIFF????WEBPVP8 payload")
	lottie = []byte(`{"v":"5.6.2","fr":60,"ip":0,"op":120,"w":320,"h":320}`)
)

func emoteURL(id, ext, query string) string { return EmojiCDN + "/" + id + "." + ext + query }

// fakeFetcher answers from a map: bytes are served, an int is a status code (404 and 415 mean
// "no such format"), an error is raised. A URL absent from the map answers 404.
type fakeFetcher struct {
	mu       sync.Mutex
	payloads map[string]any
	calls    []string
}

func newFetcher(payloads map[string]any) *fakeFetcher { return &fakeFetcher{payloads: payloads} }

func (f *fakeFetcher) Fetch(_ context.Context, url string, maxBytes int64) ([]byte, int, error) {
	f.mu.Lock()
	f.calls = append(f.calls, url)
	payload, ok := f.payloads[url]
	f.mu.Unlock()
	if !ok {
		return nil, 404, nil
	}
	switch v := payload.(type) {
	case error:
		return nil, 0, v
	case int:
		if NoSuchFormat[v] {
			return nil, v, nil
		}
		return nil, 0, fmt.Errorf("HTTP %d", v)
	case []byte:
		if int64(len(v)) > maxBytes {
			return nil, 0, ErrTooLarge
		}
		return v, 0, nil
	}
	panic("bad payload")
}

func (f *fakeFetcher) Calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

func (f *fakeFetcher) Reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = nil
}

func message(content string) json.RawMessage {
	raw, _ := json.Marshal(testutil.Message(1, "100", content, "alice"))
	return raw
}

func fetch(job Job, outdir string, f Fetcher) Result {
	return DownloadAsset(context.Background(), job, outdir, DefaultSettings(), f)
}

func runPool(t *testing.T, jobs []Job, dir string, f Fetcher, maxInflight int) *Pool {
	t.Helper()
	pool := NewPool(filepath.Join(dir, "emotes"), filepath.Join(dir, "stickers"), DefaultSettings(), 0, maxInflight, f)
	defer pool.Close()
	pool.Submit(jobs)
	pool.Finish(nil)
	return pool
}

// --- discovery: emotes in message content -----------------------------------------------------

func TestInlineEmoteIsFound(t *testing.T) {
	jobs := CollectJobs(message("lol <:flushedbread:" + staticID + "> yeah"))
	require.Len(t, jobs, 1)
	assert.Equal(t, EmoteJob(staticID, "flushedbread", false), jobs[0])
}

func TestAnimatedInlineEmoteIsMarkedAnimated(t *testing.T) {
	jobs := CollectJobs(message("<a:widePeepoHappyRightHeart:" + animatedID + ">"))
	require.Len(t, jobs, 1)
	assert.True(t, jobs[0].Animated)
}

func TestTheSameEmoteTwiceInOneMessageIsOneJob(t *testing.T) {
	assert.Len(t, CollectJobs(message(fmt.Sprintf("<:a:%s> <:a:%s>", staticID, staticID))), 1)
}

func TestSeveralDistinctEmotesAreSeveralJobs(t *testing.T) {
	jobs := CollectJobs(message(fmt.Sprintf("<:a:%s> <a:b:%s> <:c:%s>", staticID, animatedID, reactionID)))
	assert.Len(t, jobs, 3)
	assert.Equal(t, staticID, jobs[0].AssetID, "first-seen order")
}

func TestLookalikesAreNotEmotes(t *testing.T) {
	for _, content := range []string{
		"<:short:123>", // id too short
		"<:name with space:" + staticID + ">",
		"<:" + staticID + ">", // no name
		"<@" + staticID + ">", // a user mention
		"<#" + staticID + ">", // a channel mention
		":flushedbread:",      // bare shortcode
		"<:name:" + staticID,  // unterminated
		"<:" + strings.Repeat("x", 65) + ":" + staticID + ">", // name too long
	} {
		assert.Empty(t, CollectJobs(message(content)), content)
	}
}

func TestAMessageWithNoContentKeyIsFine(t *testing.T) {
	assert.Empty(t, CollectJobs(json.RawMessage(`{"id": "1", "channel_id": "100"}`)))
	assert.Empty(t, CollectJobs(json.RawMessage(`not json`)))
}

func TestAPathologicalContentStringDoesNotHang(t *testing.T) {
	content := strings.Repeat("<:", 50_000) + strings.Repeat(":", 50_000)
	start := time.Now()
	assert.Empty(t, CollectJobs(message(content)))
	assert.Less(t, time.Since(start), 2*time.Second)
}

// --- discovery: reactions -----------------------------------------------------------------------

func withReactions(reactions []map[string]any) json.RawMessage {
	m := testutil.Message(1, "100", "", "alice")
	m["reactions"] = reactions
	raw, _ := json.Marshal(m)
	return raw
}

func TestReactionEmojiBecomesAJob(t *testing.T) {
	jobs := CollectJobs(withReactions([]map[string]any{{"emoji": map[string]any{"id": reactionID, "name": "OMEGALUL"}, "count": 3}}))
	require.Len(t, jobs, 1)
	assert.Equal(t, EmoteJob(reactionID, "OMEGALUL", false), jobs[0])
}

func TestAnimatedReactionIsMarkedAnimated(t *testing.T) {
	jobs := CollectJobs(withReactions([]map[string]any{{"emoji": map[string]any{"id": animatedID, "name": "d", "animated": true}}}))
	assert.True(t, jobs[0].Animated)
}

func TestUnicodeReactionIsSkipped(t *testing.T) {
	assert.Empty(t, CollectJobs(withReactions([]map[string]any{{"emoji": map[string]any{"id": nil, "name": "👍"}}})))
}

func TestInlineAnimatedEvidenceBeatsAStaticReaction(t *testing.T) {
	m := testutil.Message(1, "100", "<a:d:"+animatedID+">", "alice")
	m["reactions"] = []map[string]any{{"emoji": map[string]any{"id": animatedID, "name": "d"}}}
	raw, _ := json.Marshal(m)
	jobs := CollectJobs(raw)
	require.Len(t, jobs, 1)
	assert.True(t, jobs[0].Animated)
}

// --- discovery: stickers ------------------------------------------------------------------------

func TestStickerItemsBecomeJobs(t *testing.T) {
	m := testutil.Message(1, "100", "", "alice")
	m["sticker_items"] = []map[string]any{{"id": lottieID, "name": "Wave", "format_type": 3}}
	raw, _ := json.Marshal(m)
	jobs := CollectJobs(raw)
	require.Len(t, jobs, 1)
	assert.Equal(t, StickerJob(lottieID, "Wave", 3), jobs[0])
}

func TestTheLegacyStickersArrayIsReadTooAndDeduped(t *testing.T) {
	m := testutil.Message(1, "100", "", "alice")
	m["sticker_items"] = []map[string]any{{"id": lottieID, "name": "Wave", "format_type": 3}}
	m["stickers"] = []map[string]any{{"id": lottieID, "name": "Wave", "format_type": 3}, {"id": pngStickerID, "name": "x", "format_type": 1}}
	raw, _ := json.Marshal(m)
	assert.Len(t, CollectJobs(raw), 2)
}

func TestAnEmoteAndAStickerAreSeparateJobs(t *testing.T) {
	m := testutil.Message(1, "100", "<:a:"+lottieID+">", "alice")
	m["sticker_items"] = []map[string]any{{"id": lottieID, "name": "Wave", "format_type": 3}}
	raw, _ := json.Marshal(m)
	assert.Len(t, CollectJobs(raw), 2, "the key is (kind, id), not id alone")
}

// --- URL candidate tables ---------------------------------------------------------------------

func TestStaticEmoteAsksOnlyForPNG(t *testing.T) {
	assert.Equal(t, []Candidate{{".png", emoteURL(staticID, "png", "")}}, EmoteCandidates(staticID, false))
}

func TestAnimatedEmoteTriesGIFThenWebPThenPNG(t *testing.T) {
	c := EmoteCandidates(animatedID, true)
	require.Len(t, c, 3)
	assert.Equal(t, []string{".gif", ".webp", ".png"}, []string{c[0].Ext, c[1].Ext, c[2].Ext})
	assert.Contains(t, c[1].URL, "?animated=true", "the animated WebP asks for animation")
}

func TestPNGAndAPNGStickersShareOneURL(t *testing.T) {
	for _, ft := range []int{StickerPNG, StickerAPNG} {
		assert.Equal(t, []Candidate{{".png", StickerCDN + "/" + pngStickerID + ".png"}}, StickerCandidates(pngStickerID, ft))
	}
}

func TestLottieStickerIsJSONFromTheCDN(t *testing.T) {
	assert.Equal(t, []Candidate{{".json", StickerCDN + "/" + lottieID + ".json"}}, StickerCandidates(lottieID, StickerLottie))
}

func TestGIFStickerPrefersTheMediaHost(t *testing.T) {
	c := StickerCandidates(gifStickerID, StickerGIF)
	require.Len(t, c, 3)
	assert.Equal(t, StickerMedia+"/"+gifStickerID+".gif?size=320", c[0].URL)
	assert.Equal(t, StickerCDN+"/"+gifStickerID+".gif", c[2].URL)
}

func TestAnUnknownStickerFormatHasNoCandidates(t *testing.T) {
	assert.Empty(t, StickerCandidates(lottieID, 99))
	assert.Empty(t, StickerCandidates(lottieID, 0))
}

// --- fetching: the fallback chain --------------------------------------------------------------

func TestAnimatedEmotePrefersGIF(t *testing.T) {
	f := newFetcher(map[string]any{emoteURL(animatedID, "gif", ""): gif})
	res := fetch(EmoteJob(animatedID, "dance", true), t.TempDir(), f)
	assert.Equal(t, StatusOK, res.Status)
	assert.True(t, strings.HasSuffix(res.Path, "dance_"+animatedID+".gif"))
	assert.Len(t, f.Calls(), 1)
}

func TestAnimatedEmotePrefersWebPOverPNG(t *testing.T) {
	// The critical one: a served PNG would look fine and be a single frame.
	pngURL := emoteURL(animatedID, "png", "")
	f := newFetcher(map[string]any{
		emoteURL(animatedID, "gif", ""):                415,
		emoteURL(animatedID, "webp", "?animated=true"): webp,
		pngURL: png, // present, and must not be reached
	})
	res := fetch(EmoteJob(animatedID, "dance", true), t.TempDir(), f)
	assert.Equal(t, StatusOK, res.Status)
	assert.True(t, strings.HasSuffix(res.Path, ".webp"))
	assert.NotContains(t, f.Calls(), pngURL, "PNG was reached despite an animated WebP being available")
}

func TestAnimatedEmoteFallsBackToPNGLast(t *testing.T) {
	f := newFetcher(map[string]any{
		emoteURL(animatedID, "gif", ""):                415,
		emoteURL(animatedID, "webp", "?animated=true"): 404,
		emoteURL(animatedID, "png", ""):                png,
	})
	res := fetch(EmoteJob(animatedID, "d", true), t.TempDir(), f)
	assert.Equal(t, StatusOK, res.Status)
	assert.True(t, strings.HasSuffix(res.Path, ".png"))
}

func TestEveryCandidateRefusedIsUnavailableNotFailed(t *testing.T) {
	// A deleted emote answers the same forever, so it must not fail the run.
	dir := t.TempDir()
	res := fetch(EmoteJob(staticID, "gone", false), dir, newFetcher(nil))
	assert.Equal(t, StatusUnavailable, res.Status)
	assert.Empty(t, res.Path)
	assert.Contains(t, res.Detail, "404 for .png")
	entries, _ := os.ReadDir(dir)
	assert.Empty(t, entries)
}

func TestATransportErrorStopsTheChain(t *testing.T) {
	// A 5xx says nothing about which formats exist; carrying on would store a WebP.
	webpURL := emoteURL(animatedID, "webp", "?animated=true")
	f := newFetcher(map[string]any{emoteURL(animatedID, "gif", ""): errors.New("connect: boom"), webpURL: webp})
	res := fetch(EmoteJob(animatedID, "d", true), t.TempDir(), f)
	assert.Equal(t, StatusFailed, res.Status)
	assert.Contains(t, res.Detail, "boom")
	assert.NotContains(t, f.Calls(), webpURL, "a transport error was mistaken for a missing format")

	f = newFetcher(map[string]any{emoteURL(animatedID, "gif", ""): 503, webpURL: webp})
	res = fetch(EmoteJob(animatedID, "d", true), t.TempDir(), f)
	assert.Equal(t, StatusFailed, res.Status)
}

func TestAnAPNGStickerIsNeverProbedAsLottie(t *testing.T) {
	jsonURL := StickerCDN + "/" + pngStickerID + ".json"
	pngURL := StickerCDN + "/" + pngStickerID + ".png"
	f := newFetcher(map[string]any{pngURL: png, jsonURL: lottie})
	res := fetch(StickerJob(pngStickerID, "Snuggle", 2), t.TempDir(), f)
	assert.Equal(t, StatusOK, res.Status)
	assert.Equal(t, []string{pngURL}, f.Calls())
	assert.True(t, strings.HasSuffix(res.Path, ".png"))
}

func TestLottieStickerIsSavedAsRawJSON(t *testing.T) {
	dir := t.TempDir()
	f := newFetcher(map[string]any{StickerCDN + "/" + lottieID + ".json": lottie})
	res := fetch(StickerJob(lottieID, "Wave", 3), dir, f)
	assert.Equal(t, StatusOK, res.Status)
	assert.Equal(t, filepath.Join(dir, "Wave_"+lottieID+".json"), res.Path)
	stored, _ := os.ReadFile(res.Path)
	assert.Equal(t, lottie, stored, "byte-identical: nothing decodes or re-renders it")
}

func TestGIFStickerFallsBackToTheCDN(t *testing.T) {
	cdnURL := StickerCDN + "/" + gifStickerID + ".gif"
	f := newFetcher(map[string]any{cdnURL: gif})
	res := fetch(StickerJob(gifStickerID, "cat", 4), t.TempDir(), f)
	assert.Equal(t, StatusOK, res.Status)
	calls := f.Calls()
	assert.Len(t, calls, 3)
	assert.Equal(t, cdnURL, calls[2])
}

func TestUnknownStickerFormatIsReportedNotGuessed(t *testing.T) {
	f := newFetcher(nil)
	res := fetch(StickerJob(lottieID, "odd", 99), t.TempDir(), f)
	assert.Equal(t, StatusUnknownFormat, res.Status)
	assert.Contains(t, res.Detail, "99")
	assert.Empty(t, f.Calls(), "a URL was guessed for an unknown format")
}

func TestAnOversizedAssetFails(t *testing.T) {
	f := newFetcher(map[string]any{emoteURL(staticID, "png", ""): png})
	res := DownloadAsset(context.Background(), EmoteJob(staticID, "a", false), t.TempDir(), Settings{MaxBytes: 3}, f)
	assert.Equal(t, StatusFailed, res.Status)
}

// --- naming -------------------------------------------------------------------------------------

func TestSanitiseName(t *testing.T) {
	cases := map[string]string{
		"pepeHm":                  "pepeHm",
		"Furry Snow Leopard Hmmm": "Furry Snow Leopard Hmmm",
		"splurge #mychannel":      "splurge _mychannel",
		"a/b":                     "a_b", "a\\b": "a_b", "a?b": "a_b", "a:b": "a_b", "a<b": "a_b", "a>b": "a_b",
		"a|b": "a_b", "a*b": "a_b", `a"b`: "a_b", "a\tb": "a_b", "a\nb": "a_b", "a\x00b": "a_b",
		"///":                          "___", // one for one, never squeezed
		"Alright...":                   "Alright...",
		"ハローワールド":                      "ハローワールド",
		"café":                         "café",
		"":                             "",
		"x" + string(rune(0x9F)) + "y": "x_y",      // C1 control
		"x\u00a0y":                     "x\u00a0y", // no-break space is not a control
	}
	for raw, expected := range cases {
		assert.Equal(t, expected, SanitiseName(raw), "%q", raw)
	}
}

func TestTrailingSpaceHandlingIsPlatformSpecific(t *testing.T) {
	// Preserved on unix for parity with the reference; Windows replaces them one for one.
	assert.Equal(t, fsutil.PlatformSafeName("trailing "), SanitiseName("trailing "))
	assert.Equal(t, "trailing_", fsutil.TrimTrailingForWindows("trailing "))
	assert.Equal(t, "Alright___", fsutil.TrimTrailingForWindows("Alright..."))
	assert.Equal(t, "a. b", fsutil.TrimTrailingForWindows("a. b"))
}

func TestALongNameIsNeverTruncated(t *testing.T) {
	assert.Len(t, SanitiseName(strings.Repeat("x", 200)), 200)
}

func TestFilenameMatchesTheReferenceShape(t *testing.T) {
	assert.Equal(t, "pepeHm_"+staticID+".png", AssetFilename(EmoteJob(staticID, "pepeHm", false), ".png"))
	assert.Equal(t, "_"+staticID+".png", AssetFilename(EmoteJob(staticID, "", false), ".png"), "an unnamed asset still gets a filename")
}

func TestNamesThatSanitiseAlikeStillGetTwoFiles(t *testing.T) {
	first := AssetFilename(EmoteJob("111111111111111111", "a/b", false), ".png")
	second := AssetFilename(EmoteJob("222222222222222222", "a:b", false), ".png")
	assert.NotEqual(t, first, second)
}

// --- the skip check ---------------------------------------------------------------------------

func plant(t *testing.T, dir, name string, payload []byte) {
	t.Helper()
	require.NoError(t, os.MkdirAll(dir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), payload, 0o644))
}

func TestAnExistingFileIsNotReRequested(t *testing.T) {
	dir := t.TempDir()
	plant(t, filepath.Join(dir, "emotes"), "flushedbread_"+staticID+".png", png)
	f := newFetcher(map[string]any{emoteURL(staticID, "png", ""): png})
	pool := runPool(t, []Job{EmoteJob(staticID, "flushedbread", false)}, dir, f, 0)
	assert.Equal(t, 1, pool.Counts[StatusExists])
	assert.Empty(t, f.Calls())
}

func TestAWebPFromLastRunStopsTheGIFBeingReRequested(t *testing.T) {
	// Keying on the id is what makes this work without knowing which formats were tried.
	dir := t.TempDir()
	plant(t, filepath.Join(dir, "emotes"), "dance_"+animatedID+".webp", webp)
	f := newFetcher(map[string]any{emoteURL(animatedID, "gif", ""): gif})
	pool := runPool(t, []Job{EmoteJob(animatedID, "dance", true)}, dir, f, 0)
	assert.Equal(t, 1, pool.Counts[StatusExists])
	assert.Empty(t, f.Calls())
}

func TestTheSkipCheckKeysOnTheIDNotTheName(t *testing.T) {
	// A renamed emote must not download a second time under its new name.
	dir := t.TempDir()
	plant(t, filepath.Join(dir, "emotes"), "oldname_"+staticID+".png", png)
	f := newFetcher(map[string]any{emoteURL(staticID, "png", ""): png})
	pool := runPool(t, []Job{EmoteJob(staticID, "newname", false)}, dir, f, 0)
	assert.Equal(t, 1, pool.Counts[StatusExists])
	assert.Empty(t, f.Calls())
	_, err := os.Stat(filepath.Join(dir, "emotes", "newname_"+staticID+".png"))
	assert.True(t, os.IsNotExist(err))
}

func TestAnEmoteNamedWithAnUnderscoreStillResolves(t *testing.T) {
	// Only the last segment is the id.
	dir := t.TempDir()
	plant(t, filepath.Join(dir, "emotes"), "foo_123_"+staticID+".png", png)
	f := newFetcher(map[string]any{emoteURL(staticID, "png", ""): png})
	pool := runPool(t, []Job{EmoteJob(staticID, "foo_123", false)}, dir, f, 0)
	assert.Equal(t, 1, pool.Counts[StatusExists])
	assert.Empty(t, f.Calls())
}

func TestASecondRunDownloadsNothing(t *testing.T) {
	dir := t.TempDir()
	jobs := []Job{EmoteJob(staticID, "a", false), StickerJob(lottieID, "Wave", 3)}
	f := newFetcher(map[string]any{emoteURL(staticID, "png", ""): png, StickerCDN + "/" + lottieID + ".json": lottie})
	first := runPool(t, jobs, dir, f, 0)
	f.Reset()
	second := runPool(t, jobs, dir, f, 0)
	assert.Equal(t, 2, first.Counts[StatusOK])
	assert.Equal(t, 2, second.Counts[StatusExists])
	assert.Empty(t, f.Calls())
}

func TestStagingFilesAndDotfilesAreNotStoredAssets(t *testing.T) {
	dir := t.TempDir()
	plant(t, filepath.Join(dir, "emotes"), "a_"+staticID+".png.4242.part", []byte("torso"))
	plant(t, filepath.Join(dir, "emotes"), ".DS_Store", []byte("junk"))
	f := newFetcher(map[string]any{emoteURL(staticID, "png", ""): png})
	pool := runPool(t, []Job{EmoteJob(staticID, "a", false)}, dir, f, 0)
	assert.Equal(t, 1, pool.Counts[StatusOK], "a .part was mistaken for a finished file")
	assert.Len(t, f.Calls(), 1)
}

func TestAnAbsentDirectoryHoldsNothing(t *testing.T) {
	_, ok := NewAssetDirectory("/nonexistent/nowhere").Holds("123")
	assert.False(t, ok)
}

func TestAFailedWriteLeavesNeitherAPartialNorAFinalName(t *testing.T) {
	// A directory in the way of the final name makes the rename fail.
	dir := t.TempDir()
	destination := filepath.Join(dir, "a_"+staticID+".png")
	require.NoError(t, os.Mkdir(destination, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(destination, "occupied"), []byte("x"), 0o644))
	err := WriteBytes(png, destination)
	require.Error(t, err)
	entries, _ := os.ReadDir(dir)
	assert.Len(t, entries, 1, "the staging file was left behind")
}

func TestWriteBytesGoesThroughAStagingFile(t *testing.T) {
	dir := t.TempDir()
	destination := filepath.Join(dir, "sub", "a_"+staticID+".png")
	require.NoError(t, WriteBytes(png, destination))
	stored, _ := os.ReadFile(destination)
	assert.Equal(t, png, stored)
	entries, _ := os.ReadDir(filepath.Dir(destination))
	assert.Len(t, entries, 1, "no .part remains")
}

// --- in-process dedup ---------------------------------------------------------------------------

func TestTheSameEmoteAcrossManyMessagesIsFetchedOnce(t *testing.T) {
	f := newFetcher(map[string]any{emoteURL(staticID, "png", ""): png})
	dir := t.TempDir()
	pool := NewPool(filepath.Join(dir, "emotes"), filepath.Join(dir, "stickers"), DefaultSettings(), 0, 0, f)
	defer pool.Close()
	for range 500 {
		pool.Submit([]Job{EmoteJob(staticID, "a", false)})
	}
	pool.Finish(nil)
	assert.Len(t, f.Calls(), 1)
	assert.Equal(t, 1, pool.Submitted)
	assert.Equal(t, 499, pool.Repeats)
	assert.Equal(t, 1, pool.Counts[StatusOK])
	total := 0
	for _, n := range pool.Counts {
		total += n
	}
	assert.Equal(t, 1, total, "a repeat is not tallied")
}

func TestAnEmoteAndAStickerSharingAnIDAreBothFetched(t *testing.T) {
	f := newFetcher(map[string]any{emoteURL(lottieID, "png", ""): png, StickerCDN + "/" + lottieID + ".png": png})
	pool := runPool(t, []Job{EmoteJob(lottieID, "a", false), StickerJob(lottieID, "b", 1)}, t.TempDir(), f, 0)
	assert.Equal(t, 2, pool.Counts[StatusOK])
	assert.Len(t, f.Calls(), 2)
}

func TestMergeJobsKeepsAnimatedEvidence(t *testing.T) {
	merged := MergeJobs([]Job{EmoteJob(animatedID, "d", true), EmoteJob(animatedID, "d", false)}, nil)
	assert.True(t, merged[Key{KindEmote, animatedID}].Animated)
	merged = MergeJobs([]Job{EmoteJob(animatedID, "d", false), EmoteJob(animatedID, "d", true)}, nil)
	assert.True(t, merged[Key{KindEmote, animatedID}].Animated)
}

// --- pool mechanics ---------------------------------------------------------------------------

func TestNothingIsCreatedWhenNothingIsSubmitted(t *testing.T) {
	dir := t.TempDir()
	pool := NewPool(filepath.Join(dir, "emotes"), filepath.Join(dir, "stickers"), DefaultSettings(), 0, 0, newFetcher(nil))
	pool.Close()
	entries, _ := os.ReadDir(dir)
	assert.Empty(t, entries)
}

type trackingFetcher struct {
	mu        sync.Mutex
	now, high int
}

func (f *trackingFetcher) Fetch(context.Context, string, int64) ([]byte, int, error) {
	f.mu.Lock()
	f.now++
	f.high = max(f.high, f.now)
	f.mu.Unlock()
	time.Sleep(10 * time.Millisecond)
	f.mu.Lock()
	f.now--
	f.mu.Unlock()
	return png, 0, nil
}

func TestInflightDownloadsAreBounded(t *testing.T) {
	f := &trackingFetcher{}
	var jobs []Job
	for n := range 12 {
		jobs = append(jobs, EmoteJob(fmt.Sprintf("%d", 1000000000000000000+n), "e", false))
	}
	pool := runPool(t, jobs, t.TempDir(), f, 2)
	assert.LessOrEqual(t, f.high, 2)
	assert.Equal(t, 12, pool.Counts[StatusOK])
}

func TestALargeSubmitWithoutDrainingDoesNotDeadlock(t *testing.T) {
	// More jobs than slots, handed over in one call, must complete.
	f := &trackingFetcher{}
	var jobs []Job
	for n := range 300 {
		jobs = append(jobs, EmoteJob(fmt.Sprintf("%d", 1000000000000000000+n), "e", false))
	}
	done := make(chan *Pool)
	go func() { done <- runPool(t, jobs, t.TempDir(), f, 8) }()
	select {
	case pool := <-done:
		assert.Equal(t, 300, pool.Counts[StatusOK])
	case <-time.After(20 * time.Second):
		t.Fatal("pool deadlocked")
	}
}

func TestAFailureIsRecordedNotRaised(t *testing.T) {
	dir := t.TempDir()
	f := newFetcher(map[string]any{emoteURL(staticID, "png", ""): errors.New("boom")})
	pool := runPool(t, []Job{EmoteJob(staticID, "a", false)}, dir, f, 0)
	assert.Equal(t, 1, pool.Counts[StatusFailed])
	raw, err := os.ReadFile(filepath.Join(dir, "emotes.failed.jsonl"))
	require.NoError(t, err)
	var recorded map[string]any
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(string(raw))), &recorded))
	assert.Equal(t, staticID, recorded["asset_id"])
	assert.Equal(t, "emote", recorded["kind"])
	assert.Contains(t, recorded, "error")
	assert.Contains(t, recorded, "format_type")
}

func TestFailuresAreFiledPerKind(t *testing.T) {
	dir := t.TempDir()
	f := newFetcher(map[string]any{emoteURL(staticID, "png", ""): errors.New("boom"), StickerCDN + "/" + pngStickerID + ".png": errors.New("boom")})
	runPool(t, []Job{EmoteJob(staticID, "a", false), StickerJob(pngStickerID, "b", 1)}, dir, f, 0)
	_, err := os.Stat(filepath.Join(dir, "emotes.failed.jsonl"))
	assert.NoError(t, err)
	_, err = os.Stat(filepath.Join(dir, "stickers.failed.jsonl"))
	assert.NoError(t, err)
}

func TestNoRescueFileIsEverWritten(t *testing.T) {
	dir := t.TempDir()
	f := newFetcher(map[string]any{emoteURL(staticID, "png", ""): png})
	runPool(t, []Job{EmoteJob(staticID, "a", false)}, dir, f, 0)
	matches, _ := filepath.Glob(filepath.Join(dir, "*.rescue.jsonl"))
	assert.Empty(t, matches)
}

func TestSummarise(t *testing.T) {
	counts := map[Status]int{}
	for _, s := range AllStatuses {
		counts[s] = 1
	}
	rendered := Summarise(counts)
	for _, s := range AllStatuses {
		assert.Contains(t, rendered, string(s))
	}
	assert.Equal(t, "nothing to do", Summarise(nil))
	assert.Equal(t, "ok=2, failed=1", Summarise(map[Status]int{StatusFailed: 1, StatusOK: 2}))
}

// --- the log scan -----------------------------------------------------------------------------

func TestScanLogForAssetsMergesAcrossTheWholeLog(t *testing.T) {
	jobs, err := ScanLogForAssets(filepath.Join("..", "..", "testdata", "logs", "sample.jsonl.zst"), nil)
	require.NoError(t, err)
	// The fixture carries forsenScoots inline and as a reaction, pepeD animated inline, and
	// the Wave sticker.
	byKey := map[Key]Job{}
	for _, j := range jobs {
		byKey[j.Key()] = j
	}
	assert.Len(t, jobs, 3)
	assert.False(t, byKey[Key{KindEmote, "1053336389900582952"}].Animated)
	assert.True(t, byKey[Key{KindEmote, "400000000000000001"}].Animated)
	assert.Equal(t, 3, byKey[Key{KindSticker, "749054660769218631"}].FormatType)
}

// --- the real fetcher, against a local server -------------------------------------------------

func TestHTTPFetcherReadsAbsentFormatsAsAnAnswer(t *testing.T) {
	for _, code := range []int{404, 415} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(code) }))
		body, status, err := NewHTTPFetcher(2).Fetch(context.Background(), srv.URL+"/y.png", 1000)
		srv.Close()
		require.NoError(t, err)
		assert.Nil(t, body)
		assert.Equal(t, code, status)
	}
}

func TestHTTPFetcherReturnsTheBodyAndFailsOnServerErrorsAndSize(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok.png":
			w.Write(png)
		case "/big.png":
			w.Write(make([]byte, 5000))
		default:
			w.WriteHeader(500)
		}
	}))
	defer srv.Close()
	f := NewHTTPFetcher(2)
	body, status, err := f.Fetch(context.Background(), srv.URL+"/ok.png", 1000)
	require.NoError(t, err)
	assert.Equal(t, 0, status)
	assert.Equal(t, png, body)

	_, _, err = f.Fetch(context.Background(), srv.URL+"/boom.png", 1000)
	assert.Error(t, err)
	_, _, err = f.Fetch(context.Background(), srv.URL+"/big.png", 1000)
	assert.ErrorIs(t, err, ErrTooLarge)
}
