// Package retrieve runs `dmr retrieve`: work out which channels a guild, channel or DM
// resolves to (threads included), walk each one, and stream what arrives into a log.
package retrieve

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/forPelevin/gomoji"

	"github.com/12932/discord_message_retriever/internal/discord"
	"github.com/12932/discord_message_retriever/internal/exclude"
	"github.com/12932/discord_message_retriever/internal/logfile"
	"github.com/12932/discord_message_retriever/internal/snowflake"
	"github.com/12932/discord_message_retriever/internal/ui"
)

// DefaultLogDir is where logs land rather than scattering across the working directory.
// Relative, so it follows wherever the tool is run from.
const DefaultLogDir = "logs"

// MaxFilenameBytes is the cap most filesystems put on a single name.
const MaxFilenameBytes = 255

// illegalChars cannot appear in a filename on at least one supported platform.
const illegalChars = "<>:\"/\\|?*〡·"

// Sanitise strips emoji and path-hostile characters from a name destined for a filename.
// Emoji are removed by Unicode's own data rather than a codepoint range, so CJK names
// survive intact and whole sequences (ZWJ families, flags, keycaps) leave no orphans.
func Sanitise(text string) string {
	text = gomoji.RemoveEmojis(text)
	return strings.Map(func(r rune) rune {
		if strings.ContainsRune(illegalChars, r) {
			return -1
		}
		return r
	}, text)
}

// TruncateToBytes trims text to at most limit UTF-8 bytes without splitting a character.
func TruncateToBytes(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	if limit < 0 {
		limit = 0
	}
	cut := limit
	for cut > 0 && !isRuneStart(text[cut]) {
		cut--
	}
	return text[:cut]
}

func isRuneStart(b byte) bool { return b&0xC0 != 0x80 }

// LogFilename builds an output path that is guaranteed to fit the filesystem's name limit.
//
// Guild names are user-controlled and can be long enough to blow past 255 bytes, which makes
// the open fail and throws away the entire run. The name is the only part that can safely be
// shortened, so it absorbs the truncation. An empty dir means the working directory.
func LogFilename(prefix, id, name, extension, dir string, now time.Time) string {
	stamp := now.UTC().Format("2006-01-02_15_04_05")
	head := fmt.Sprintf("%s_%s_", prefix, id)
	tail := fmt.Sprintf("_%s.%s", stamp, extension)
	budget := MaxFilenameBytes - len(head) - len(tail)
	file := head + TruncateToBytes(Sanitise(name), budget) + tail
	if dir == "" {
		return file
	}
	return filepath.Join(dir, file)
}

// Extension is the log extension for the chosen compression.
func Extension(compress bool) string {
	if compress {
		return "jsonl.zst"
	}
	return "jsonl"
}

// Pipeline receives each message as it lands in the log. Attachments and emotes implement
// it; the walk calls Submit per message and Drain after each page so tallies keep moving
// through stretches of messages that carry nothing.
type Pipeline interface {
	Submit(m discord.Message)
	Drain()
}

// barReporter is implemented by pipelines that can write status into the walk's bar. A bar has
// one text slot, so only the first pipeline in Options.Pipelines gets to write it - callers
// put the attachment pool first, since it is the one racing expiring URLs.
type barReporter interface {
	ReportTo(bar *ui.Bar, advance, text bool)
}

// Options configures a run.
type Options struct {
	ID        string // guild, channel or DM id, already validated as digits
	Kind      string // "guild", "channel" or "dm"
	After     *snowflake.ID
	OutputDir string
	Compress  bool
	Exclude   *exclude.Filter
	Pipelines []Pipeline
	Progress  *ui.Progress
	Now       func() time.Time
}

// Result is what happened, for the caller to report and turn into an exit code.
type Result struct {
	LogPath        string
	Written        bool
	ChannelCount   int
	Truncated      []string
	ThreadFailures []string
	Interrupted    bool
	WriterErr      error
}

// ErrListingFailed is returned when a guild's channels cannot be listed. A failed listing is
// not an empty guild, so the run stops rather than writing nothing and claiming success.
var ErrListingFailed = errors.New("could not list channels")

// Run performs the retrieval. It returns an error only for failures that stop the run before
// any walk begins; everything after that is reported in the Result.
func Run(ctx context.Context, client *discord.Client, opts Options) (Result, error) {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Progress == nil {
		opts.Progress = &ui.Progress{}
	}
	var result Result

	if opts.After != nil {
		slog.Info(fmt.Sprintf("Fetching only messages posted after %s UTC", opts.After.Time().Format("2006-01-02 15:04:05")))
	}

	name, channelIDs, threadFailures, err := resolveTargets(ctx, client, opts)
	if err != nil {
		return result, err
	}
	result.ThreadFailures = threadFailures
	result.ChannelCount = len(channelIDs)

	result.LogPath = LogFilename("discord_log", opts.ID, name, Extension(opts.Compress), opts.OutputDir, opts.Now())
	writer := logfile.NewWriter(result.LogPath)
	if len(channelIDs) > 1 {
		slog.Info(fmt.Sprintf("Writing all channels to %s (per-channel order, not merged)", result.LogPath))
	}

	for _, channelID := range channelIDs {
		if ctx.Err() != nil {
			result.Interrupted = true
			break
		}
		complete, interrupted := fetchChannel(ctx, client, writer, channelID, opts)
		if interrupted {
			result.Interrupted = true
			break
		}
		if !complete {
			result.Truncated = append(result.Truncated, channelID)
		}
	}

	result.Written = writer.Opened()
	if err := writer.Close(); err != nil && result.WriterErr == nil {
		result.WriterErr = err
	}
	if writer.Err() != nil {
		result.WriterErr = writer.Err()
	}
	if result.Interrupted {
		slog.Info("Exiting because of CTRL-C - buffered messages have been flushed")
	}
	return result, nil
}

// resolveTargets turns the id and kind into a log name and the channel ids to walk.
func resolveTargets(ctx context.Context, client *discord.Client, opts Options) (string, []string, []string, error) {
	switch opts.Kind {
	case "guild":
		guildName := client.GetGuildName(ctx, opts.ID)
		channels, err := client.GetGuildChannels(ctx, opts.ID)
		if err != nil {
			return "", nil, nil, fmt.Errorf("%w for guild %s: %v. A failed listing is not an empty guild, so this run stops rather than writing nothing and claiming success", ErrListingFailed, opts.ID, err)
		}
		// Drop excluded channels before anything is fetched: their threads are never listed
		// and their messages never walked. Name patterns are resolved to ids here, against
		// the listing, so the thread filter below is a pure id check.
		excluded, matched := opts.Exclude.Resolve(channels)
		exclude.Report(matched, excluded)
		kept := channels[:0:0]
		for _, raw := range channels {
			var probe struct {
				ID string `json:"id"`
			}
			_ = json.Unmarshal(raw, &probe)
			if !excluded[probe.ID] {
				kept = append(kept, raw)
			}
		}
		channelIDs := discord.MessageChannelIDs(kept)
		slog.Info("Listing threads (active plus archived, one request per channel)...")
		threads, failures := client.CollectThreads(ctx, opts.ID, kept, "")
		// A thread under an excluded parent is dropped too, and the guild-wide active
		// listing can surface such a thread even though its parent was never passed in.
		threads, _ = exclude.FilterThreads(threads, excluded)
		if len(threads) > 0 {
			slog.Info(fmt.Sprintf("Found %d thread(s) to archive", len(threads)))
		}
		for _, t := range threads {
			channelIDs = append(channelIDs, t.ID)
		}
		return guildName, channelIDs, failures, nil

	case "channel", "dm":
		raw := client.GetChannel(ctx, opts.ID)
		desc := client.DescribeChannelObject(raw)
		var obj struct {
			Type *int `json:"type"`
		}
		_ = json.Unmarshal(raw, &obj)
		channelType := -1
		if obj.Type != nil {
			channelType = *obj.Type
		}
		name := desc.Name
		if desc.IsDM {
			name += "DM"
		}
		var channelIDs []string
		// Forum and media channels hold no messages themselves - only their threads do.
		if !(discord.ThreadParentTypes[channelType] && !discord.MessageChannelTypes[channelType]) {
			channelIDs = []string{opts.ID}
		}
		var failures []string
		if !desc.IsDM && discord.ThreadParentTypes[channelType] {
			var threads []discord.ThreadSummary
			threads, failures = client.CollectThreads(ctx, desc.GuildID, []json.RawMessage{raw}, opts.ID)
			if len(threads) > 0 {
				slog.Info(fmt.Sprintf("Found %d thread(s) to archive", len(threads)))
			}
			for _, t := range threads {
				channelIDs = append(channelIDs, t.ID)
			}
		}
		return name, channelIDs, failures, nil
	}
	return "", nil, nil, fmt.Errorf("invalid id type %q (must be guild, channel, or dm)", opts.Kind)
}

// fetchChannel retrieves one channel. complete is false when the output for this channel is
// truncated; interrupted is true when the context was cancelled mid-walk.
func fetchChannel(ctx context.Context, client *discord.Client, writer *logfile.Writer, channelID string, opts Options) (complete, interrupted bool) {
	firstID, ok, err := client.GetFirstMessageID(ctx, channelID, opts.After)
	if err != nil {
		if ctx.Err() != nil {
			return false, true
		}
		slog.Error(fmt.Sprintf("Could not start channel %s: %v", channelID, err))
		return false, false
	}
	if !ok {
		slog.Warn(fmt.Sprintf("Couldn't get first message of channel %s. (Our current roles likely don't allow access to it)", channelID))
		return true, false
	}

	// One request for name, DM-ness and guild id together, rather than three.
	desc := client.DescribeChannel(ctx, channelID)
	var total int64
	if desc.IsDM || desc.GuildID != "" {
		var minID snowflake.ID
		hasMin := opts.After != nil
		if hasMin {
			minID = *opts.After
		}
		if n, ok := client.GetMessageCount(ctx, channelID, desc.IsDM, desc.GuildID, minID, hasMin); ok {
			total = int64(n)
		}
	}
	// The search endpoint needs permissions that plain message listing does not, so an
	// unavailable count is normal. It drives the progress bar and nothing else.
	if total == 0 {
		slog.Info(fmt.Sprintf("Message count unavailable for #%s (search may be restricted); progress will be unbounded", desc.Name))
	}
	bar := opts.Progress.Bar(total, "#"+desc.Name)
	defer bar.Done()
	for i, p := range opts.Pipelines {
		if r, ok := p.(barReporter); ok {
			r.ReportTo(bar, false, i == 0)
			defer r.ReportTo(nil, false, true)
		}
	}

	processed := 0
	err = client.IterMessagePages(ctx, channelID, firstID, nil, func(page []discord.Message) error {
		processed += len(page)
		bar.Add(len(page))
		for _, m := range page {
			// Written first, submitted second: anything whose attachment we start fetching
			// is guaranteed to already be in the log.
			if err := writer.WriteLine(m.Raw); err != nil {
				return err
			}
			for _, p := range opts.Pipelines {
				p.Submit(m)
			}
		}
		for _, p := range opts.Pipelines {
			p.Drain()
		}
		return nil
	})
	if err != nil {
		if ctx.Err() != nil {
			return false, true
		}
		slog.Error(fmt.Sprintf("Channel %s truncated after %d messages: %v", channelID, processed, err))
		return false, false
	}
	if processed == 0 {
		slog.Info(fmt.Sprintf("No messages found in #%s for the requested range.", desc.Name))
	}
	return true, false
}

// Outputs is the list of artefact paths a Result produced, for ui.ReportOutputs.
func (r Result) Outputs() []string {
	var paths []string
	if r.Written {
		if _, err := os.Stat(r.LogPath); err == nil {
			paths = append(paths, r.LogPath)
		}
	}
	return paths
}
