// Package topup fetches only what has been posted since an existing log was taken.
//
// The log is its own state file: each channel's newest recorded message id becomes the cursor
// for that channel, so there is no sidecar checkpoint that can drift out of sync with what is
// on disk, and re-running is a no-op when nothing is new. Discovery finds channels and threads
// the log has never seen and reads them from their creation. Two small pieces of sidecar state
// - the access backoff and the thread dormancy schedule - keep a large, mostly quiet guild
// from costing two requests per dead channel on every run.
package topup

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/12932/discord_message_retriever/internal/backoff"
	"github.com/12932/discord_message_retriever/internal/discord"
	"github.com/12932/discord_message_retriever/internal/dormancy"
	"github.com/12932/discord_message_retriever/internal/exclude"
	"github.com/12932/discord_message_retriever/internal/logfile"
	"github.com/12932/discord_message_retriever/internal/retrieve"
	"github.com/12932/discord_message_retriever/internal/snowflake"
	"github.com/12932/discord_message_retriever/internal/ui"
)

// MaxLabelWidth caps channel labels in the summary so one enormous name cannot indent every
// other row off the 78-column box.
const MaxLabelWidth = 52

// Statuses a channel fetch can end in.
const (
	StatusOK        = "ok"
	StatusNoAccess  = "no-access"
	StatusTruncated = "truncated"
)

// Deferral reasons.
const (
	ReasonNoAccess = "no-access"
	ReasonDormant  = "dormant"
)

// Target is one channel to top up: the cursor to resume from and, for a target the log
// misses, the summary flag saying why it is absent.
type Target struct {
	AfterID snowflake.ID
	Note    string
}

// Deferral is a target this run did not ask about, and why. The reason lives on the record
// because the summary reports the two kinds separately - a channel we have lost access to and
// a thread that has simply gone quiet are very different news.
type Deferral struct {
	ChannelID   string
	WaitSeconds float64
	HasWait     bool
	Reason      string
}

// ThreadInfo is what discovery learned about one thread: the newest message Discord reports
// for it, when it said.
type ThreadInfo struct {
	LastMessageID  snowflake.ID
	HasLastMessage bool
}

// Discovery is what one discovery pass learned about the guild.
type Discovery struct {
	GuildID  string
	NewIDs   []string
	Failures []string
	// Threads maps every id positively identified as a thread to what the listing said.
	Threads map[string]ThreadInfo
	// Excluded is every id the exclusion filter resolved against the guild listing, plus
	// every thread under an excluded parent, so the caller can drop matching channels
	// already in the log as well as new ones.
	Excluded map[string]bool
}

// PlanEntry is one channel in the order it will be read.
type PlanEntry struct {
	ChannelID string
	AfterID   snowflake.ID
	Note      string
	Name      string
}

// ChannelResult is what one channel's top-up produced.
type ChannelResult struct {
	Name      string
	ChannelID string
	Count     int
	Status    string
	Note      string
}

// ContentAgeSeconds is how long ago the newest message logged for this channel was posted.
// The cursor is a snowflake, so this costs neither a request nor a sidecar.
func ContentAgeSeconds(afterID snowflake.ID, now float64) float64 {
	return now - float64(afterID.Time().UnixNano())/1e9
}

// ChannelLabel is `#name (id)`, trimmed to width by shortening the name and never the id.
func ChannelLabel(name, channelID string, width int) string {
	label := fmt.Sprintf("#%s (%s)", name, channelID)
	if len([]rune(label)) <= width {
		return label
	}
	room := width - len([]rune(fmt.Sprintf("# (%s)", channelID))) - 1
	if room < 1 {
		return label
	}
	runes := []rune(name)
	if len(runes) > room {
		runes = runes[:room]
	}
	return fmt.Sprintf("#%s… (%s)", string(runes), channelID)
}

// ChannelIsIdle is true when the channel object says nothing was posted past our cursor. It
// only ever skips the search call: the channel stays in the plan and the fetch remains the
// ground truth, so a stale verdict costs an estimate, never a message.
func ChannelIsIdle(desc discord.ChannelDescription, afterID snowflake.ID) bool {
	return desc.HasLastMessage && desc.LastMessageID <= afterID
}

// AbsenceNote says why a target absent from the log is absent, as a flag for the summary.
// "Absent from the log" and "created since the log was taken" are different facts, and only
// the second is news: an empty thread from years ago is neither new nor a channel.
func AbsenceNote(channelID string, logHighWater snowflake.ID, threads map[string]ThreadInfo) string {
	noun := "CHANNEL"
	if _, ok := threads[channelID]; ok {
		noun = "THREAD"
	}
	if id, err := snowflake.Parse(channelID); err == nil && id > logHighWater {
		return "NEW " + noun
	}
	return "no messages logged"
}

// PlanOptions tunes PlanTargets.
type PlanOptions struct {
	Backoff        *backoff.AccessBackoff
	Schedule       *dormancy.ThreadSchedule
	Threads        map[string]ThreadInfo
	RecheckAll     bool
	RecheckThreads bool
	Now            func() float64
	Progress       *ui.Progress
}

// PlanTargets resolves each channel's name and estimates how much is new, before fetching
// starts.
//
// The estimate comes from the search endpoint bounded by the cursor the log already gives us.
// Channels whose own object shows nothing past the cursor are not searched at all - the
// search could only answer 0 there. The backoff skips channels that have refused us recently;
// the schedule skips threads that have gone quiet. A skipped target costs nothing and its
// cursor is untouched.
func PlanTargets(ctx context.Context, client *discord.Client, targets map[string]Target, opts PlanOptions) ([]PlanEntry, int, []Deferral) {
	if opts.Now == nil {
		opts.Now = backoff.Now
	}
	if opts.Progress == nil {
		opts.Progress = &ui.Progress{}
	}
	var plan []PlanEntry
	var deferred []Deferral
	estimated := 0

	ids := sortedKeys(targets)

	if opts.Backoff != nil && !opts.RecheckAll {
		now := opts.Now()
		var due []string
		for _, id := range ids {
			if opts.Backoff.Due(id, now) {
				due = append(due, id)
			} else {
				wait, has := opts.Backoff.WaitRemaining(id, now)
				deferred = append(deferred, Deferral{ChannelID: id, WaitSeconds: wait, HasWait: has, Reason: ReasonNoAccess})
			}
		}
		ids = due
		if len(deferred) > 0 {
			slog.Info(fmt.Sprintf("Skipping %d channel(s) that recently refused access; they are re-checked on a widening schedule (--recheck-all overrides)", len(deferred)))
		}
	}

	// Second pre-pass, deliberately before the describe loop: a target dropped here is never
	// described, never enters the plan, and so is never fetched either.
	if opts.Schedule != nil && len(opts.Threads) > 0 && !(opts.RecheckAll || opts.RecheckThreads) {
		now := opts.Now()
		var checking []string
		var dormant []Deferral
		for _, id := range ids {
			info, isThread := opts.Threads[id]
			afterID := targets[id].AfterID
			if !isThread {
				// Ordinary channels always get checked, and so does anything this run could
				// not positively identify as a thread.
				checking = append(checking, id)
				continue
			}
			if info.HasLastMessage && info.LastMessageID > afterID {
				// Discovery already told us, for free, that there is something past the
				// cursor. Revival outranks any schedule.
				checking = append(checking, id)
				continue
			}
			age := ContentAgeSeconds(afterID, now)
			if opts.Schedule.Due(id, age, now) {
				checking = append(checking, id)
			} else {
				wait, has := opts.Schedule.WaitRemaining(id, age, now)
				dormant = append(dormant, Deferral{ChannelID: id, WaitSeconds: wait, HasWait: has, Reason: ReasonDormant})
			}
		}
		ids = checking
		if len(dormant) > 0 {
			slog.Info(fmt.Sprintf("Not checking %d thread(s) with nothing new for a long time; they are on a slower schedule (--recheck-threads overrides)", len(dormant)))
		}
		deferred = append(deferred, dormant...)
	}

	if len(ids) == 0 {
		return plan, estimated, deferred
	}

	slog.Info(fmt.Sprintf("Checking %d channel(s) for anything posted since the log", len(ids)))
	bar := opts.Progress.Bar(int64(len(ids)), "Checking")
	defer bar.Done()

	var unavailable []string
	idleSkipped, searched := 0, 0
	for _, id := range ids {
		if ctx.Err() != nil {
			return plan, estimated, deferred
		}
		target := targets[id]
		desc, probe := client.TryDescribeChannel(ctx, id)
		if probe == discord.ProbeNoAccess {
			// An outright refusal, and the only thing that widens the schedule.
			d := Deferral{ChannelID: id, Reason: ReasonNoAccess}
			if opts.Backoff != nil {
				wait := opts.Backoff.RecordRefusal(id, opts.Now())
				slog.Warn(fmt.Sprintf("No access to channel %s; not asking again for %s", id, backoff.FormatDelay(wait)))
				d.WaitSeconds, d.HasWait = opts.Backoff.WaitRemaining(id, opts.Now())
			} else {
				d.HasWait = true
			}
			deferred = append(deferred, d)
			bar.Add(1)
			continue
		}
		if probe != discord.ProbeOK {
			desc = discord.ChannelDescription{Name: "Unknown Channel"}
		}

		var count int
		haveCount := false
		switch {
		case probe == discord.ProbeOK && !opts.RecheckAll && ChannelIsIdle(desc, target.AfterID):
			// The channel object already answered "nothing past the cursor", so the search
			// could only say 0 - spend nothing asking.
			idleSkipped++
			count, haveCount = 0, true
		case probe == discord.ProbeOK && (desc.IsDM || desc.GuildID != ""):
			// Without a guild there is no search endpoint to ask, so do not invent a URL.
			searched++
			count, haveCount = client.GetMessageCount(ctx, id, desc.IsDM, desc.GuildID, target.AfterID, true)
		}
		if haveCount {
			estimated += count
		} else {
			unavailable = append(unavailable, desc.Name)
		}
		plan = append(plan, PlanEntry{ChannelID: id, AfterID: target.AfterID, Note: target.Note, Name: desc.Name})
		bar.Add(1)
	}

	if idleSkipped > 0 {
		slog.Info(fmt.Sprintf("%d channel(s) had nothing new since the log; the search endpoint was asked about %d (--recheck-all forces all)", idleSkipped, searched))
	}
	if estimated > 0 {
		slog.Info(fmt.Sprintf("About %d new message(s) to fetch", estimated))
	}
	if len(unavailable) > 0 {
		shown := strings.Join(unavailable[:min(3, len(unavailable))], ", ")
		if len(unavailable) > 3 {
			shown += "..."
		}
		slog.Info(fmt.Sprintf("No estimate for %d channel(s) (%s); search may be restricted there, so the total is a lower bound", len(unavailable), shown))
	}
	return plan, estimated, deferred
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, errA := snowflake.Parse(keys[i])
		b, errB := snowflake.Parse(keys[j])
		if errA == nil && errB == nil {
			return a < b
		}
		return keys[i] < keys[j]
	})
	return keys
}

// guildProbeOrder is the channel ids to try for the guild, the ones still answering first.
// Backed-off channels are moved to the back rather than dropped: if every channel in the log
// has gone quiet they are the only way left to learn the guild.
func guildProbeOrder(known []string, bo *backoff.AccessBackoff, now float64) []string {
	if bo == nil {
		return known
	}
	var due, deferred []string
	for _, id := range known {
		if bo.Due(id, now) {
			due = append(due, id)
		} else {
			deferred = append(deferred, id)
		}
	}
	return append(due, deferred...)
}

// DiscoverNewChannels finds channel and thread ids in the guild that the log does not cover.
//
// The guild is inferred from a channel already in the log. A channel that was unreadable when
// the log was taken counts as new too - which is exactly what picks it up again after
// permissions come back. Failures list the listings that could not be completed; "the listing
// failed" and "nothing new exists" must not look alike.
func DiscoverNewChannels(ctx context.Context, client *discord.Client, known []string, bo *backoff.AccessBackoff, filter *exclude.Filter, now float64) Discovery {
	for _, channelID := range guildProbeOrder(known, bo, now) {
		if ctx.Err() != nil {
			break
		}
		raw := client.GetChannel(ctx, channelID)
		var obj struct {
			GuildID *string `json:"guild_id"`
		}
		if raw == nil || json.Unmarshal(raw, &obj) != nil || obj.GuildID == nil || *obj.GuildID == "" {
			continue
		}
		guildID := *obj.GuildID
		client.RememberGuild(channelID, guildID)

		slog.Info("Discovering channels and threads not yet in the log...")
		var failures []string
		channels, err := client.GetGuildChannels(ctx, guildID)
		switch {
		case err == nil:
		case errors.Is(err, discord.ErrAccessDenied):
			// Lost access to the guild itself; its channels will all read as no-access
			// anyway, so this downgrades rather than fails the run.
			slog.Warn(fmt.Sprintf("No access to guild %s's channel listing (%v)", guildID, err))
			channels = nil
		default:
			failures = append(failures, fmt.Sprintf("channel listing for guild %s: %v", guildID, err))
			channels = nil
		}

		// Names resolve to ids here, once, against the listing; every check after this is an
		// id test.
		excluded, matched := filter.Resolve(channels)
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
		candidates := discord.MessageChannelIDs(kept)

		// One archived-thread listing per channel, so the channels already known to refuse
		// us are dropped first - the third place a hidden channel would otherwise cost a
		// rate-limited request on every run.
		listable := kept
		if bo != nil {
			listable = kept[:0:0]
			for _, raw := range kept {
				var probe struct {
					ID string `json:"id"`
				}
				_ = json.Unmarshal(raw, &probe)
				if bo.Due(probe.ID, now) {
					listable = append(listable, raw)
				}
			}
			if len(listable) != len(kept) {
				slog.Info(fmt.Sprintf("Not listing threads for %d channel(s) under access backoff", len(kept)-len(listable)))
			}
		}

		threads, threadFailures := client.CollectThreads(ctx, guildID, listable, "")
		threads, dropped := exclude.FilterThreads(threads, excluded)
		for _, id := range dropped {
			excluded[id] = true
		}
		for _, t := range threads {
			candidates = append(candidates, t.ID)
		}
		failures = append(failures, threadFailures...)

		knownSet := map[string]bool{}
		for _, id := range known {
			knownSet[id] = true
		}
		seen := map[string]bool{}
		var newIDs []string
		for _, id := range candidates {
			if !knownSet[id] && !seen[id] {
				seen[id] = true
				newIDs = append(newIDs, id)
			}
		}
		info := map[string]ThreadInfo{}
		for _, t := range threads {
			if t.IsThread {
				info[t.ID] = ThreadInfo{LastMessageID: t.LastMessageID, HasLastMessage: t.HasLastMessage}
			}
		}
		return Discovery{GuildID: guildID, NewIDs: newIDs, Failures: failures, Threads: info, Excluded: excluded}
	}

	slog.Warn("Could not determine a guild from the log; topping up only what it covers")
	excluded := map[string]bool{}
	if filter != nil {
		for id := range filter.IDs {
			excluded[id] = true
		}
	}
	return Discovery{Threads: map[string]ThreadInfo{}, Excluded: excluded}
}

// TopupChannel queues every message in channelID newer than afterID. A truncated channel has
// NOT been brought up to date, and the caller must say so.
func TopupChannel(ctx context.Context, client *discord.Client, writer *logfile.Writer, channelID string, afterID snowflake.ID, bar *ui.Bar, pipelines []retrieve.Pipeline) (int, string) {
	count := 0
	err := client.IterMessagePages(ctx, channelID, afterID, nil, func(page []discord.Message) error {
		for _, m := range page {
			// Written first, submitted second: anything being fetched is already in the log.
			if err := writer.WriteLine(m.Raw); err != nil {
				return err
			}
			for _, p := range pipelines {
				p.Submit(m)
			}
		}
		count += len(page)
		if bar != nil {
			bar.Add(len(page))
		}
		for _, p := range pipelines {
			p.Drain()
		}
		return nil
	})
	switch {
	case err == nil:
		return count, StatusOK
	case errors.Is(err, discord.ErrAccessDenied):
		slog.Warn(fmt.Sprintf("Skipping channel %s: %v", channelID, err))
		return count, StatusNoAccess
	default:
		slog.Error(fmt.Sprintf("Channel %s stopped early after %d new message(s): %v", channelID, count, err))
		return count, StatusTruncated
	}
}

// SoonestWait is the nearest next-check among deferrals, in seconds, tolerating unknowns.
func SoonestWait(deferrals []Deferral) float64 {
	soonest, found := 0.0, false
	for _, d := range deferrals {
		if d.HasWait && (!found || d.WaitSeconds < soonest) {
			soonest, found = d.WaitSeconds, true
		}
	}
	return soonest
}

// BuildSummary renders the wrap-up, ordered by how much each channel gained.
func BuildSummary(results []ChannelResult, totalNew int, outputPath string, deferred []Deferral, appending bool) []string {
	rule := strings.Repeat("=", 78)
	out := []string{"", rule, "TOP-UP SUMMARY", rule}

	ordered := append([]ChannelResult(nil), results...)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].Count != ordered[j].Count {
			return ordered[i].Count > ordered[j].Count
		}
		return ordered[i].Name < ordered[j].Name
	})
	labelWidth, countWidth := 0, 0
	labels := make([]string, len(ordered))
	counts := make([]string, len(ordered))
	for i, r := range ordered {
		labels[i] = ChannelLabel(r.Name, r.ChannelID, MaxLabelWidth)
		counts[i] = withCommas(r.Count)
		labelWidth = max(labelWidth, len([]rune(labels[i])))
		countWidth = max(countWidth, len(counts[i]))
	}
	for i, r := range ordered {
		var flags []string
		if r.Note != "" {
			flags = append(flags, r.Note)
		}
		if r.Status == StatusTruncated {
			flags = append(flags, "INCOMPLETE - run again")
		}
		if r.Status == StatusNoAccess {
			flags = append(flags, "no access")
		}
		suffix := ""
		if len(flags) > 0 {
			suffix = "   [" + strings.Join(flags, ", ") + "]"
		}
		pad := strings.Repeat(" ", labelWidth-len([]rune(labels[i])))
		out = append(out, fmt.Sprintf("  %s%s  %*s new%s", labels[i], pad, countWidth, counts[i], suffix))
	}

	incomplete, skipped := 0, 0
	for _, r := range results {
		switch r.Status {
		case StatusTruncated:
			incomplete++
		case StatusNoAccess:
			skipped++
		}
	}
	out = append(out, strings.Repeat("-", 78))
	out = append(out, fmt.Sprintf("  %s new message(s) across %d channel(s)", withCommas(totalNew), len(results)))
	if skipped > 0 {
		out = append(out, fmt.Sprintf("  %d channel(s) skipped for lack of access", skipped))
	}
	var noAccess, dormant []Deferral
	for _, d := range deferred {
		if d.Reason == ReasonDormant {
			dormant = append(dormant, d)
		} else {
			noAccess = append(noAccess, d)
		}
	}
	if len(noAccess) > 0 {
		out = append(out, fmt.Sprintf("  %d channel(s) not asked about (no access recently); next check in %s", len(noAccess), backoff.FormatDelay(SoonestWait(noAccess))))
		out = append(out, "    override the schedule with --recheck-all")
	}
	if len(dormant) > 0 {
		out = append(out, fmt.Sprintf("  %s thread(s) not checked (nothing new for a long time); next check in %s", withCommas(len(dormant)), backoff.FormatDelay(SoonestWait(dormant))))
		out = append(out, "    override the schedule with --recheck-threads")
	}
	if incomplete > 0 {
		out = append(out, fmt.Sprintf("  %d channel(s) INCOMPLETE - re-run to finish them", incomplete))
	}
	switch {
	case totalNew > 0:
		out = append(out, "  Written to: "+outputPath)
	case appending:
		out = append(out, "  Nothing new; the log is unchanged")
	default:
		out = append(out, "  Nothing new; no file written")
	}
	out = append(out, rule)
	return out
}

func withCommas(n int) string {
	s := fmt.Sprintf("%d", n)
	if len(s) <= 3 {
		return s
	}
	var b strings.Builder
	for i, digit := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(digit)
	}
	return b.String()
}

// Options configures a top-up run.
type Options struct {
	LogPath        string
	Append         bool
	RecheckAll     bool
	RecheckThreads bool
	DataDir        string
	Exclude        *exclude.Filter
	Pipelines      []retrieve.Pipeline
	Progress       *ui.Progress
	Now            func() float64
	Clock          func() time.Time
}

// Result is what a run produced, for the caller to summarise and turn into an exit code.
type Result struct {
	OutputPath        string
	Appending         bool
	Written           bool
	Results           []ChannelResult
	TotalNew          int
	Deferred          []Deferral
	DiscoveryFailures []string
	Interrupted       bool
	WriterErr         error
}

// Truncated reports whether any channel was left incomplete.
func (r Result) Truncated() bool {
	for _, c := range r.Results {
		if c.Status == StatusTruncated {
			return true
		}
	}
	return false
}

// Summary renders the wrap-up for this result.
func (r Result) Summary() []string {
	return BuildSummary(r.Results, r.TotalNew, r.OutputPath, r.Deferred, r.Appending)
}

// Run performs the top-up. It returns an error only for failures that stop the run before any
// fetch begins (an unusable log); everything after that is in the Result.
func Run(ctx context.Context, client *discord.Client, opts Options) (Result, error) {
	if opts.Now == nil {
		opts.Now = backoff.Now
	}
	if opts.Clock == nil {
		opts.Clock = time.Now
	}
	if opts.Progress == nil {
		opts.Progress = &ui.Progress{}
	}
	if opts.DataDir == "" {
		opts.DataDir = backoff.DefaultDataDir
	}
	result := Result{Appending: opts.Append}

	// What we learned last time about which channels refuse us, and when we last looked at
	// each thread. Both optimisations, never sources of truth.
	bo := backoff.Load(opts.DataDir)
	schedule := dormancy.Load(opts.DataDir)

	// Streamed: only the per-channel high-water marks are kept, not the messages.
	totalLogged, latest, err := logfile.Scan(opts.LogPath)
	if err != nil {
		return result, err
	}
	slog.Info(fmt.Sprintf("Log holds %d messages across %d channel(s)", totalLogged, len(latest)))

	targets := map[string]Target{}
	var known []string
	var highWater snowflake.ID
	for id, after := range latest {
		targets[id] = Target{AfterID: after}
		highWater = max(highWater, after)
	}
	known = sortedKeys(latest)

	discovery := DiscoverNewChannels(ctx, client, known, bo, opts.Exclude, opts.Now())
	result.DiscoveryFailures = discovery.Failures

	// Drop excluded channels that are already in the log, so an excluded channel is skipped
	// whether it is new or long-standing. The literal ids are dropped even when discovery
	// could not read the listing to resolve names.
	excluded := map[string]bool{}
	if opts.Exclude != nil {
		for id := range opts.Exclude.IDs {
			excluded[id] = true
		}
	}
	for id := range discovery.Excluded {
		excluded[id] = true
	}
	if len(excluded) > 0 {
		dropped := 0
		for id := range targets {
			if excluded[id] {
				delete(targets, id)
				dropped++
			}
		}
		if dropped > 0 {
			slog.Info(fmt.Sprintf("Skipping %d excluded channel(s)/thread(s) already in the log", dropped))
		}
	}
	for _, id := range discovery.NewIDs {
		// A channel or thread the log never saw is read from its own creation, which the id
		// itself encodes.
		cid, err := snowflake.Parse(id)
		if err != nil {
			continue
		}
		targets[id] = Target{AfterID: cid - 1, Note: AbsenceNote(id, highWater, discovery.Threads)}
	}
	if len(discovery.NewIDs) > 0 {
		slog.Info(fmt.Sprintf("Found %d channel(s)/thread(s) not present in the log", len(discovery.NewIDs)))
	}
	for _, f := range discovery.Failures {
		slog.Warn("Discovery incomplete: " + f)
	}

	compressed := logfile.IsCompressedFile(opts.LogPath)
	if opts.Append {
		// The default, because the log being its own state file only works if the state
		// actually advances. An interrupted earlier run can leave the final line
		// unterminated; appending straight onto it would glue the first new message to the
		// fragment and lose both.
		result.OutputPath = opts.LogPath
		if err := logfile.EnsureTrailingNewline(opts.LogPath); err != nil {
			return result, fmt.Errorf("could not prepare %s for appending: %w", opts.LogPath, err)
		}
	} else {
		guildName := "topup"
		guildID := "log"
		if discovery.GuildID != "" {
			guildID = discovery.GuildID
			guildName = client.GetGuildName(ctx, guildID)
		}
		result.OutputPath = retrieve.LogFilename("discord_topup", guildID, guildName, retrieve.Extension(compressed), retrieve.DefaultLogDir, opts.Clock())
	}
	writer := logfile.NewWriterFormat(result.OutputPath, compressed)

	// Planning is the long serial stretch on a large guild, and an interrupt during it must
	// still save what the backoff learned and print a summary.
	plan, estimated, deferred := PlanTargets(ctx, client, targets, PlanOptions{
		Backoff: bo, Schedule: schedule, Threads: discovery.Threads,
		RecheckAll: opts.RecheckAll, RecheckThreads: opts.RecheckThreads, Now: opts.Now, Progress: opts.Progress,
	})
	result.Deferred = deferred

	if ctx.Err() == nil {
		bar := opts.Progress.Bar(int64(estimated), "Messages")
		for i, p := range opts.Pipelines {
			if r, ok := p.(interface{ ReportTo(*ui.Bar, bool, bool) }); ok {
				r.ReportTo(bar, false, i == 0)
				defer r.ReportTo(nil, false, true)
			}
		}
		for _, entry := range plan {
			if ctx.Err() != nil {
				break
			}
			count, status := TopupChannel(ctx, client, writer, entry.ChannelID, entry.AfterID, bar, opts.Pipelines)
			if ctx.Err() != nil && status != StatusOK {
				break
			}
			result.Results = append(result.Results, ChannelResult{Name: entry.Name, ChannelID: entry.ChannelID, Count: count, Status: status, Note: entry.Note})
			result.TotalNew += count
			// A channel can pass the planning probe and still refuse the messages themselves,
			// so the fetch is the other place the schedule learns. Only an outright refusal
			// counts; "truncated" is a rate limit or a blip.
			switch status {
			case StatusNoAccess:
				wait := bo.RecordRefusal(entry.ChannelID, opts.Now())
				result.Deferred = append(result.Deferred, Deferral{ChannelID: entry.ChannelID, WaitSeconds: wait, HasWait: true, Reason: ReasonNoAccess})
			case StatusOK:
				bo.RecordSuccess(entry.ChannelID)
				// Only a completed check counts. Putting a thread to sleep for a month on
				// the strength of a rate limit is how a delay becomes a loss.
				if _, isThread := discovery.Threads[entry.ChannelID]; isThread {
					schedule.RecordCheck(entry.ChannelID, opts.Now())
				}
			}
		}
		bar.Done()
	}
	if ctx.Err() != nil {
		result.Interrupted = true
		slog.Info("Exiting because of CTRL-C - flushing what was already fetched")
	}

	result.Written = writer.Opened()
	if err := writer.Close(); err != nil {
		result.WriterErr = err
	}
	if writer.Err() != nil {
		result.WriterErr = writer.Err()
	}
	// Saved even on an interrupt: what we learned about access and about which threads are
	// up to date is still true.
	bo.Save()
	schedule.Save()
	return result, nil
}

// Outputs is the artefact paths a result produced, for ui.ReportOutputs.
func (r Result) Outputs() []string {
	if r.TotalNew == 0 && !r.Appending {
		return nil
	}
	if _, err := os.Stat(r.OutputPath); err != nil {
		return nil
	}
	return []string{r.OutputPath}
}
