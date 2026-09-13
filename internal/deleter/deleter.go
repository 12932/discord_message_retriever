// Package deleter removes every message a given user posted, driven by an existing JSONL log.
//
// For honouring an erasure request: Discord offers no bulk "delete everything by this user"
// for a whole guild, so a full history has to be removed one message at a time. The log
// decides what gets deleted, which makes the operation precise and reviewable - but also
// means coverage is only as good as the log. Deletion is irreversible, and Discord purges the
// attachment object along with the message, so the manifest this writes is the only remaining
// record afterwards.
package deleter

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

	"github.com/12932/discord_message_retriever/internal/discord"
	"github.com/12932/discord_message_retriever/internal/logfile"
	"github.com/12932/discord_message_retriever/internal/snowflake"
	"github.com/12932/discord_message_retriever/internal/ui"
)

// DefaultDelay between deletions, in seconds. Deleting is far more aggressively rate limited
// than reading, and a burst of DELETEs from a user token is exactly the pattern that gets an
// account flagged. 1.0s was measurably too fast against older messages.
const DefaultDelay = 2.5

// Pacing: when Discord pushes back, back off globally rather than only retrying the one
// message - a 429 means the bucket is empty, and the next message will hit it too.
const (
	ThrottleGrowth = 1.5
	MaxDelay       = 30.0
	RecoveryStreak = 20
	ThrottleDecay  = 0.9
)

// Status is one message's outcome.
type Status string

const (
	StatusDeleted     Status = "deleted"
	StatusAlreadyGone Status = "already-gone"
	StatusNoAccess    Status = "no-access"
	StatusFailed      Status = "failed"
)

// ErrTokenRejected is returned when Discord answers 401: grinding through thousands of paced
// requests with a dead token would delete nothing and then report success.
var ErrTokenRejected = errors.New("token rejected")

// Outcome is what DeleteMessage learned.
type Outcome struct {
	Status        Status
	Detail        string
	RateLimitHits int
}

// DeleteMessage deletes one message.
//
// A 404 means the message is already gone, which is the desired end state rather than an
// error - that is what makes a re-run safe and idempotent. A 403 is a per-message outcome: no
// permission in that one channel. A 401 returns ErrTokenRejected. The 429 count comes back so
// the caller can slow the whole run down.
func DeleteMessage(ctx context.Context, client *discord.Client, channelID, messageID string) (Outcome, error) {
	url := fmt.Sprintf("%s/channels/%s/messages/%s", discord.APIEndpoint, channelID, messageID)
	var lastError string
	hits := 0
	for attempt := 1; attempt <= discord.MaxAttempts; attempt++ {
		var delay float64
		resp, err := client.Do(ctx, "DELETE", url)
		if err != nil {
			if ctx.Err() != nil {
				return Outcome{Status: StatusFailed, Detail: ctx.Err().Error(), RateLimitHits: hits}, ctx.Err()
			}
			lastError = fmt.Sprintf("transport error (%v)", err)
			delay = discord.BackoffDelay(attempt)
		} else {
			switch {
			case resp.Status == 404:
				return Outcome{Status: StatusAlreadyGone, RateLimitHits: hits}, nil
			case resp.Status == 401:
				return Outcome{Status: StatusFailed, RateLimitHits: hits}, fmt.Errorf("HTTP 401 for %s: %w", url, ErrTokenRejected)
			case resp.Status == 403:
				return Outcome{Status: StatusNoAccess, Detail: "HTTP 403", RateLimitHits: hits}, nil
			case !discord.IsRetryableStatus(resp.Status):
				if resp.Status >= 400 {
					body := string(resp.Body)
					if len(body) > 120 {
						body = body[:120]
					}
					return Outcome{Status: StatusFailed, Detail: fmt.Sprintf("HTTP %d: %s", resp.Status, body), RateLimitHits: hits}, nil
				}
				return Outcome{Status: StatusDeleted, RateLimitHits: hits}, nil
			}
			if resp.Status == 429 {
				hits++
			}
			lastError = fmt.Sprintf("HTTP %d", resp.Status)
			delay = discord.RetryDelay(resp, attempt)
		}
		if attempt == discord.MaxAttempts {
			break
		}
		client.Sleep(time.Duration(delay * float64(time.Second)))
	}
	return Outcome{Status: StatusFailed, Detail: fmt.Sprintf("gave up after %d attempts: %s", discord.MaxAttempts, lastError), RateLimitHits: hits}, nil
}

// Target is one message to delete, projected from the log.
type Target struct {
	ID          snowflake.ID
	ChannelID   string
	AuthorID    string
	Username    string
	Content     string
	Attachments []string
}

type targetView struct {
	Author *struct {
		ID       *json.RawMessage `json:"id"`
		Username *string          `json:"username"`
	} `json:"author"`
	Content     string `json:"content"`
	Attachments []struct {
		Filename *string `json:"filename"`
	} `json:"attachments"`
}

func flexible(raw *json.RawMessage) string {
	if raw == nil || len(*raw) == 0 || string(*raw) == "null" {
		return ""
	}
	var s string
	if json.Unmarshal(*raw, &s) == nil {
		return s
	}
	return string(*raw)
}

// TargetsFromLog is every logged message authored by one of userIDs, oldest first - so an
// interrupted run leaves the newest messages behind, which are the easiest to find and finish
// off manually. Returns the targets and how many usable messages the log held.
func TargetsFromLog(path string, userIDs []string) ([]Target, int, error) {
	wanted := map[string]bool{}
	for _, id := range userIDs {
		wanted[strings.TrimSpace(id)] = true
	}
	var targets []Target
	total := 0
	err := logfile.Iter(path, func(m logfile.Message) error {
		total++
		var v targetView
		if json.Unmarshal(m.Raw, &v) != nil || v.Author == nil {
			return nil
		}
		authorID := flexible(v.Author.ID)
		if !wanted[authorID] {
			return nil
		}
		t := Target{ID: m.ID, ChannelID: m.ChannelID, AuthorID: authorID, Content: v.Content}
		if v.Author.Username != nil {
			t.Username = *v.Author.Username
		} else {
			t.Username = "?"
		}
		for _, a := range v.Attachments {
			name := ""
			if a.Filename != nil {
				name = *a.Filename
			}
			t.Attachments = append(t.Attachments, name)
		}
		targets = append(targets, t)
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	sort.Slice(targets, func(i, j int) bool { return targets[i].ID < targets[j].ID })
	return targets, total, nil
}

// ManifestFilename is a stable name per user set, so a re-run finds the previous run's record.
// Deliberately not timestamped: a dated file per run cannot be found by the next one.
func ManifestFilename(userIDs []string) string {
	ids := append([]string(nil), userIDs...)
	sort.Strings(ids)
	joined := strings.Join(ids, "_")
	if len(joined) > 120 {
		joined = joined[:120]
	}
	return "deleted_" + joined + ".jsonl"
}

// AlreadyDone is the message ids a previous run finished with, so this one can skip them
// outright. Only settled outcomes count: a failure is left out on purpose, because those are
// exactly the ones a re-run exists to retry.
func AlreadyDone(manifestPath string) map[string]bool {
	done := map[string]bool{}
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		return done
	}
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var rec struct {
			ID     json.RawMessage `json:"id"`
			Status Status          `json:"status"`
		}
		// A run killed mid-write can leave a partial final line; skipping it only means
		// re-checking one message.
		if json.Unmarshal([]byte(line), &rec) != nil {
			continue
		}
		id := flexible(&rec.ID)
		if id != "" && (rec.Status == StatusDeleted || rec.Status == StatusAlreadyGone) {
			done[id] = true
		}
	}
	return done
}

// Remaining drops the targets already settled in the manifest.
func Remaining(targets []Target, done map[string]bool) []Target {
	var out []Target
	for _, t := range targets {
		if !done[t.ID.String()] {
			out = append(out, t)
		}
	}
	return out
}

type count struct {
	key string
	n   int
}

func mostCommon(m map[string]int) []count {
	out := make([]count, 0, len(m))
	for k, n := range m {
		out = append(out, count{k, n})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].n != out[j].n {
			return out[i].n > out[j].n
		}
		return out[i].key < out[j].key
	})
	return out
}

// BuildPreview is what a dry run prints: exactly what would be removed, and nothing removed yet.
func BuildPreview(targets []Target, userIDs []string) []string {
	rule := strings.Repeat("=", 78)
	out := []string{"", rule, "DELETION PREVIEW  (nothing has been deleted)", rule}
	if len(targets) == 0 {
		out = append(out, "  No logged messages by: "+strings.Join(userIDs, ", "), rule)
		return out
	}
	byChannel, byAuthor := map[string]int{}, map[string]int{}
	withAttachments := 0
	for _, t := range targets {
		byChannel[t.ChannelID]++
		byAuthor[fmt.Sprintf("%s <%s>", t.Username, t.AuthorID)]++
		if len(t.Attachments) > 0 {
			withAttachments++
		}
	}
	out = append(out, "  Authors:")
	for _, c := range mostCommon(byAuthor) {
		out = append(out, fmt.Sprintf("    %s: %s message(s)", c.key, commas(c.n)))
	}
	out = append(out, "  Channels:")
	for _, c := range mostCommon(byChannel) {
		out = append(out, fmt.Sprintf("    %s: %s message(s)", c.key, commas(c.n)))
	}
	oldest := targets[0].ID.Time().Format("2006-01-02")
	newest := targets[len(targets)-1].ID.Time().Format("2006-01-02")
	out = append(out,
		strings.Repeat("-", 78),
		fmt.Sprintf("  %s message(s) would be deleted", commas(len(targets))),
		fmt.Sprintf("  %s of them carry attachments (also purged by Discord)", commas(withAttachments)),
		fmt.Sprintf("  spanning %s to %s", oldest, newest),
		"",
		"  This cannot be undone. Re-run with --confirm to proceed.",
		rule)
	return out
}

// manifestRecord is one line of the manifest, in the Python field order.
type manifestRecord struct {
	ID          string   `json:"id"`
	ChannelID   string   `json:"channel_id"`
	AuthorID    string   `json:"author_id"`
	Posted      string   `json:"posted"`
	Content     string   `json:"content"`
	Attachments []string `json:"attachments"`
	Status      Status   `json:"status"`
	Detail      string   `json:"detail"`
}

// RunResult is what a deletion run produced.
type RunResult struct {
	Counts      map[Status]int
	Aborted     string // the reason the run stopped early (a rejected token), or ""
	Interrupted bool
}

// RunDeletion deletes each target in turn, recording every outcome as it happens.
//
// Paces itself: delay is a floor, not a promise. Every 429 widens the gap between requests,
// and a long clean streak narrows it again, so the run settles near whatever rate Discord is
// actually willing to accept. Nothing is recorded for unattempted messages, so a re-run picks
// up exactly where an abort or interrupt happened.
func RunDeletion(ctx context.Context, client *discord.Client, targets []Target, delay float64, manifestPath string, progress *ui.Progress, sleep func(time.Duration)) (RunResult, error) {
	result := RunResult{Counts: map[Status]int{}}
	if progress == nil {
		progress = &ui.Progress{}
	}
	if sleep == nil {
		sleep = time.Sleep
	}
	manifest, err := os.OpenFile(manifestPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return result, err
	}
	defer manifest.Close()

	slog.Info(fmt.Sprintf("Deleting %s message(s), %.2fs apart to start - this is not reversible", commas(len(targets)), delay))
	bar := progress.Bar(int64(len(targets)), "Deleting")
	defer bar.Done()

	current, streak := delay, 0
	for i, t := range targets {
		if ctx.Err() != nil {
			result.Interrupted = true
			break
		}
		outcome, err := DeleteMessage(ctx, client, t.ChannelID, t.ID.String())
		if err != nil {
			if ctx.Err() != nil {
				result.Interrupted = true
				break
			}
			result.Aborted = err.Error()
			slog.Error(fmt.Sprintf("Token rejected (%v); stopping with %s message(s) unattempted", err, commas(len(targets)-i)))
			break
		}
		result.Counts[outcome.Status]++
		attachments := t.Attachments
		if attachments == nil {
			attachments = []string{}
		}
		line, _ := json.Marshal(manifestRecord{
			ID: t.ID.String(), ChannelID: t.ChannelID, AuthorID: t.AuthorID,
			Posted: t.ID.Time().Format("2006-01-02T15:04:05-07:00"), Content: t.Content,
			Attachments: attachments, Status: outcome.Status, Detail: outcome.Detail,
		})
		// Flushed as it happens: a record of what was destroyed is the only thing that
		// survives the operation, so it must not be lost to a crash.
		if _, err := manifest.Write(append(line, '\n')); err != nil {
			return result, err
		}

		if outcome.RateLimitHits > 0 {
			streak = 0
			widened := current
			for range outcome.RateLimitHits {
				widened *= ThrottleGrowth
			}
			widened = min(widened, MaxDelay)
			if widened > current {
				slog.Info(fmt.Sprintf("Rate limited - slowing to %.1fs between deletions", widened))
			}
			current = widened
		} else {
			streak++
			if streak >= RecoveryStreak && current > delay {
				current = max(delay, current*ThrottleDecay)
				streak = 0
			}
		}

		switch outcome.Status {
		case StatusFailed:
			slog.Warn(fmt.Sprintf("Message %s: %s", t.ID, outcome.Detail))
		case StatusNoAccess:
			slog.Warn(fmt.Sprintf("No permission to delete %s in %s", t.ID, t.ChannelID))
		}
		bar.Add(1)

		// Pace every request except the last, so a single deletion is not followed by a
		// pointless wait.
		if current > 0 && i+1 < len(targets) {
			sleep(time.Duration(current * float64(time.Second)))
		}
	}
	if result.Interrupted {
		done := 0
		for _, n := range result.Counts {
			done += n
		}
		slog.Warn(fmt.Sprintf("Interrupted after %s of %s. Re-run the same command: what is already recorded in %s will be skipped without touching the API.", commas(done), commas(len(targets)), manifestPath))
	}
	return result, nil
}

// BuildSummary renders the outcome counts.
func BuildSummary(counts map[Status]int, manifestPath string) []string {
	rule := strings.Repeat("=", 78)
	out := []string{"", rule, "DELETION SUMMARY", rule}
	order := []Status{StatusDeleted, StatusAlreadyGone, StatusNoAccess, StatusFailed}
	labels := map[Status]string{
		StatusDeleted:     "deleted",
		StatusAlreadyGone: "already gone (nothing to do)",
		StatusNoAccess:    "no permission in that channel",
		StatusFailed:      "FAILED - re-run to retry",
	}
	width := 0
	for _, s := range order {
		width = max(width, len(labels[s]))
	}
	for _, s := range order {
		if n := counts[s]; n > 0 {
			out = append(out, fmt.Sprintf("  %-*s  %7s", width, labels[s], commas(n)))
		}
	}
	out = append(out, strings.Repeat("-", 78), "  Record of what was removed: "+manifestPath, rule)
	return out
}

func commas(n int) string {
	s := fmt.Sprintf("%d", n)
	if len(s) <= 3 {
		return s
	}
	var b strings.Builder
	for i, d := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(d)
	}
	return b.String()
}
