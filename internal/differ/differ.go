// Package differ compares a JSONL log against Discord as it is now and reports what has
// disappeared.
//
// The hard part is not finding missing messages, it is not inventing them. A channel that now
// returns 403 has not lost every message, and a run that dies halfway has not proven anything
// about the half it never read. Both cases are reported as unverified rather than folded into
// the missing count.
package differ

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/12932/discord_message_retriever/internal/discord"
	"github.com/12932/discord_message_retriever/internal/logfile"
	"github.com/12932/discord_message_retriever/internal/snowflake"
	"github.com/12932/discord_message_retriever/internal/ui"
)

// Edit is a message whose content differs between the log and the live channel.
type Edit struct {
	Old logfile.Message
	New discord.Message
}

// ChannelReport is what happened to one channel's logged messages.
type ChannelReport struct {
	ChannelID    string
	Name         string
	LoggedCount  int
	PresentCount int
	Missing      []logfile.Message
	Edited       []Edit
	Verified     bool
	Note         string
}

// MissingCount is how many logged messages are gone.
func (r ChannelReport) MissingCount() int { return len(r.Missing) }

// FetchRange re-reads messages in [first, last] from Discord. coveredTo is the highest id
// this call can actually vouch for - anything above it was never read and must not be called
// missing.
func FetchRange(ctx context.Context, client *discord.Client, channelID string, first, last snowflake.ID, bar *ui.Bar) (map[snowflake.ID]discord.Message, snowflake.ID, string) {
	live := map[snowflake.ID]discord.Message{}
	coveredTo := first - 1
	until := last
	err := client.IterMessagePages(ctx, channelID, first-1, &until, func(page []discord.Message) error {
		for _, m := range page {
			live[m.ID] = m
		}
		coveredTo = page[len(page)-1].ID
		if bar != nil {
			bar.Add(len(page))
		}
		return nil
	})
	switch {
	case err == nil:
		// The walk finished cleanly, so the whole requested window is accounted for - even if
		// the channel ran out of messages before reaching last.
		return live, last, ""
	case errors.Is(err, discord.ErrAccessDenied):
		return live, coveredTo, fmt.Sprintf("no access (%v) - deleted channel or changed permissions", err)
	default:
		return live, coveredTo, fmt.Sprintf("stopped early (%v)", err)
	}
}

type contentView struct {
	Content string `json:"content"`
}

func content(raw json.RawMessage) string {
	var v contentView
	_ = json.Unmarshal(raw, &v)
	return v.Content
}

// DiffChannel compares one channel's logged messages against Discord as it is now.
func DiffChannel(ctx context.Context, client *discord.Client, channelID string, logged map[snowflake.ID]logfile.Message, bar *ui.Bar) ChannelReport {
	desc := client.DescribeChannel(ctx, channelID)
	report := ChannelReport{ChannelID: channelID, Name: desc.Name, LoggedCount: len(logged), Verified: true}
	if len(logged) == 0 {
		return report
	}

	ids := make([]snowflake.ID, 0, len(logged))
	for id := range logged {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	first, last := ids[0], ids[len(ids)-1]

	live, coveredTo, note := FetchRange(ctx, client, channelID, first, last, bar)
	if note != "" {
		report.Verified = false
		report.Note = note
	}

	unchecked := 0
	for _, id := range ids {
		if id > coveredTo {
			unchecked++ // never checked, so nothing can be concluded about it
			continue
		}
		if m, ok := live[id]; ok {
			report.PresentCount++
			if content(logged[id].Raw) != content(m.Raw) {
				report.Edited = append(report.Edited, Edit{Old: logged[id], New: m})
			}
		} else {
			report.Missing = append(report.Missing, logged[id])
		}
	}
	if unchecked > 0 {
		suffix := fmt.Sprintf("%d message(s) never checked", unchecked)
		if report.Note == "" {
			report.Note = suffix
		} else {
			report.Note += " - " + suffix
		}
	}
	return report
}

type renderView struct {
	Content string `json:"content"`
	Author  struct {
		ID       *string `json:"id"`
		Username *string `json:"username"`
	} `json:"author"`
	Attachments []struct {
		URL string `json:"url"`
	} `json:"attachments"`
}

func stamp(id snowflake.ID) string { return id.Time().Format("2006-01-02 15:04:05") }

// FormatMessage renders one logged message for a human, timestamps in UTC.
func FormatMessage(m logfile.Message, indent string) string {
	var v renderView
	_ = json.Unmarshal(m.Raw, &v)
	username, authorID := "Unknown", "Unknown"
	if v.Author.Username != nil {
		username = *v.Author.Username
	}
	if v.Author.ID != nil {
		authorID = *v.Author.ID
	}
	lines := []string{fmt.Sprintf("%s[%s UTC] %s <%s>", indent, stamp(m.ID), username, authorID)}
	contentLines := strings.Split(v.Content, "\n")
	for _, line := range contentLines {
		lines = append(lines, indent+"  "+line)
	}
	for _, a := range v.Attachments {
		lines = append(lines, indent+"  [attachment] "+a.URL)
	}
	return strings.Join(lines, "\n")
}

// BuildReport assembles the whole human-readable report.
func BuildReport(reports []ChannelReport, logPath string, loggedTotal int, now time.Time) []string {
	rule := strings.Repeat("=", 78)
	out := []string{
		rule,
		"Discord log diff",
		"  Log file:   " + logPath,
		fmt.Sprintf("  Logged:     %s messages across %d channel(s)", commas(loggedTotal), len(reports)),
		"  Checked at: " + now.UTC().Format("2006-01-02 15:04:05") + " UTC",
		rule,
		"",
	}

	ordered := append([]ChannelReport(nil), reports...)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].MissingCount() != ordered[j].MissingCount() {
			return ordered[i].MissingCount() > ordered[j].MissingCount()
		}
		return ordered[i].Name < ordered[j].Name
	})

	var allMissing []snowflake.ID
	for _, r := range ordered {
		header := fmt.Sprintf("#%s  (%s)\n  logged %s  ·  present %s  ·  missing %s", r.Name, r.ChannelID, commas(r.LoggedCount), commas(r.PresentCount), commas(r.MissingCount()))
		if len(r.Edited) > 0 {
			header += fmt.Sprintf("  ·  edited %s", commas(len(r.Edited)))
		}
		out = append(out, header)
		if !r.Verified || r.Note != "" {
			out = append(out, "  !! UNVERIFIED: "+r.Note)
		}
		if len(r.Missing) > 0 {
			out = append(out, "", "  MISSING:")
			for _, m := range r.Missing {
				out = append(out, FormatMessage(m, "    "), "")
				allMissing = append(allMissing, m.ID)
			}
		}
		if len(r.Edited) > 0 {
			out = append(out, "  EDITED:")
			for _, e := range r.Edited {
				var v renderView
				_ = json.Unmarshal(e.Old.Raw, &v)
				author := "Unknown"
				if v.Author.Username != nil {
					author = *v.Author.Username
				}
				out = append(out,
					fmt.Sprintf("    [%s UTC] %s", stamp(e.Old.ID), author),
					"      was: "+content(e.Old.Raw),
					"      now: "+content(e.New.Raw),
					"")
			}
		}
		if len(r.Missing) == 0 && len(r.Edited) == 0 {
			out = append(out, "  no changes")
		}
		out = append(out, "")
	}

	totalMissing, totalPresent, totalEdited := 0, 0, 0
	var unverified []ChannelReport
	for _, r := range reports {
		totalMissing += r.MissingCount()
		totalPresent += r.PresentCount
		totalEdited += len(r.Edited)
		if !r.Verified {
			unverified = append(unverified, r)
		}
	}
	out = append(out, rule, "SUMMARY",
		fmt.Sprintf("  %s logged  ·  %s still present", commas(loggedTotal), commas(totalPresent)),
		fmt.Sprintf("  %s MISSING  ·  %s edited", commas(totalMissing), commas(totalEdited)))
	if len(unverified) > 0 {
		out = append(out, fmt.Sprintf("  %d channel(s) could not be fully verified:", len(unverified)))
		for _, r := range unverified {
			out = append(out, fmt.Sprintf("    #%s (%s): %s", r.Name, r.ChannelID, r.Note))
		}
		out = append(out, "  Messages in unverified ranges are NOT counted as missing.")
	}
	if len(allMissing) > 0 {
		lo, hi := allMissing[0], allMissing[0]
		for _, id := range allMissing {
			lo, hi = min(lo, id), max(hi, id)
		}
		out = append(out, fmt.Sprintf("  Missing messages span %s UTC -> %s UTC", stamp(lo), stamp(hi)))
	}
	out = append(out, rule)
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

// Result is a whole diff run.
type Result struct {
	Reports     []ChannelReport
	LoggedTotal int
	Lines       []string
}

// AnyMissing reports whether something is genuinely gone.
func (r Result) AnyMissing() bool {
	for _, rep := range r.Reports {
		if len(rep.Missing) > 0 {
			return true
		}
	}
	return false
}

// Run diffs the log at logPath against Discord. Channels are visited in ascending id order so
// the output is stable.
func Run(ctx context.Context, client *discord.Client, logPath string, progress *ui.Progress, now time.Time) (Result, error) {
	if progress == nil {
		progress = &ui.Progress{}
	}
	messages, err := logfile.Load(logPath)
	if err != nil {
		return Result{}, err
	}
	channels := logfile.GroupByChannel(messages)
	ids := make([]string, 0, len(channels))
	for id := range channels {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		a, errA := snowflake.Parse(ids[i])
		b, errB := snowflake.Parse(ids[j])
		if errA == nil && errB == nil {
			return a < b
		}
		return ids[i] < ids[j]
	})

	bar := progress.Bar(int64(len(messages)), "Checking")
	defer bar.Done()
	var reports []ChannelReport
	for _, id := range ids {
		if ctx.Err() != nil {
			return Result{}, ctx.Err()
		}
		reports = append(reports, DiffChannel(ctx, client, id, channels[id], bar))
	}
	return Result{Reports: reports, LoggedTotal: len(messages), Lines: BuildReport(reports, logPath, len(messages), now)}, nil
}
