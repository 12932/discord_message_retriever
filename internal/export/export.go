// Package export renders a JSONL log in other formats. It replaces the retriever's old txt
// output mode: JSONL carries strictly more information, and a text rendering can always be
// extracted from it after the fact, whereas the reverse is impossible.
package export

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/12932/discord_message_retriever/internal/logfile"
	"github.com/12932/discord_message_retriever/internal/snowflake"
)

// textView is the slice of a message the text line needs.
type textView struct {
	Content string `json:"content"`
	Author  struct {
		ID            *string `json:"id"`
		Username      *string `json:"username"`
		Discriminator *string `json:"discriminator"`
	} `json:"author"`
	Attachments []struct {
		URL string `json:"url"`
	} `json:"attachments"`
}

// TextLine renders one message the way the txt format did:
//
//	[2023-12-30 00:00:01 UTC] #general <200000000000000001> alice#0: hello world https://…
//
// Attachment URLs are appended to the content. Every field is read defensively, as the
// original was: one malformed message must cost one odd line, not the run.
func TextLine(m logfile.Message, channelName string) string {
	var v textView
	// A message that will not decode still gets a line; Iter has already guaranteed the
	// id and channel, which is all the line strictly needs.
	_ = json.Unmarshal(m.Raw, &v)

	stamp := m.ID.Time().Format("2006-01-02 15:04:05")
	username := "Unknown"
	if v.Author.Username != nil {
		username = strings.ReplaceAll(*v.Author.Username, " ", "")
	}
	discriminator := "0000"
	if v.Author.Discriminator != nil {
		discriminator = *v.Author.Discriminator
	}
	authorID := "Unknown"
	if v.Author.ID != nil {
		authorID = *v.Author.ID
	}
	var content strings.Builder
	content.WriteString(v.Content)
	for _, a := range v.Attachments {
		content.WriteByte(' ')
		content.WriteString(a.URL)
	}
	return fmt.Sprintf("[%s UTC] #%s <%s> %s#%s: %s", stamp, channelName, authorID, username, discriminator, content.String())
}

// Text renders every message in logPath as text lines, chronologically merged across
// channels, to out. Channel names are not recorded in a log, so the channel id stands in
// unless channelNames supplies one.
//
// A guild log is grouped by channel and chronological within each, so a merged rendering
// has to hold every line before writing any - the same memory cost the old txt mode paid,
// but here it is paid by a tool you run on purpose rather than at the end of a live walk.
func Text(logPath string, out io.Writer, channelNames map[string]string) (int, error) {
	type rendered struct {
		id   snowflake.ID
		line string
	}
	var lines []rendered
	err := logfile.Iter(logPath, func(m logfile.Message) error {
		name := m.ChannelID
		if n, ok := channelNames[m.ChannelID]; ok && n != "" {
			name = n
		}
		lines = append(lines, rendered{id: m.ID, line: TextLine(m, name)})
		return nil
	})
	if err != nil {
		return 0, err
	}
	if len(lines) == 0 {
		return 0, fmt.Errorf("%w in %s", logfile.ErrNoMessages, logPath)
	}
	// By id, which is by creation time: strictly finer than the second-resolution timestamp
	// the old merged file sorted on, and identical wherever that one was unambiguous.
	sort.SliceStable(lines, func(i, j int) bool { return lines[i].id < lines[j].id })

	w := bufio.NewWriter(out)
	for _, l := range lines {
		if _, err := w.WriteString(l.line); err != nil {
			return 0, err
		}
		if err := w.WriteByte('\n'); err != nil {
			return 0, err
		}
	}
	return len(lines), w.Flush()
}
