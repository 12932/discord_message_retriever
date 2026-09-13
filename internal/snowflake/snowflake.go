// Package snowflake converts between Discord ids and the moments they encode, and parses
// the three forms `--after` accepts: a message id, an absolute date, or a relative phrase.
//
// Every Discord id carries its own creation time in its top 42 bits, measured in
// milliseconds since the Discord epoch (2015-01-01T00:00:00Z). That single fact is what
// lets a log act as its own state file - the newest id in it says when it was taken - and
// what lets a thread's dormancy be judged without a request.
package snowflake

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Epoch is Discord's epoch in Unix milliseconds: 2015-01-01T00:00:00Z.
const Epoch int64 = 1420070400000

// MinDigits is the shortest all-digit string that reads as an id rather than a date.
//
// Discord ids have been 18-19 digits since 2015. The longest all-digit form anyone would
// plausibly type as a date is YYYYMMDD (8) or a millisecond unix timestamp (13), so nothing
// shorter than this can be an id and nothing this long can be a date. Deciding on length
// rather than magnitude is what keeps `--after 20230101` reading as a date.
const MinDigits = 17

// ID is a Discord snowflake. int64 has room: the timestamp field is 42 bits and the id as a
// whole is 64, but Discord never sets the sign bit.
type ID int64

// FromTime converts a moment to the snowflake a message created then would have, with the
// low 22 bits (worker, process, increment) zeroed.
//
// Clamped at zero: a date before the Discord epoch would otherwise produce a negative
// snowflake, which the API rejects with a 400. Zero means "older than any message", which
// is what asking for pre-2015 messages actually means.
func FromTime(when time.Time) ID {
	milliseconds := when.UnixMilli() - Epoch
	if milliseconds < 0 {
		milliseconds = 0
	}
	return ID(milliseconds << 22)
}

// Time is the UTC moment the id encodes.
func (id ID) Time() time.Time {
	milliseconds := (int64(id) >> 22) + Epoch
	return time.UnixMilli(milliseconds).UTC()
}

// String renders the id the way Discord's API does: as decimal digits.
func (id ID) String() string { return strconv.FormatInt(int64(id), 10) }

// Parse reads a decimal id. Discord sends ids as JSON strings, so every id that arrives
// from the API or is read back from a log goes through here.
func Parse(text string) (ID, error) {
	value, err := strconv.ParseInt(strings.TrimSpace(text), 10, 64)
	if err != nil || value < 0 {
		return 0, fmt.Errorf("%q is not a Discord id", text)
	}
	return ID(value), nil
}

// IsDigits reports whether text is a non-empty run of ASCII digits - the shape every
// Discord id has, and the first thing to check before spending a request on one.
func IsDigits(text string) bool {
	if text == "" {
		return false
	}
	for _, r := range text {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// relativeUnits are the units a relative phrase may name, singular.
var relativeUnits = []string{"second", "minute", "hour", "day", "week", "month", "year"}

// coarseUnits are coarse enough that a day boundary is the friendlier reading. "2 months
// ago" means a rough starting point, and flooring it keeps a re-run's cursor stable;
// "3 hours ago" means three hours, and flooring that to midnight would reach back further.
var coarseUnits = map[string]bool{"day": true, "week": true, "month": true, "year": true}

// relativePattern accepts "<n> <unit>[s] ago" and the article forms "a day ago" / "an hour
// ago", since users type both. Python's arrow only took the article form for one, and the
// old code rewrote "1 day ago" into it; here both are read directly.
var relativePattern = regexp.MustCompile(`(?i)^\s*(\d+|an?)\s+(second|minute|hour|day|week|month|year)s?\s+ago\s*$`)

// absoluteLayouts are the ISO-8601 shapes accepted as an absolute date, matching what the
// Python tool's arrow.get accepted in practice. A naive string is read as UTC.
var absoluteLayouts = []string{
	time.RFC3339Nano,
	time.RFC3339,
	"2006-01-02T15:04:05",
	"2006-01-02 15:04:05",
	"2006-01-02T15:04",
	"2006-01-02 15:04",
	"2006-01-02",
	"20060102",
	"2006-01",
	"2006",
}

// ErrUnparseable is returned by ParseAfter when none of the accepted forms fit. Its text
// names them, because it is shown to the user verbatim.
var ErrUnparseable = errors.New(
	`give a Discord message id (1380972639073472543), a date (2023-01-01), ` +
		`or a relative time ("2 months ago", "1 day ago", "3 hours ago")`)

// ParseAfter reads `--after` as an exclusive cursor: everything newer than this is wanted.
//
// A message id is passed through untouched rather than routed through a time. FromTime
// zeroes the low 22 bits, so that round trip lands fractionally *before* the message named
// and would fetch it a second time - which, with --download-attachments, means downloading
// its attachments again too.
//
// `now` anchors relative phrases; production passes time.Now().
func ParseAfter(text string, now time.Time) (ID, error) {
	text = strings.TrimSpace(text)

	if IsDigits(text) && len(text) >= MinDigits {
		return Parse(text)
	}

	if when, ok := parseAbsolute(text); ok {
		return FromTime(when), nil
	}

	if when, ok := parseRelative(text, now.UTC()); ok {
		return FromTime(when), nil
	}

	return 0, fmt.Errorf("could not read %q as a time or a message id; %w", text, ErrUnparseable)
}

func parseAbsolute(text string) (time.Time, bool) {
	for _, layout := range absoluteLayouts {
		if when, err := time.Parse(layout, text); err == nil {
			return when.UTC(), true
		}
	}
	return time.Time{}, false
}

func parseRelative(text string, now time.Time) (time.Time, bool) {
	match := relativePattern.FindStringSubmatch(text)
	if match == nil {
		return time.Time{}, false
	}
	quantity := 1
	if q := strings.ToLower(match[1]); q != "a" && q != "an" {
		parsed, err := strconv.Atoi(q)
		if err != nil {
			return time.Time{}, false
		}
		quantity = parsed
	}
	unit := strings.ToLower(match[2])

	var when time.Time
	switch unit {
	case "second":
		when = now.Add(-time.Duration(quantity) * time.Second)
	case "minute":
		when = now.Add(-time.Duration(quantity) * time.Minute)
	case "hour":
		when = now.Add(-time.Duration(quantity) * time.Hour)
	case "day":
		when = now.AddDate(0, 0, -quantity)
	case "week":
		when = now.AddDate(0, 0, -7*quantity)
	case "month":
		when = now.AddDate(0, -quantity, 0)
	case "year":
		when = now.AddDate(-quantity, 0, 0)
	default:
		return time.Time{}, false
	}

	if coarseUnits[unit] {
		when = time.Date(when.Year(), when.Month(), when.Day(), 0, 0, 0, 0, time.UTC)
	}
	return when, true
}

// Units lists the relative units accepted, for help text.
func Units() []string { return append([]string(nil), relativeUnits...) }
