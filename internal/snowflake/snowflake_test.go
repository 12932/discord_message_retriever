package snowflake

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRoundTrip(t *testing.T) {
	when := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)
	assert.Equal(t, when, FromTime(when).Time())
}

func TestPreDiscordEpochDatesDoNotGoNegative(t *testing.T) {
	assert.Equal(t, ID(0), FromTime(time.Date(2010, 1, 1, 0, 0, 0, 0, time.UTC)))
	assert.Equal(t, ID(0), FromTime(time.Date(2014, 12, 31, 0, 0, 0, 0, time.UTC)))
}

func TestTimeIsUTC(t *testing.T) {
	id, err := Parse("1191168914227200000")
	require.NoError(t, err)
	stamp := id.Time()
	assert.Equal(t, time.UTC, stamp.Location())
	assert.Equal(t, "2024-01-01", stamp.Format("2006-01-02"))
}

func TestParseRejectsNonIds(t *testing.T) {
	for _, bad := range []string{"", "abc", "-5", "12a"} {
		_, err := Parse(bad)
		assert.Error(t, err, bad)
	}
	id, err := Parse(" 42 ")
	require.NoError(t, err)
	assert.Equal(t, ID(42), id)
	assert.Equal(t, "42", id.String())
}

func TestIsDigits(t *testing.T) {
	assert.True(t, IsDigits("600000000000000010"))
	assert.False(t, IsDigits(""))
	assert.False(t, IsDigits("96388998559184491x"))
	assert.False(t, IsDigits("٣")) // non-ASCII digits are not what Discord sends
}

// --- --after -------------------------------------------------------------------------

var now = time.Date(2026, 9, 13, 6, 30, 0, 0, time.UTC)

func TestAfterAcceptsADiscordMessageID(t *testing.T) {
	// The form the ids in a log are already in, so they can be pasted straight back.
	id, err := ParseAfter("1380972639073472543", now)
	require.NoError(t, err)
	assert.Equal(t, ID(1380972639073472543), id)
}

func TestAMessageIDIsNotRoundedThroughATime(t *testing.T) {
	// The round trip zeroes the low 22 bits, landing before the message named. Discord's
	// `after` is exclusive, so a cursor even fractionally below the id would hand that
	// message back a second time - and re-download its attachments with it.
	messageID := ID(1380972639073472543)
	roundTripped := FromTime(messageID.Time())
	require.Less(t, roundTripped, messageID, "the round trip really does lose the low bits")

	id, err := ParseAfter(messageID.String(), now)
	require.NoError(t, err)
	assert.Equal(t, messageID, id)
}

func TestAfterAcceptsAQuantityOfOne(t *testing.T) {
	for _, text := range []string{"1 day ago", "1 hour ago", "1 minute ago", "1 month ago", "1 year ago", "1 week ago", "a day ago", "an hour ago"} {
		id, err := ParseAfter(text, now)
		require.NoError(t, err, text)
		assert.Greater(t, id, ID(0), text)
	}
}

func TestAfterAcceptsPluralForms(t *testing.T) {
	for _, text := range []string{"2 months ago", "3 hours ago", "30 minutes ago", "2 days ago", "2 Weeks Ago"} {
		id, err := ParseAfter(text, now)
		require.NoError(t, err, text)
		assert.Greater(t, id, ID(0), text)
	}
}

func TestSubDayUnitsAreNotFlooredToMidnight(t *testing.T) {
	// Flooring "3 hours ago" to the day reaches back much further than asked.
	id, err := ParseAfter("3 hours ago", now)
	require.NoError(t, err)
	assert.Equal(t, now.Add(-3*time.Hour), id.Time())
}

func TestCoarseUnitsAreFlooredForAStableCursor(t *testing.T) {
	// A phrase like "2 months ago" is a rough boundary, so flooring steadies a re-run.
	id, err := ParseAfter("2 months ago", now)
	require.NoError(t, err)
	assert.Equal(t, time.Date(2026, 7, 13, 0, 0, 0, 0, time.UTC), id.Time())

	id, err = ParseAfter("1 week ago", now)
	require.NoError(t, err)
	assert.Equal(t, time.Date(2026, 9, 6, 0, 0, 0, 0, time.UTC), id.Time())
}

func TestAfterAcceptsAnAbsoluteDate(t *testing.T) {
	id, err := ParseAfter("2023-01-01", now)
	require.NoError(t, err)
	assert.Equal(t, time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC), id.Time())

	id, err = ParseAfter("2023-01-01T10:30:00+10:00", now)
	require.NoError(t, err)
	assert.Equal(t, time.Date(2023, 1, 1, 0, 30, 0, 0, time.UTC), id.Time())
}

func TestAnAllDigitDateIsNotMistakenForAMessageID(t *testing.T) {
	// 20230101 is eight digits; a real id is 18-19, so length keeps them apart.
	id, err := ParseAfter("20230101", now)
	require.NoError(t, err)
	assert.Equal(t, 2023, id.Time().Year())
}

func TestAfterBeforeTheDiscordEpochClampsToZero(t *testing.T) {
	id, err := ParseAfter("2010-01-01", now)
	require.NoError(t, err)
	assert.Equal(t, ID(0), id)
}

func TestUnparseableAfterNamesTheAcceptedForms(t *testing.T) {
	_, err := ParseAfter("whenever o'clock", now)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrUnparseable)
	message := err.Error()
	assert.Contains(t, message, "message id")
	assert.Contains(t, message, "2023-01-01")
	assert.Contains(t, message, "2 months ago")
	assert.Contains(t, message, "whenever o'clock")
}
