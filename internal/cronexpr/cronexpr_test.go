// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package cronexpr

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// at reads a time in RFC 3339.
func at(t *testing.T, s string) time.Time {
	t.Helper()
	v, err := time.Parse(time.RFC3339, s)
	require.NoError(t, err)
	return v
}

// mustParse reads an expression that the test knows to be valid.
func mustParse(t *testing.T, expr string) *Schedule {
	t.Helper()
	s, err := Parse(expr)
	require.NoError(t, err, "%q", expr)
	return s
}

// requireSyntaxError checks that Parse refuses expr for its form.
func requireSyntaxError(t *testing.T, expr string) *SyntaxError {
	t.Helper()
	s, err := Parse(expr)
	require.Nil(t, s, "%q", expr)
	var syntax *SyntaxError
	require.ErrorAs(t, err, &syntax, "%q", expr)
	assert.Equal(t, expr, syntax.Expr)
	return syntax
}

func TestParse_FiveFields(t *testing.T) {
	// 2026-12-28 is a Monday.
	const now = "2026-12-28T13:47:31Z"
	for expr, newest := range map[string]string{
		"* * * * *":           "2026-12-28T13:47:00Z",
		"0 2 * * *":           "2026-12-28T02:00:00Z",
		" 0\t2  * * * ":       "2026-12-28T02:00:00Z",
		"0 0-6,20-23 * * *":   "2026-12-28T06:00:00Z",
		"15,45 * * * *":       "2026-12-28T13:45:00Z",
		"0 2 * * 0":           "2026-12-27T02:00:00Z",
		"0 2 1 * *":           "2026-12-01T02:00:00Z",
		"0 2 1 1,6 *":         "2026-06-01T02:00:00Z",
		"*/6 * * * *":         "2026-12-28T13:42:00Z",
		"0 */6 * * *":         "2026-12-28T12:00:00Z",
		"10-40/15 * * * *":    "2026-12-28T13:40:00Z",
		"5/20 * * * *":        "2026-12-28T13:45:00Z",
		"59 23 31 12 *":       "2025-12-31T23:59:00Z",
		"0 2 25 * 6":          "2026-12-26T02:00:00Z", // the 25th or a Saturday
		"0 2 27 * 6":          "2026-12-27T02:00:00Z", // the 27th or a Saturday
		"0 2 * 6 1":           "2026-06-29T02:00:00Z", // a Monday in June
		"0 2 1 6 1":           "2026-06-29T02:00:00Z", // 1 June or a Monday in June
		"00 02 028 012 01-01": "2026-12-28T02:00:00Z",
	} {
		assert.Equal(t, at(t, newest), mustParse(t, expr).Newest(at(t, now)), "%q", expr)
	}

	for _, expr := range []string{
		"", " ", "0", "0 2 * *", "0 2 * * * *",
		"60 * * * *", "* 24 * * *", "* * 0 * *", "* * 32 * *", "* * * 0 *", "* * * 13 *", "* * * * 7",
		"-1 * * * *", "+1 * * * *", "1.5 * * * *", "99999999999999999999 * * * *",
		"5-1 * * * *", "1-2-3 * * * *", "1- * * * *", "*-5 * * * *", "1-* * * * *",
		"*/0 * * * *", "*/ * * * *", "*/-1 * * * *", "*/2/3 * * * *", "/2 * * * *",
		", * * * *", "1, * * * *", ",1 * * * *", "1,,2 * * * *", "*,5 * * * *", "** * * * *",
		"? * * * *", "0 2 * jan *", "0 2 * * mon", "0 2 * * L", "0 2 * * 1#2",
		"0 2 * * *\n", "0\n2 * * *", "0 2 * * *\u00a0", "0 2 * * \u0661",
	} {
		assert.Contains(t, requireSyntaxError(t, expr).Error(), "cronexpr: ", "%q", expr)
	}

	assert.ErrorContains(t, requireSyntaxError(t, "0 2 x * *"), `day of month "x"`)
	assert.Error(t, requireSyntaxError(t, "60 * * * *").Unwrap(), "the parser's own reason is kept")
}

func TestParse_DescriptorAndZoneRefused(t *testing.T) {
	for _, expr := range []string{
		"@daily", "@every 1h", "@reboot", " @hourly", "@every 1h 2 3 4",
	} {
		assert.Contains(t, requireSyntaxError(t, expr).Reason, "descriptor", "%q", expr)
	}
	for _, expr := range []string{
		"TZ=UTC", "TZ=", "CRON_TZ=UTC", // the parser panics on these
		"TZ=UTC 0 2 * * *", "CRON_TZ=Europe/Berlin 0 2 * * *", "CRON_TZ=UTC 2 * * *", " TZ=UTC 0 2 * * *",
	} {
		assert.Contains(t, requireSyntaxError(t, expr).Reason, "time zone", "%q", expr)
	}
}

func TestParse_NeverDueRefused(t *testing.T) {
	for _, expr := range []string{
		"0 0 30 2 *", "0 0 31 2 *", "0 0 31 4 *", "* * 31 2,4,6,9,11 *", "*/5 * 30-31 2 *",
	} {
		s, err := Parse(expr)
		require.Nil(t, s, "%q", expr)
		var never *NeverDueError
		require.ErrorAs(t, err, &never, "%q", expr)
		assert.Equal(t, expr, never.Expr)
		assert.Contains(t, err.Error(), expr)
	}
	for _, expr := range []string{
		"0 0 29 2 *", "0 0 31 1-4 *",
		"0 0 30 2 1", // a Monday in February
	} {
		mustParse(t, expr)
	}
}

func TestNewest_AtAndBeforeASlot(t *testing.T) {
	s := mustParse(t, "0 2 * * *")
	today, yesterday := at(t, "2026-12-28T02:00:00Z"), at(t, "2026-12-27T02:00:00Z")

	assert.Equal(t, today, s.Newest(today), "a slot is due at its own time")
	assert.Equal(t, yesterday, s.Newest(today.Add(-time.Microsecond)))
	assert.Equal(t, yesterday, s.Newest(today.Add(-time.Minute)))
	assert.Equal(t, today, s.Newest(today.Add(time.Microsecond)))
	assert.Equal(t, today, s.Newest(today.Add(24*time.Hour-time.Microsecond)))

	// The slot is the same instant wherever the member is.
	east := time.FixedZone("east", 5*3600+1800)
	assert.Equal(t, today, s.Newest(today.In(east)))
	assert.Equal(t, yesterday, s.Newest(today.Add(-time.Second).In(east)))

	// Many slots, then none for eleven months.
	january := mustParse(t, "* * * 1 *")
	assert.Equal(t, at(t, "2026-01-31T23:59:00Z"), january.Newest(today))

	// Every slot of a year, found minute by minute: the newest slot is the last
	// one passed, at the slot, in the minute before the next, and every hour.
	quarter := mustParse(t, "7-59/13 */5 1,15 */3 2")
	slot := quarter.Newest(at(t, "2025-12-31T23:59:00Z"))
	for now := at(t, "2026-01-01T00:00:00Z"); now.Year() == 2026; now = now.Add(time.Minute) {
		due := (now.Minute() >= 7 && (now.Minute()-7)%13 == 0) && now.Hour()%5 == 0 &&
			(now.Month()-1)%3 == 0 && (now.Day() == 1 || now.Day() == 15 || now.Weekday() == time.Tuesday)
		if due {
			require.Equal(t, slot, quarter.Newest(now.Add(-time.Minute)), "before %s", now)
			slot = now
		}
		if due || now.Minute() == 0 {
			require.Equal(t, slot, quarter.Newest(now), "at %s", now)
		}
	}
}

func TestNewest_LeapDay(t *testing.T) {
	s := mustParse(t, "30 4 29 2 *")
	for now, newest := range map[string]string{
		"2024-02-29T04:30:00Z": "2024-02-29T04:30:00Z",
		"2024-02-29T04:29:59Z": "2020-02-29T04:30:00Z",
		"2026-12-28T00:00:00Z": "2024-02-29T04:30:00Z",
		"2028-02-28T23:59:59Z": "2024-02-29T04:30:00Z",
		// 2100 is no leap year, so the slots are eight years apart.
		"2100-03-01T00:00:00Z": "2096-02-29T04:30:00Z",
		"2104-02-29T04:29:59Z": "2096-02-29T04:30:00Z",
		"2104-02-29T04:30:00Z": "2104-02-29T04:30:00Z",
	} {
		assert.Equal(t, at(t, newest), s.Newest(at(t, now)), "at %s", now)
	}
	assert.Equal(t, 1, s.Missed(at(t, "2096-02-29T04:30:00Z"), at(t, "2108-02-29T04:30:00Z")))
}

func TestMissed_CountsTheSlots(t *testing.T) {
	s := mustParse(t, "0 2 * * *")
	last := at(t, "2026-12-20T02:00:00Z")

	assert.Equal(t, 0, s.Missed(last, last))
	assert.Equal(t, 0, s.Missed(last, last.AddDate(0, 0, 1)), "the next slot missed none")
	assert.Equal(t, 1, s.Missed(last, last.AddDate(0, 0, 2)))
	assert.Equal(t, 7, s.Missed(last, last.AddDate(0, 0, 8)))
	assert.Equal(t, 0, s.Missed(last.AddDate(0, 0, 8), last), "a clock that went back")
	assert.Equal(t, 0, s.Missed(time.Time{}, last), "a schedule that has never run")

	east := time.FixedZone("east", 5*3600+1800)
	assert.Equal(t, 7, s.Missed(last.In(east), last.AddDate(0, 0, 8).In(east)))

	// Between two times that are no slots, every slot counts.
	assert.Equal(t, 2, s.Missed(last.Add(time.Hour), last.AddDate(0, 0, 2).Add(time.Hour)))

	assert.Equal(t, 365*24*60-1,
		mustParse(t, "* * * * *").Missed(at(t, "2026-01-01T00:00:00Z"), at(t, "2027-01-01T00:00:00Z")))
}

func FuzzParse(f *testing.F) {
	for _, expr := range []string{
		"* * * * *", "0 2 * * *", "*/6 0-6,20-23 1,15 */3 1-5", "0 0 29 2 *", "0 0 30 2 *",
		"@daily", "TZ=UTC", "CRON_TZ=UTC 0 2 * * *", "? ? ? ? ?", "1,,2 * * * *", "0 2 * jan mon",
	} {
		f.Add(expr, int64(1798465651))
	}
	f.Fuzz(func(t *testing.T, expr string, sec int64) {
		s, err := Parse(expr)
		if err != nil {
			var syntax *SyntaxError
			var never *NeverDueError
			require.True(t, errors.As(err, &syntax) || errors.As(err, &never), "%v", err)
			require.Nil(t, s)
			return
		}
		// Years 1833 to 2106.
		now := time.Unix(sec%(1<<32), 0).UTC()
		slot := s.Newest(now)
		require.False(t, slot.After(now))
		require.Equal(t, slot, slot.Truncate(time.Minute))
		require.Equal(t, slot, s.Newest(slot))
		require.True(t, s.next(slot).After(now), "no slot lies between the newest and now")

		before := s.Newest(slot.Add(-time.Microsecond))
		require.True(t, before.Before(slot))
		require.Equal(t, 0, s.Missed(before, slot))
		require.Equal(t, 1, s.Missed(before, s.next(slot)))
	})
}
