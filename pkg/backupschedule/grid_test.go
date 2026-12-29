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

package backupschedule

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// at parses an RFC 3339 time.
func at(t *testing.T, s string) time.Time {
	t.Helper()
	parsed, err := time.Parse(time.RFC3339Nano, s)
	require.NoError(t, err)
	return parsed
}

// grid returns the grid of the two settings.
func grid(t *testing.T, timeOfDay, every time.Duration) Grid {
	t.Helper()
	g, err := NewGrid(timeOfDay, every)
	require.NoError(t, err)
	return g
}

func TestGrid_Due(t *testing.T) {
	const twoThirty = 2*time.Hour + 30*time.Minute
	for _, tc := range []struct {
		name      string
		timeOfDay time.Duration
		every     time.Duration
		now, want string
	}{
		{"daily, after the slot", twoThirty, 24 * time.Hour, "2026-12-27T09:00:00Z", "2026-12-27T02:30:00Z"},
		{"daily, on the slot", twoThirty, 24 * time.Hour, "2026-12-27T02:30:00Z", "2026-12-27T02:30:00Z"},
		{"daily, just before the slot", twoThirty, 24 * time.Hour, "2026-12-27T02:29:59.999999999Z", "2026-12-26T02:30:00Z"},
		{"hourly, before the time of day", twoThirty, time.Hour, "2026-12-27T01:45:00Z", "2026-12-27T01:30:00Z"},
		{"now in another zone", twoThirty, 24 * time.Hour, "2026-12-27T01:00:00-05:00", "2026-12-27T02:30:00Z"},
		// 1970-01-01 was a Thursday.
		{"weekly", 0, 7 * 24 * time.Hour, "2026-12-27T09:00:00Z", "2026-12-24T00:00:00Z"},
		// An interval that does not divide a day does not restart each day.
		{"seven hours from the anchor", 0, 7 * time.Hour, "1970-01-02T06:00:00Z", "1970-01-02T04:00:00Z"},
		{"before the anchor", 0, 24 * time.Hour, "1969-12-31T12:00:00Z", "1969-12-31T00:00:00Z"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := grid(t, tc.timeOfDay, tc.every).Due(at(t, tc.now))
			require.Equal(t, tc.want, got.Format(time.RFC3339Nano))
		})
	}
}

// TestGrid_MissedSlotsGiveOneRun follows the ticks of a schedule through an
// outage: one run for the newest slot, with the count of those it stands for,
// then the grid as before.
func TestGrid_MissedSlotsGiveOneRun(t *testing.T) {
	g := grid(t, 0, time.Hour)
	type started struct {
		due    string
		missed int
	}
	var (
		runs []started
		last time.Time
	)
	for _, now := range []string{
		"2026-12-27T01:00:05Z", // the first run
		"2026-12-27T01:00:15Z", // the same slot: no run
		"2026-12-27T02:00:05Z", // the next slot
		"2026-12-27T06:20:00Z", // back after the slots 03, 04 and 05 passed too
		"2026-12-27T06:20:10Z", // the same slot: no run
		"2026-12-27T07:00:00Z", // on the grid again
	} {
		due := g.Due(at(t, now))
		if due.Equal(last) {
			continue
		}
		runs = append(runs, started{due.Format(time.RFC3339), g.Missed(last, due)})
		last = due
	}
	require.Equal(t, []started{
		{"2026-12-27T01:00:00Z", 0},
		{"2026-12-27T02:00:00Z", 0},
		{"2026-12-27T06:00:00Z", 3},
		{"2026-12-27T07:00:00Z", 0},
	}, runs)
}

// TestGrid_MissedAfterTheSettingsChanged counts on the new grid when the last
// run's slot is not one of its slots.
func TestGrid_MissedAfterTheSettingsChanged(t *testing.T) {
	g := grid(t, 0, time.Hour)
	due := at(t, "2026-12-27T06:00:00Z")
	require.Equal(t, 2, g.Missed(at(t, "2026-12-27T03:30:00Z"), due))
	require.Equal(t, 0, g.Missed(at(t, "2026-12-27T05:30:00Z"), due))
	require.Equal(t, 0, g.Missed(at(t, "2026-12-27T06:30:00Z"), due))
}

func TestNewGrid_Refused(t *testing.T) {
	for _, tc := range []struct {
		name             string
		timeOfDay, every time.Duration
		field            string
	}{
		{"before the day", -time.Minute, time.Hour, "at"},
		{"after the day", 24 * time.Hour, time.Hour, "at"},
		{"no interval", 0, 0, "every"},
		{"slots that share a record", 0, 999 * time.Millisecond, "every"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewGrid(tc.timeOfDay, tc.every)
			var refused *gridError
			require.ErrorAs(t, err, &refused)
			require.Equal(t, tc.field, refused.field)
			require.ErrorContains(t, err, "grid "+tc.field)
		})
	}
}

func TestGrid_ZeroHasNoSlots(t *testing.T) {
	now := at(t, "2026-12-27T06:00:00Z")
	require.True(t, Grid{}.Due(now).IsZero())
	require.Zero(t, Grid{}.Missed(now.Add(-time.Hour), now))
}
