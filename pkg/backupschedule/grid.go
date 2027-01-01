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

// Package backupschedule holds what a backup schedule is made of: the grid of
// times at which it is due, and the replicated record of each run.
//
// It starts nothing and reads no clock: the current time is a parameter, and
// the caller decides when to ask.
package backupschedule

import "time"

const (
	// minEvery is the shortest interval a grid accepts. A run record's key
	// carries its due time in whole seconds, so slots closer together than
	// this would share one record.
	minEvery = time.Second

	// day bounds a grid's time of day.
	day = 24 * time.Hour
)

// Grid is the due times ("slots") of a schedule: a UTC time of day on
// 1970-01-01 plus every whole multiple of an interval. It depends on those
// two settings alone, so members with the same settings compute the same
// slots with no stored state.
//
// The zero Grid has no slots.
type Grid struct {
	anchor time.Time
	every  time.Duration
}

// NewGrid returns the grid of the slots at the time of day at (an offset from
// 00:00 UTC) plus whole multiples of every. It refuses an at outside one day
// and an every under one second.
func NewGrid(at, every time.Duration) (Grid, error) {
	if at < 0 || at >= day {
		return Grid{}, &gridError{field: "at", value: at}
	}
	if every < minEvery {
		return Grid{}, &gridError{field: "every", value: every}
	}
	return Grid{anchor: time.Unix(0, 0).UTC().Add(at), every: every}, nil
}

// Due returns the newest slot at or before now, in UTC. The schedule is due
// while that slot has no finished run record. However many slots passed since
// the last run, only this one is due, so a gap gives one run and the runs
// after it stay on the grid.
//
// The zero Grid returns the zero time.
func (g Grid) Due(now time.Time) time.Time {
	if g.every <= 0 {
		return time.Time{}
	}
	return g.anchor.Add(time.Duration(g.index(now)) * g.every)
}

// Missed returns how many slots lie strictly between last, the due time of
// the newest finished run, and due: the slots that get no run of their own. It
// is 0 when due directly follows last, and when last is zero (no run yet).
func (g Grid) Missed(last, due time.Time) int {
	if g.every <= 0 || last.IsZero() || !last.Before(due) {
		return 0
	}
	return int(max(g.index(due)-g.index(last)-1, 0))
}

// index returns the number of the newest slot at or before t, counted from
// the anchor and negative before it.
func (g Grid) index(t time.Time) int64 {
	offset := t.Sub(g.anchor)
	n := int64(offset / g.every)
	if offset%g.every < 0 {
		n--
	}
	return n
}
