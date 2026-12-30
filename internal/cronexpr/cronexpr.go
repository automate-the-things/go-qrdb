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

// Package cronexpr reads a crontab schedule and answers which of its slots is
// due and how many were missed (docs/plans/3120.md, design 2).
//
// A schedule is the five time fields of POSIX crontab (IEEE Std 1003.1-2024):
// minute, hour, day of month, month and day of week, with 0 for Sunday. It is
// always in UTC, so a slot is the same instant on every member of a cluster,
// and every member computes the same slots with no stored state.
//
// It differs from POSIX in two places, as the parser does:
//
//   - A step is accepted: "*/6", "10-40/15", and "5/20" for "5-59/20". In a
//     day field a step above 1 is a restriction, as a list is.
//   - The month always restricts. "0 2 * 6 1" is the Mondays of June, where
//     POSIX says every day of June and every Monday. When day of month and day
//     of week are both restricted, a day of the month that matches either is
//     due, as in POSIX.
package cronexpr

import (
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

// element is a number, a range or a step.
const element = `(?:\*/\d+|\d+(?:-\d+)?(?:/\d+)?)`

var (
	// parser reads the five fields.
	parser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)

	// field is the form of one field. The parser takes more than that: names,
	// "?", and empty list elements, which it drops ("," is a field that never
	// matches).
	field = regexp.MustCompile(`^(?:\*|` + element + `(?:,` + element + `)*)$`)

	// fieldNames names the fields in their order.
	fieldNames = [...]string{"minute", "hour", "day of month", "month", "day of week"}

	// leapYear is the start of a year that has every day a schedule can name.
	leapYear = time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
)

// Schedule is a crontab schedule in UTC that comes due. Parse makes one. It is
// safe for concurrent use.
type Schedule struct {
	spec cron.Schedule
}

// Parse reads a schedule of five fields separated by blanks. An expression of
// any other form is a *SyntaxError, a descriptor ("@daily") and a time zone
// prefix ("TZ=UTC") among them. One that matches no day is a *NeverDueError.
func Parse(expr string) (*Schedule, error) {
	fields := strings.FieldsFunc(expr, func(r rune) bool { return r == ' ' || r == '\t' })
	if len(fields) > 0 {
		switch first := fields[0]; {
		case strings.HasPrefix(first, "@"):
			return nil, &SyntaxError{Expr: expr, Reason: "a descriptor is not accepted, give the five fields"}
		case strings.HasPrefix(first, "TZ="), strings.HasPrefix(first, "CRON_TZ="):
			return nil, &SyntaxError{Expr: expr, Reason: "a time zone is not accepted, a schedule is in UTC"}
		}
	}
	if len(fields) != len(fieldNames) {
		return nil, &SyntaxError{Expr: expr, Reason: "want 5 fields, got " + strconv.Itoa(len(fields))}
	}
	for i, f := range fields {
		if !field.MatchString(f) {
			return nil, &SyntaxError{Expr: expr, Reason: fieldNames[i] + " " + strconv.Quote(f) +
				" is not *, or a list of numbers, ranges and steps"}
		}
	}

	spec, err := parser.Parse(strings.Join(fields, " "))
	if err != nil {
		return nil, &SyntaxError{Expr: expr, Reason: "invalid field", Err: err}
	}
	if spec.Next(leapYear).IsZero() {
		return nil, &NeverDueError{Expr: expr}
	}
	return &Schedule{spec: spec}, nil
}

// Newest returns the newest slot at or before t, in UTC.
func (s *Schedule) Newest(t time.Time) time.Time {
	t = t.UTC()
	span := time.Minute
	slot := s.next(t.Add(-span))
	for slot.After(t) {
		span *= 2
		slot = s.next(t.Add(-span))
	}

	// slot is at or before t, and no slot lies after end and at or before t.
	// Each step moves slot on and halves what is between the two.
	end := t
	for {
		following := s.next(slot)
		if following.After(t) {
			return slot
		}
		middle := slot.Add(end.Sub(slot) / 2)
		if later := s.next(middle); later.After(t) {
			slot, end = following, middle
		} else {
			slot = later
		}
	}
}

// Missed returns how many slots lie after last and before due, neither
// included: with last the slot that ran last and due the slot that runs now,
// the slots that had no run. A zero last is a schedule that has never run,
// which missed none.
func (s *Schedule) Missed(last, due time.Time) int {
	if last.IsZero() {
		return 0
	}
	missed := 0
	for slot := s.next(last.UTC()); slot.Before(due); slot = s.next(slot) {
		missed++
	}
	return missed
}

// next returns the first slot after t, which is in UTC.
func (s *Schedule) next(t time.Time) time.Time {
	for {
		if slot := s.spec.Next(t); !slot.IsZero() {
			return slot
		}
		// The parser's schedule looks no further than the end of the fifth
		// year after t, and 29 February can be eight years away (2096 to 2104).
		t = time.Date(t.Year()+5, time.December, 31, 23, 59, 0, 0, time.UTC)
	}
}
