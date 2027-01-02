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

//go:build gormconformance

package tests_test

import (
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/gorm"
)

// oneSecondTests names the upstream tests that compare timestamps of several
// statements to the second, and so hold only if all of those statements are
// stamped within one second. How long statements take says nothing about what
// these tests check, so the harness stamps them from a clock that stays
// within one second (see oneSecondClock). A test belongs here only if it
// never waits for the wall clock to move on.
var oneSecondTests = map[string]struct{}{
	"TestSelectWithUpdate": {},
}

// oneSecondClock returns a gorm NowFunc that reads now, except for a
// statement issued by one of oneSecondTests. Those get times that all lie in
// the second of the first one asked for, a millisecond apart, so that two
// statements still have different times.
func oneSecondClock(now func() time.Time) func() time.Time {
	var start atomic.Pointer[time.Time]
	var calls atomic.Int64
	return func() time.Time {
		if !calledFromOneSecondTest() {
			return now()
		}
		if start.Load() == nil {
			second := now().Truncate(time.Second)
			start.CompareAndSwap(nil, &second)
		}
		step := calls.Add(1) % int64(time.Second/time.Millisecond)
		return start.Load().Add(time.Duration(step) * time.Millisecond)
	}
}

// calledFromOneSecondTest reports whether one of oneSecondTests is on the
// calling goroutine's stack. gorm asks for the time on the goroutine that
// issues the statement.
func calledFromOneSecondTest() bool {
	pcs := make([]uintptr, 256)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])
	for {
		frame, more := frames.Next()
		if _, ok := oneSecondTests[frame.Function[strings.LastIndex(frame.Function, ".")+1:]]; ok {
			return true
		}
		if !more {
			return false
		}
	}
}

// slowServer is a connection whose wall clock moves on by more than a second
// each time it is read, as if every statement took that long.
type slowServer struct{ db *gorm.DB }

// clockRecord is a row that gorm stamps when it is written.
type clockRecord struct {
	ID        uint
	Name      string
	CreatedAt time.Time
	UpdatedAt time.Time
}

// stamps returns the times gorm gives a row when it is created and when it is
// updated after that. It builds the statements without running them, so it
// needs no table.
func stamps(db *gorm.DB) (created, updated time.Time, err error) {
	dry := db.Session(&gorm.Session{DryRun: true})
	record := clockRecord{ID: 1, Name: "created"}
	if err := dry.Create(&record).Error; err != nil {
		return time.Time{}, time.Time{}, err
	}
	created = record.UpdatedAt
	if err := dry.Model(&record).Update("name", "updated").Error; err != nil {
		return time.Time{}, time.Time{}, err
	}
	return created, record.UpdatedAt, nil
}

// TestSelectWithUpdate has the name of the upstream test, which is how
// oneSecondClock recognises its caller. The upstream test itself is not
// referred to here: this file also compiles without the fetched suite.
func (s slowServer) TestSelectWithUpdate(t *testing.T) {
	created, updated, err := stamps(s.db)
	if err != nil {
		t.Fatalf("stamps: %v", err)
	}
	if !created.Truncate(time.Second).Equal(updated.Truncate(time.Second)) {
		t.Errorf("both statements must be stamped within one second, got %v and %v", created, updated)
	}
	if !updated.After(created) {
		t.Errorf("the second statement must have a later time, got %v and %v", created, updated)
	}
}

// TestOneSecondClockOnASlowServer checks the clock OpenTestConnection gives a
// connection: the statements of TestSelectWithUpdate are stamped within one
// second however long they take, and any other test reads the wall clock.
func TestOneSecondClockOnASlowServer(t *testing.T) {
	var reads atomic.Int64
	began := time.Now()
	db, err := OpenTestConnection(&gorm.Config{NowFunc: func() time.Time {
		return began.Add(time.Duration(reads.Add(1)) * 1100 * time.Millisecond)
	}})
	if err != nil {
		t.Fatalf("OpenTestConnection: %v", err)
	}
	if sqlDB, err := db.DB(); err == nil {
		defer func() { _ = sqlDB.Close() }()
	}

	created, updated, err := stamps(db)
	if err != nil {
		t.Fatalf("stamps: %v", err)
	}
	if updated.Sub(created) < time.Second {
		t.Errorf("any other test must read the wall clock, got %v and then %v", created, updated)
	}

	t.Run("TestSelectWithUpdate", slowServer{db: db}.TestSelectWithUpdate)
}
