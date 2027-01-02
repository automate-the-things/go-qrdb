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

// TestSelectWithUpdateOnASlowServer runs TestSelectWithUpdate as a server
// makes it run that takes longer than a second for every statement: the wall
// clock its connection reads moves on by that much each time it is read.
func TestSelectWithUpdateOnASlowServer(t *testing.T) {
	var reads atomic.Int64
	began := time.Now()
	slow, err := OpenTestConnection(&gorm.Config{NowFunc: func() time.Time {
		return began.Add(time.Duration(reads.Add(1)) * 1100 * time.Millisecond)
	}})
	if err != nil {
		t.Fatalf("OpenTestConnection: %v", err)
	}
	if sqlDB, err := slow.DB(); err == nil {
		defer func() { _ = sqlDB.Close() }()
	}

	first, second := slow.NowFunc(), slow.NowFunc()
	if second.Sub(first) < time.Second {
		t.Errorf("any other test must read the wall clock, got %v and then %v", first, second)
	}

	shared := DB
	DB = slow
	defer func() { DB = shared }()
	t.Run("TestSelectWithUpdate", TestSelectWithUpdate)
}
