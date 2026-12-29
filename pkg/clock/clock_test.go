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

package clock

import (
	"testing"
	"time"
)

// guard bounds every wait in this file so a broken clock fails the test rather
// than hanging it. It is a failure ceiling, never a value a test depends on.
const guard = 5 * time.Second

func TestReal_NowTracksTheTimePackage(t *testing.T) {
	before := time.Now()
	got := Real().Now()
	after := time.Now()
	if got.Before(before) || got.After(after) {
		t.Fatalf("Now() = %v, want within [%v, %v]", got, before, after)
	}
}

func TestReal_SinceAndUntilAreSignedByDirection(t *testing.T) {
	c := Real()
	if d := c.Since(time.Now().Add(-time.Hour)); d < time.Hour {
		t.Errorf("Since(an hour ago) = %v, want at least an hour", d)
	}
	if d := c.Until(time.Now().Add(time.Hour)); d <= 0 || d > time.Hour {
		t.Errorf("Until(in an hour) = %v, want in (0, 1h]", d)
	}
	if d := c.Until(time.Now().Add(-time.Hour)); d >= 0 {
		t.Errorf("Until(an hour ago) = %v, want negative", d)
	}
}

func TestReal_SleepWaitsAtLeastTheDuration(t *testing.T) {
	const d = 2 * time.Millisecond
	start := time.Now()
	Real().Sleep(d)
	if elapsed := time.Since(start); elapsed < d {
		t.Fatalf("Sleep(%v) returned after %v", d, elapsed)
	}
}

func TestReal_AfterDelivers(t *testing.T) {
	select {
	case <-Real().After(time.Millisecond):
	case <-time.After(guard):
		t.Fatal("After never fired")
	}
}

func TestReal_TimerFiresStopsAndResets(t *testing.T) {
	timer := Real().NewTimer(time.Hour)
	if !timer.Stop() {
		t.Fatal("Stop on an armed timer = false, want true")
	}
	if timer.Stop() {
		t.Fatal("Stop on a stopped timer = true, want false")
	}
	if timer.Reset(time.Millisecond) {
		t.Fatal("Reset on a stopped timer = true, want false")
	}
	select {
	case <-timer.C():
	case <-time.After(guard):
		t.Fatal("reset timer never fired")
	}
}

func TestReal_TickerTicksAndResets(t *testing.T) {
	ticker := Real().NewTicker(time.Hour)
	defer ticker.Stop()
	ticker.Reset(time.Millisecond)
	for range 2 {
		select {
		case <-ticker.C():
		case <-time.After(guard):
			t.Fatal("reset ticker never ticked")
		}
	}
}
