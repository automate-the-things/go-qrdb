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

package ratelimit_test

import (
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clock/clocktest"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

// TestWithClock_RefillFollowsTheInjectedClock: the bucket refills as the
// composer's clock advances, with no wall-clock time passing.
func TestWithClock_RefillFollowsTheInjectedClock(t *testing.T) {
	fake := clocktest.New()
	l := ratelimit.NewTokenBucketLimiter(ratelimit.WithClock(fake), ratelimit.WithSweepInterval(time.Hour))
	t.Cleanup(func() { _ = l.Close() })
	policy := ratelimit.Policy{RatePerSecond: 1, Burst: 1}

	if ok, _ := l.Allow("k", policy); !ok {
		t.Fatal("the first request was refused")
	}
	if ok, _ := l.Allow("k", policy); ok {
		t.Fatal("the second request inside the burst window was admitted")
	}
	fake.Advance(2 * time.Second)
	if ok, _ := l.Allow("k", policy); !ok {
		t.Fatal("the bucket did not refill after the injected clock advanced")
	}
}

func TestWithClock_NilKeepsTheWallClock(t *testing.T) {
	l := ratelimit.NewTokenBucketLimiter(ratelimit.WithClock(nil), ratelimit.WithSweepInterval(time.Hour))
	t.Cleanup(func() { _ = l.Close() })
	policy := ratelimit.Policy{RatePerSecond: 1, Burst: 1}

	if ok, _ := l.Allow("k", policy); !ok {
		t.Fatal("the first request was refused")
	}
	if ok, _ := l.Allow("k", policy); ok {
		t.Fatal("the second request inside the burst window was admitted")
	}
}
