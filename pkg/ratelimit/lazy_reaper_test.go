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

package ratelimit

import (
	"testing"
	"time"
)

// TestTokenBucketLimiter_ReaperStartsAtFirstAllow: a limiter that never
// charged a request -- one built into a middleware whose server refused to
// start -- runs no reaper goroutine, so dropping it leaks nothing; the first
// Allow starts the reaper, and Close stops it. An Allow after Close starts
// none (#2632).
func TestTokenBucketLimiter_ReaperStartsAtFirstAllow(t *testing.T) {
	idle := NewTokenBucketLimiter()
	if idle.reaping {
		t.Fatal("a limiter that charged nothing started its reaper")
	}
	_ = idle.Close()
	idle.Allow("k", Policy{RatePerSecond: 1, Burst: 1})
	if idle.reaping {
		t.Fatal("an Allow after Close started a reaper")
	}

	used := NewTokenBucketLimiter()
	used.Allow("k", Policy{RatePerSecond: 1, Burst: 1})
	if !used.reaping {
		t.Fatal("the first Allow did not start the reaper")
	}
	_ = used.Close()
	select {
	case <-used.done:
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not stop the reaper")
	}
}
