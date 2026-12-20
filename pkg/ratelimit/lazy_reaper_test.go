// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
