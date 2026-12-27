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

import "time"

// withSweepTicks drives the reaper from ticks instead of a wall-clock ticker,
// so a test can trigger a sweep explicitly rather than sleep until one
// happens.
func withSweepTicks(ticks <-chan time.Time) TokenBucketOption {
	return func(l *TokenBucketLimiter) {
		l.ticks = ticks
	}
}
