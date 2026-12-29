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

package replicaforward

import (
	"context"
	"math/rand/v2"
	"time"
)

// The schedule a forward reconnects to a target on, on every transport: a
// gRPC channel's backoff, which the gRPC forwarder's connections use as is.
const (
	// ReconnectBaseDelay is the wait after the first failed attempt.
	ReconnectBaseDelay = 100 * time.Millisecond
	// ReconnectMultiplier grows the wait after each further failure.
	ReconnectMultiplier = 1.6
	// ReconnectJitter randomizes each wait by up to this fraction either
	// way, so forwards waiting on one target do not reconnect in step.
	ReconnectJitter = 0.2
	// ReconnectMaxDelay caps the wait.
	ReconnectMaxDelay = 2 * time.Second
)

// Reconnect makes attempts to reach a target until one reaches it, ctx
// ends, or budget has passed since the first, waiting between attempts on
// the reconnect schedule. A target that is restarting, or that fails a
// handshake under load, is thereby waited on as a gRPC channel waits on a
// reconnecting connection, rather than counted unreachable at its first
// failure. An attempt reports false only when nothing of the request left
// this node, so making it again is safe. Reconnect reports whether an
// attempt reached the target.
func Reconnect(ctx context.Context, budget time.Duration, attempt func() bool) bool {
	deadline := time.Now().Add(budget)
	delay := ReconnectBaseDelay
	for {
		if attempt() {
			return true
		}
		remaining := time.Until(deadline)
		if remaining <= 0 || ctx.Err() != nil {
			return false
		}
		timer := time.NewTimer(min(jittered(delay), remaining))
		select {
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
		delay = min(time.Duration(float64(delay)*ReconnectMultiplier), ReconnectMaxDelay)
	}
}

// jittered spreads d by up to ReconnectJitter either way.
func jittered(d time.Duration) time.Duration {
	// #nosec G404 -- backoff jitter spreads reconnects; it is not a secret.
	return time.Duration(float64(d) * (1 + ReconnectJitter*(2*rand.Float64()-1)))
}
