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

package sdk_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// This file is deliberately in the EXTERNAL test package (sdk_test), for
// the same reason types_dao_reexport_test.go is: an identifier missing
// from the re-export fails to COMPILE here exactly as it would for a real
// consumer (go-xkms).

// TestSDK_TokenBucketOptionsCrossTheBoundaryUnderTheRateLimitPrefix proves
// sdk.WithRateLimitIdleTTL and sdk.WithRateLimitSweepInterval -- NOT the
// upstream pkg/ratelimit.WithIdleTTL/WithSweepInterval names, which name no
// rate-limiting concept on their own and would read as belonging to
// whichever other subsystem's idle-eviction option gets added next to the
// SDK root -- construct a working sdk.TokenBucketLimiter.
func TestSDK_TokenBucketOptionsCrossTheBoundaryUnderTheRateLimitPrefix(t *testing.T) {
	limiter := sdk.NewTokenBucketLimiter(
		sdk.WithRateLimitIdleTTL(time.Minute),
		sdk.WithRateLimitSweepInterval(time.Millisecond),
	)
	require.NotNil(t, limiter)
	defer func() { require.NoError(t, limiter.Close()) }()

	var limiterIface sdk.RateLimiter = limiter
	allowed, _ := limiterIface.Allow("k", sdk.RateLimitPolicy{RatePerSecond: 1, Burst: 1})
	require.True(t, allowed, "a fresh bucket must admit its first request")
}
