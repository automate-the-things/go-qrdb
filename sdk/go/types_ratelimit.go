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

package sdk

import (
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

// ---------------------------------------------------------------------------
// Centralized request-throttling (go-qrdb#398, go-qrdb#201)
//
// A module declares a Policy for a permission once, in a Registry, and the
// auth middleware enforces it at the one place every transport already
// funnels through to authorize a request -- identically on REST, gRPC, the
// unix-socket gRPC listener, native QUIC, and MCP. Re-exported so go-xkms
// can retire its own fourteen independent limiter implementations in favour
// of this one without importing pkg/ratelimit directly.
// ---------------------------------------------------------------------------

// RateLimitPolicy declares a token-bucket rate limit for one permission:
// tokens are added continuously at RatePerSecond, up to a maximum of Burst
// held at once.
type RateLimitPolicy = ratelimit.Policy

// RateLimiter enforces per-key request throttling under a RateLimitPolicy.
// NewTokenBucketLimiter constructs the built-in implementation.
type RateLimiter = ratelimit.Limiter

// RateLimitRegistry is the single-source per-permission RateLimitPolicy
// declaration a module registers into with Register, and the auth
// middleware reads from via WithRateLimitPolicies (sdk/go/node) /
// wiring.AuthMiddlewareConfig.RateLimitPolicies.
type RateLimitRegistry = ratelimit.Registry

// NewRateLimitRegistry creates an empty RateLimitRegistry.
var NewRateLimitRegistry = ratelimit.NewRegistry

// TokenBucketLimiter is the built-in RateLimiter: a token bucket per key,
// swept for idle entries so a caller that stops making requests does not
// hold memory forever. It holds at most 65536 keys: past that a new key takes
// the place of a bucket close to full again, whose key then starts over at a
// full burst, so a flood of forged keys costs a fixed amount of memory.
type TokenBucketLimiter = ratelimit.TokenBucketLimiter

// NewTokenBucketLimiter constructs a TokenBucketLimiter.
var NewTokenBucketLimiter = ratelimit.NewTokenBucketLimiter

// TokenBucketOption configures a TokenBucketLimiter at construction.
type TokenBucketOption = ratelimit.TokenBucketOption

// WithRateLimitIdleTTL overrides how long an idle key's bucket is retained
// before the limiter's sweep reclaims it.
//
// Re-exported under the RateLimit prefix, not the upstream WithIdleTTL name:
// "idle TTL" names no rate-limiting concept on its own, and a bare
// WithIdleTTL at the SDK root reads as belonging to whichever OTHER
// subsystem's idle-eviction option gets added next.
var WithRateLimitIdleTTL = ratelimit.WithIdleTTL

// WithRateLimitSweepInterval overrides how often the limiter sweeps idle
// buckets. Re-exported under the RateLimit prefix for the same reason as
// WithRateLimitIdleTTL.
var WithRateLimitSweepInterval = ratelimit.WithSweepInterval
