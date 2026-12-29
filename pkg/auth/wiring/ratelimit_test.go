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

package wiring

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestBuildAuthMiddleware_NoRateLimitPoliciesIsUnthrottled proves the
// default posture: an AuthMiddlewareConfig that never sets
// RateLimitPolicies enforces no throttling at all, identical to the
// pre-go-qrdb#201 behavior, however many times a granted permission is
// exercised.
func TestBuildAuthMiddleware_NoRateLimitPoliciesIsUnthrottled(t *testing.T) {
	mw, err := BuildAuthMiddleware(AuthMiddlewareConfig{
		Enabled:     true,
		RoleService: adminRoleService(),
		UserService: &fakeUserService{},
	})
	require.NoError(t, err)
	require.NotNil(t, mw)

	for i := 0; i < 20; i++ {
		ctx := auth.WithIdentity(context.Background(), adminIdentity())
		require.NoError(t, mw.AuthorizeTenant(ctx, tenantid.System, permission.AdminStatus))
	}
}

// TestBuildAuthMiddleware_RateLimitPoliciesEnforced proves that supplying
// RateLimitPolicies is sufficient by itself -- BuildAuthMiddleware
// constructs the production TokenBucketLimiter with no RateLimiter override
// -- and that the resulting AuthMiddleware refuses a caller past its burst
// with the transport-agnostic *middleware.RateLimitedError.
func TestBuildAuthMiddleware_RateLimitPoliciesEnforced(t *testing.T) {
	policies := ratelimit.NewRegistry()
	policies.Register(permission.AdminStatus, ratelimit.Policy{RatePerSecond: 1, Burst: 1})

	mw, err := BuildAuthMiddleware(AuthMiddlewareConfig{
		Enabled:           true,
		RoleService:       adminRoleService(),
		UserService:       &fakeUserService{},
		RateLimitPolicies: policies,
	})
	require.NoError(t, err)
	require.NotNil(t, mw)

	ctx := auth.WithIdentity(context.Background(), adminIdentity())
	require.NoError(t, mw.AuthorizeTenant(ctx, tenantid.System, permission.AdminStatus))

	ctx2 := auth.WithIdentity(context.Background(), adminIdentity())
	err = mw.AuthorizeTenant(ctx2, tenantid.System, permission.AdminStatus)
	require.Error(t, err)
	var rateLimited *middleware.RateLimitedError
	assert.True(t, errors.As(err, &rateLimited), "want *middleware.RateLimitedError, got %T: %v", err, err)
}

// TestBuildAuthMiddleware_RateLimiterOverrideIsUsed proves that a caller
// supplying its own ratelimit.Limiter (e.g. one shared with another
// subsystem) has it installed instead of a fresh TokenBucketLimiter -- the
// override, not just RateLimitPolicies, has to be threaded through.
func TestBuildAuthMiddleware_RateLimiterOverrideIsUsed(t *testing.T) {
	policies := ratelimit.NewRegistry()
	policies.Register(permission.AdminStatus, ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	spy := &spyLimiter{}

	mw, err := BuildAuthMiddleware(AuthMiddlewareConfig{
		Enabled:           true,
		RoleService:       adminRoleService(),
		UserService:       &fakeUserService{},
		RateLimitPolicies: policies,
		RateLimiter:       spy,
	})
	require.NoError(t, err)
	require.NotNil(t, mw)

	ctx := auth.WithIdentity(context.Background(), adminIdentity())
	require.NoError(t, mw.AuthorizeTenant(ctx, tenantid.System, permission.AdminStatus))

	assert.Equal(t, int32(1), spy.calls, "want the supplied limiter, not a fresh default, to have been consulted")
}

// spyLimiter is a ratelimit.Limiter that always allows, recording how many
// times it was asked -- enough to prove BuildAuthMiddleware wired the
// supplied instance through rather than constructing its own.
type spyLimiter struct {
	calls int32
}

func (s *spyLimiter) Allow(string, ratelimit.Policy) (bool, time.Duration) {
	s.calls++
	return true, 0
}

func (s *spyLimiter) Close() error { return nil }

// TestBuildAuthMiddleware_MethodRuleRefusedWithoutAuthentication: with
// authentication disabled no middleware runs, so a method rule is refused,
// naming the first method in order, rather than dropped with the middleware;
// a registry of permission rules alone still builds nothing (#2632).
func TestBuildAuthMiddleware_MethodRuleRefusedWithoutAuthentication(t *testing.T) {
	permissionOnly := ratelimit.NewRegistry()
	permissionOnly.Register(permission.AdminStatus, ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	mw, err := BuildAuthMiddleware(AuthMiddlewareConfig{RateLimitPolicies: permissionOnly})
	require.NoError(t, err)
	require.Nil(t, mw)

	policies := ratelimit.NewRegistry()
	policies.RegisterMethod("/acme.v1.Widgets/Put", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	policies.RegisterMethod("/acme.v1.Widgets/Get", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	mw, err = BuildAuthMiddleware(AuthMiddlewareConfig{RateLimitPolicies: policies})
	var e *ratelimit.UnenforcedMethodRuleError
	require.True(t, errors.As(err, &e), "err = %T(%v)", err, err)
	assert.Equal(t, "/acme.v1.Widgets/Get", e.Method)
	assert.Empty(t, e.Transport, "no listener admits through the middleware with authentication off")
	assert.Nil(t, mw)
}

// TestBuildAuthMiddleware_UnauthenticatedLeavesRegistryOpen: with
// authentication disabled and no method rule the build succeeds without
// freezing the caller's registry -- no server has started, so a later
// RegisterMethod still succeeds -- and a build after that rule joined still
// refuses it. A nil registry builds too (#2632).
func TestBuildAuthMiddleware_UnauthenticatedLeavesRegistryOpen(t *testing.T) {
	mw, err := BuildAuthMiddleware(AuthMiddlewareConfig{})
	require.NoError(t, err, "a nil registry declares no method rule")
	require.Nil(t, mw)

	policies := ratelimit.NewRegistry()
	mw, err = BuildAuthMiddleware(AuthMiddlewareConfig{RateLimitPolicies: policies})
	require.NoError(t, err)
	require.Nil(t, mw)
	require.NotPanics(t, func() {
		policies.RegisterMethod("/acme.v1.Widgets/Get", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	}, "building the disabled middleware froze the caller's registry")
	require.Contains(t, policies.MethodEntries(), "/acme.v1.Widgets/Get")

	mw, err = BuildAuthMiddleware(AuthMiddlewareConfig{RateLimitPolicies: policies})
	var e *ratelimit.UnenforcedMethodRuleError
	require.True(t, errors.As(err, &e), "err = %T(%v), want the method rule refused", err, err)
	assert.Equal(t, "/acme.v1.Widgets/Get", e.Method)
	assert.Nil(t, mw)
}
