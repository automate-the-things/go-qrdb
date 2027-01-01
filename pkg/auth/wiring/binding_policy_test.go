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
	"crypto/fips140"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// The mTLS binding posture as it is WIRED (go-qrdb#517): the middleware
// enforces it, and these prove it survives BuildAuthMiddleware, the one
// constructor qrdbd and the SDK node share.

func TestBuildAuthMiddleware_MTLSBindingPolicy(t *testing.T) {
	for name, tc := range map[string]struct {
		set  auth.MTLSBindingPolicy
		want auth.MTLSBindingPolicy
	}{
		"unset is required": {want: auth.MTLSBindingRequired},
		"enrolled reaches":  {set: auth.MTLSBindingEnrolled, want: auth.MTLSBindingEnrolled},
	} {
		t.Run(name, func(t *testing.T) {
			mw, err := BuildAuthMiddleware(AuthMiddlewareConfig{
				Enabled:           true,
				RoleService:       adminRoleService(),
				UserService:       &fakeUserService{},
				MTLSBindingPolicy: tc.set,
			})
			require.NoError(t, err)
			assert.Equal(t, tc.want, mw.MTLSBindingPolicy())
		})
	}
}

func TestBuildAuthMiddleware_StrictSeparation(t *testing.T) {
	for name, strict := range map[string]bool{"standard": false, "strict": true} {
		t.Run(name, func(t *testing.T) {
			mw, err := BuildAuthMiddleware(AuthMiddlewareConfig{
				Enabled:          true,
				RoleService:      adminRoleService(),
				UserService:      &fakeUserService{},
				StrictSeparation: strict,
			})
			require.NoError(t, err)
			assert.Equal(t, strict, mw.StrictSeparation())
		})
	}
}

func TestResolveStrictSeparation(t *testing.T) {
	for name, tc := range map[string]struct {
		fips, configured, want bool
	}{
		"standard":            {},
		"configured":          {configured: true, want: true},
		"FIPS forces strict":  {fips: true, want: true},
		"FIPS and configured": {fips: true, configured: true, want: true},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, resolveStrictSeparation(tc.fips, tc.configured))
		})
	}
	assert.True(t, ResolveStrictSeparation(true))
	assert.Equal(t, fips140.Enabled(), ResolveStrictSeparation(false))
}
