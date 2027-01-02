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
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// The attested-caller gate as it is WIRED (go-qrdb#278): the middleware tests
// prove what the gate does; this proves BuildAuthMiddleware -- the one
// constructor qrdbd and the SDK node share -- installs it.

// refusingVerifier cannot decide, which the gate must treat as a refusal.
type refusingVerifier struct{ calls int }

func (v *refusingVerifier) VerifyPeer(context.Context, auth.AttestedPeer) (*auth.PeerAttestation, error) {
	v.calls++
	return nil, errors.New("evidence cache unavailable")
}

func TestBuildAuthMiddleware_PeerAttestationGateInstalled(t *testing.T) {
	v := &refusingVerifier{}
	gate, err := middleware.NewPeerAttestationGate(v, middleware.PeerAttestationPolicy{
		Permissions:    []permission.Permission{permission.AdminStatus},
		MaxEvidenceAge: time.Minute,
	})
	require.NoError(t, err)

	mw, err := BuildAuthMiddleware(AuthMiddlewareConfig{
		Enabled:         true,
		RoleService:     adminRoleService(),
		UserService:     &fakeUserService{},
		PeerAttestation: gate,
	})
	require.NoError(t, err)

	ctx := auth.WithIdentity(context.Background(), adminIdentity())
	err = mw.AuthorizeTenant(ctx, tenantid.System, permission.AdminStatus)
	var refusal *middleware.PeerAttestationRefusedError
	require.True(t, errors.As(err, &refusal), "err = %v, want the gate's refusal", err)
	// No certificate on this context: refused before the verifier is asked.
	assert.Equal(t, middleware.PeerAttestationNoPeerCertificate, refusal.Reason)
}

func TestBuildAuthMiddleware_NoPeerAttestationGateGatesNothing(t *testing.T) {
	mw, err := BuildAuthMiddleware(AuthMiddlewareConfig{
		Enabled:     true,
		RoleService: adminRoleService(),
		UserService: &fakeUserService{},
	})
	require.NoError(t, err)
	ctx := auth.WithIdentity(context.Background(), adminIdentity())
	assert.NoError(t, mw.AuthorizeTenant(ctx, tenantid.System, permission.AdminStatus))
}
