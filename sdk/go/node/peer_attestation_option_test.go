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

package node

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// passingVerifier is never consulted by these tests; the gate only has to be
// constructible.
type passingVerifier struct{}

func (passingVerifier) VerifyPeer(_ context.Context, p auth.AttestedPeer) (*auth.PeerAttestation, error) {
	return &auth.PeerAttestation{PeerThumbprint: p.Thumbprint, CollectedAt: time.Now(), Passed: true}, nil
}

// The option carries the gate from the node constructor toward
// wiring.AuthMiddlewareConfig.PeerAttestation (go-qrdb#278); that the wiring
// installs it is pinned in pkg/auth/wiring.
func TestWithPeerAttestationGate_SetsOption(t *testing.T) {
	gate, err := middleware.NewPeerAttestationGate(passingVerifier{}, middleware.PeerAttestationPolicy{
		Permissions:    []permission.Permission{permission.KVGet},
		MaxEvidenceAge: time.Minute,
	})
	require.NoError(t, err)
	o := &nodeOptions{}
	WithPeerAttestationGate(gate)(o)
	assert.Same(t, gate, o.peerAttestation)
}
