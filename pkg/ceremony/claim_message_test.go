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

package ceremony

import (
	"bytes"
	"context"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/authfactors/mtls"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestClaim_SignatureIsDomainSeparated: the claim proof is a signature by
// the holder's certificate key, and so is the mtls quorum factor's answer.
// Over the same raw bytes, a signature obtained for one could be presented
// for the other. The claim therefore signs a message of its own --
// "qrdb/share-claim/v1", the scope, the holder and the nonce -- and a
// signature over the bare nonce, or over another scope's or holder's claim
// message, is refused.
func TestClaim_SignatureIsDomainSeparated(t *testing.T) {
	ctx := context.Background()
	e := newHolderEnv(t, 2, 2)
	a, b := newHolder(t, "alice", ""), newHolder(t, "bob", "")
	e.register(seal.DomainUnseal, a, b)
	_, err := e.barrier.InitializeShamir(ctx, "")
	require.NoError(t, err)

	label := ScopeSystem.ClaimLabel()
	for name, sign := range map[string]func(nonce []byte) ([]byte, error){
		"the bare nonce": func(nonce []byte) ([]byte, error) {
			return mtls.SignNonce(a.certKey, nonce)
		},
		"another scope's claim": func(nonce []byte) ([]byte, error) {
			return SignShareClaim(a.certKey, ScopeRecovery.ClaimLabel(), "alice", nonce)
		},
		"another holder's claim": func(nonce []byte) ([]byte, error) {
			return SignShareClaim(a.certKey, label, "bob", nonce)
		},
	} {
		ch, err := e.svc.BeginClaimShare(ctx, seal.DomainUnseal, "alice", a.thumb)
		require.NoError(t, err)
		sig, err := sign(ch.Nonce)
		require.NoError(t, err)
		_, err = e.svc.CompleteClaimShare(ctx, seal.DomainUnseal, "alice", hex.EncodeToString(ch.Nonce), sig, a.thumb)
		assert.ErrorIs(t, err, ErrChallengeVerificationFailed, name)
	}

	ch, err := e.svc.BeginClaimShare(ctx, seal.DomainUnseal, "alice", a.thumb)
	require.NoError(t, err)
	sig, err := SignShareClaim(a.certKey, label, "alice", ch.Nonce)
	require.NoError(t, err)
	res, err := e.svc.CompleteClaimShare(ctx, seal.DomainUnseal, "alice", hex.EncodeToString(ch.Nonce), sig, a.thumb)
	require.NoError(t, err)
	assert.NotEmpty(t, res.Envelope)
}

// TestShareClaimMessage_Encoding pins the signed message: the context, the
// scope label, the holder and the nonce, NUL-separated, so no two distinct
// claims share a message.
func TestShareClaimMessage_Encoding(t *testing.T) {
	nonce := []byte{1, 2, 3}
	msg := ShareClaimMessage("database:orders", "alice", nonce)
	want := append([]byte("qrdb/share-claim/v1\x00database:orders\x00alice\x00"), nonce...)
	assert.Equal(t, want, msg)
	assert.False(t, bytes.Equal(ShareClaimMessage("system", "alice", nonce), ShareClaimMessage("recovery", "alice", nonce)))

	assert.Equal(t, "system", ScopeSystem.ClaimLabel())
	assert.Equal(t, "recovery", ScopeRecovery.ClaimLabel())
	assert.Equal(t, "tenant:acme", ScopeTenant("acme").ClaimLabel())
	assert.Equal(t, "database:orders", ScopeDatabase("acme", "orders").ClaimLabel())
	assert.Equal(t, ScopeDatabase("acme", "orders").ClaimLabel(), DatabaseClaimLabel("orders"))
}
