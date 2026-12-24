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
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/authfactors/mtls"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestQuorum_AnswerIsBoundToScopeDomainAndOp: a quorum challenge carries the
// purpose it was issued for -- scope, key domain, operation -- and the mtls
// answer signs it with the challenge ID. An answer signed over the bare
// nonce, or for another operation's purpose, does not verify, whoever's key
// made it; only the answer for exactly this challenge does.
func TestQuorum_AnswerIsBoundToScopeDomainAndOp(t *testing.T) {
	ctx := context.Background()
	e := newHolderEnv(t, 2, 2)
	a, b := newHolder(t, "alice", ""), newHolder(t, "bob", "")
	e.initShamir("", a, b)

	decoy, err := e.svc.BeginQuorum(ctx, seal.DomainUnseal, seal.OpSeal, "mallory", "")
	require.NoError(t, err)
	assert.Equal(t, "quorum:system:unseal:seal", decoy.MethodData[mtls.MethodDataPurpose], "a decoy carries the purpose too")

	for name, sign := range map[string]func(ch *QuorumChallenge) ([]byte, error){
		"the bare nonce": func(ch *QuorumChallenge) ([]byte, error) {
			return mtls.SignNonce(a.certKey, ch.Nonce)
		},
		"another operation's purpose": func(ch *QuorumChallenge) ([]byte, error) {
			return mtls.SignChallenge(a.certKey, ch.ChallengeID, "quorum:system:unseal:root-token", ch.Nonce)
		},
		"another scope's purpose": func(ch *QuorumChallenge) ([]byte, error) {
			return mtls.SignChallenge(a.certKey, ch.ChallengeID, "quorum:recovery:unseal:seal", ch.Nonce)
		},
	} {
		ch, err := e.svc.BeginQuorum(ctx, seal.DomainUnseal, seal.OpSeal, "alice", "")
		require.NoError(t, err)
		require.Equal(t, "quorum:system:unseal:seal", ch.MethodData[mtls.MethodDataPurpose])
		sig, err := sign(ch)
		require.NoError(t, err)
		_, err = e.barrier.SubmitHolderShare(ctx, &seal.HolderSubmission{
			Domain: seal.DomainUnseal, Op: seal.OpSeal, Holder: "alice",
			Proof: seal.HolderProof{ChallengeID: ch.ChallengeID, Factor: ch.Factor, Response: sig},
			Share: a.openShare(t),
		})
		var authErr *seal.HolderAuthenticationError
		require.ErrorAs(t, err, &authErr, name)
	}

	ch, err := e.svc.BeginQuorum(ctx, seal.DomainUnseal, seal.OpSeal, "alice", "")
	require.NoError(t, err)
	out, err := submitChallenge(t, e, ch, a)
	require.NoError(t, err)
	require.Equal(t, 1, out.Submitted)
}
