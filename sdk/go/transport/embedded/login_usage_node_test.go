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

//go:build !integration

package embedded_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// usageVerifier is a host authenticator whose answer to a valid proof the test
// sets.
type usageVerifier struct {
	hostedVerifier
	answer func(ctx context.Context, factor *auth.AuthFactor) (*transport.FactorUsage, error)
}

func (v *usageVerifier) Verify(ctx context.Context, factor *auth.AuthFactor, ch transport.VerifyChallenge) (*transport.FactorUsage, error) {
	if _, err := v.hostedVerifier.Verify(ctx, factor, ch); err != nil {
		return nil, err
	}
	return v.answer(ctx, factor)
}

// answerUsage accepts a proof with usage.
func answerUsage(usage *transport.FactorUsage) func(context.Context, *auth.AuthFactor) (*transport.FactorUsage, error) {
	return func(context.Context, *auth.AuthFactor) (*transport.FactorUsage, error) { return usage, nil }
}

// enrollPasskey records a fido2 factor with the three passkey keys, as an
// enrolment ceremony does, and returns its lookup key.
func (h *loginHost) enrollPasskey(t *testing.T, userID uint64, factorID, signCount string) []byte {
	t.Helper()
	recorder, ok := h.node.UserAuthFactorService().(service.AttestationRecorder)
	require.True(t, ok)
	credential := sha256.Sum256([]byte(factorID))
	require.NoError(t, recorder.AddAttested(tenant.WithTenantID(context.Background(), loginTenant), userID, &auth.AuthFactor{
		ID:         factorID,
		UserID:     userID,
		Type:       auth.AuthFactorFIDO2,
		Credential: credential[:],
		Metadata: map[string]string{
			auth.MetadataPasskeyPublicKey: "pQECAyYgASFYIA",
			auth.MetadataPasskeyFlags:     "69",
			auth.MetadataPasskeySignCount: signCount,
		},
	}, auth.VerifiedAttestation{Level: auth.AttestationLevelNone}))
	return credential[:]
}

// storedFactor reads a factor back from the node's factor service.
func (h *loginHost) storedFactor(t *testing.T, factorID string) *auth.AuthFactor {
	t.Helper()
	factor, err := h.node.UserAuthFactorService().Get(tenant.WithTenantID(context.Background(), loginTenant), factorID)
	require.NoError(t, err)
	return factor
}

// requireUsageRefused runs a fido2 login and requires that it is refused for
// the factor and never reaches the session issuer.
func (h *loginHost) requireUsageRefused(t *testing.T, key []byte, factorID string) {
	t.Helper()
	before := h.issuer.issuedCount()
	finished, err := h.login(t, loginTenant, transport.FactorTypeFIDO2, key)
	require.Nil(t, finished)
	var refused *transport.FactorVerificationError
	require.ErrorAs(t, err, &refused)
	require.Equal(t, factorID, refused.FactorID)
	require.Equal(t, before, h.issuer.issuedCount(), "a refused login reached the session issuer")
}

// TestFinishLogin_CounterConflictRefuses: of two sign-ins verified against the
// same passkey record, the one that writes its counter second gets no session.
func TestFinishLogin_CounterConflictRefuses(t *testing.T) {
	passkeys := &usageVerifier{hostedVerifier: hostedVerifier{typ: transport.FactorTypeFIDO2}}
	forEachLoginHost(t, []node.NodeOption{node.WithLoginFactorVerifier(passkeys)}, func(t *testing.T, h *loginHost) {
		id := h.account(t, loginTenant, "alice")
		key := h.enrollPasskey(t, id, "alice-key", "7")
		recorder, ok := h.node.UserAuthFactorService().(service.FactorUsageRecorder)
		require.True(t, ok)

		// The time is cut to what a stored record keeps of it.
		otherUse := time.Now().UTC().Round(0)
		passkeys.answer = func(_ context.Context, factor *auth.AuthFactor) (*transport.FactorUsage, error) {
			if err := recorder.RecordUsage(tenant.WithTenantID(context.Background(), loginTenant), factor, 20, otherUse); err != nil {
				return nil, err
			}
			return &transport.FactorUsage{SignCount: 8}, nil
		}
		h.requireUsageRefused(t, key, "alice-key")
		stored := h.storedFactor(t, "alice-key")
		require.Equal(t, "20", stored.Metadata[auth.MetadataPasskeySignCount])
		require.NotNil(t, stored.LastUsedAt)
		require.True(t, otherUse.Equal(*stored.LastUsedAt), "last use is %v, want the other writer's %v", stored.LastUsedAt, otherUse)

		passkeys.answer = answerUsage(&transport.FactorUsage{SignCount: 21})
		started := time.Now()
		finished, err := h.login(t, loginTenant, transport.FactorTypeFIDO2, key)
		require.NoError(t, err)
		require.NotEmpty(t, finished.Bearer)
		stored = h.storedFactor(t, "alice-key")
		require.Equal(t, "21", stored.Metadata[auth.MetadataPasskeySignCount])
		require.Equal(t, "pQECAyYgASFYIA", stored.Metadata[auth.MetadataPasskeyPublicKey])
		require.NotNil(t, stored.LastUsedAt)
		require.False(t, stored.LastUsedAt.Before(started), "last use %v was not written by this login", stored.LastUsedAt)
	})
}

// TestFinishLogin_PasskeyWithoutUsageRefused: a verifier that reports no
// counter signs nobody in with a passkey, and the other types need none.
func TestFinishLogin_PasskeyWithoutUsageRefused(t *testing.T) {
	passkeys := &usageVerifier{hostedVerifier: hostedVerifier{typ: transport.FactorTypeFIDO2}}
	cards := &usageVerifier{hostedVerifier: hostedVerifier{typ: transport.FactorTypePIV}, answer: answerUsage(nil)}
	opts := []node.NodeOption{node.WithLoginFactorVerifier(passkeys), node.WithLoginFactorVerifier(cards)}
	forEachLoginHost(t, opts, func(t *testing.T, h *loginHost) {
		id := h.account(t, loginTenant, "alice")
		passkey := h.enrollPasskey(t, id, "alice-key", "7")
		card := h.enroll(t, loginTenant, id, auth.AuthFactorPIV, "alice-card")

		// The card login below waits for its own last use, which the resolver
		// writes in the background: a last use wrongly scheduled for the
		// passkey here is written by then as well.
		passkeys.answer = answerUsage(nil)
		h.requireUsageRefused(t, passkey, "alice-key")

		finished, err := h.login(t, loginTenant, transport.FactorTypePIV, card)
		require.NoError(t, err)
		require.NotEmpty(t, finished.Bearer)
		require.Eventually(t, func() bool { return h.storedFactor(t, "alice-card").LastUsedAt != nil },
			10*time.Second, 10*time.Millisecond, "a card login never marked its factor used")

		stored := h.storedFactor(t, "alice-key")
		require.Equal(t, "7", stored.Metadata[auth.MetadataPasskeySignCount])
		require.Nil(t, stored.LastUsedAt)

		passkeys.answer = answerUsage(&transport.FactorUsage{SignCount: 8})
		finished, err = h.login(t, loginTenant, transport.FactorTypeFIDO2, passkey)
		require.NoError(t, err)
		require.NotEmpty(t, finished.Bearer)
		require.Equal(t, "8", h.storedFactor(t, "alice-key").Metadata[auth.MetadataPasskeySignCount])
	})
}

// refusingIssuer is a host session store that issues nothing while err is set.
type refusingIssuer struct {
	hostedIssuer
	err error
}

func (i *refusingIssuer) Issue(ctx context.Context, id *auth.Identity) (string, time.Time, error) {
	if i.err != nil {
		return "", time.Time{}, i.err
	}
	return i.hostedIssuer.Issue(ctx, id)
}

// TestFinishLogin_IssuanceFailureKeepsCommittedUsage: a login that fails at the
// session issuer has consumed its assertion, so the counter stays recorded.
func TestFinishLogin_IssuanceFailureKeepsCommittedUsage(t *testing.T) {
	passkeys := &usageVerifier{hostedVerifier: hostedVerifier{typ: transport.FactorTypeFIDO2}}
	issuer := &refusingIssuer{hostedIssuer: hostedIssuer{sessions: map[string]*auth.Identity{}}}
	opts := []node.NodeOption{node.WithLoginFactorVerifier(passkeys), node.WithSessionIssuer(issuer)}
	forEachLoginHost(t, opts, func(t *testing.T, h *loginHost) {
		id := h.account(t, loginTenant, "alice")
		key := h.enrollPasskey(t, id, "alice-key", "7")
		before := issuer.issuedCount()

		issuer.err = errors.New("session store unavailable")
		passkeys.answer = answerUsage(&transport.FactorUsage{SignCount: 8})
		started := time.Now()
		finished, err := h.login(t, loginTenant, transport.FactorTypeFIDO2, key)
		require.ErrorIs(t, err, issuer.err)
		require.Nil(t, finished)
		require.Equal(t, before, issuer.issuedCount())
		stored := h.storedFactor(t, "alice-key")
		require.Equal(t, "8", stored.Metadata[auth.MetadataPasskeySignCount])
		require.NotNil(t, stored.LastUsedAt)
		require.False(t, stored.LastUsedAt.Before(started), "last use %v was not written by this login", stored.LastUsedAt)

		// The next assertion is verified against the counter the failed login left.
		issuer.err = nil
		var seen string
		passkeys.answer = func(_ context.Context, factor *auth.AuthFactor) (*transport.FactorUsage, error) {
			seen = factor.Metadata[auth.MetadataPasskeySignCount]
			return &transport.FactorUsage{SignCount: 9}, nil
		}
		finished, err = h.login(t, loginTenant, transport.FactorTypeFIDO2, key)
		require.NoError(t, err)
		require.NotEmpty(t, finished.Bearer)
		require.Equal(t, "8", seen)
		require.Equal(t, "9", h.storedFactor(t, "alice-key").Metadata[auth.MetadataPasskeySignCount])
	})
}
