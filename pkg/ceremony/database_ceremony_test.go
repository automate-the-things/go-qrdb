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
	"encoding/hex"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/authfactors/mtls"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestDatabaseCeremony_HolderLifecycle drives a database barrier's holders
// through the one holder engine: enrolment as holders of the database's tenant,
// distribution, claim, and a quorum seal and unseal.
func TestDatabaseCeremony_HolderLifecycle(t *testing.T) {
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	barrier := shamirBarrier(t, backend, 2, 2)
	svc, err := NewDatabaseCeremonyService("acme", "orders", backend, HolderDeps{TrustDomain: testTrustDomain, CA: testCA(t), Factors: testFactors(t)}, testLogger())
	require.NoError(t, err)
	barrier.SetCeremonyDistributor(svc)
	barrier.SetHolderVerifier(svc)

	a, b := newHolder(t, "alice", ""), newHolder(t, "bob", seal.RoleCustodian)
	for _, h := range []*testHolder{a, b} {
		res, err := svc.RegisterOfficer(ctx, h.request("db-admin"))
		require.NoError(t, err)
		h.recordCert(t, res.CertPEM)
		cert, err := mtls.ParseCertificatePEM(res.CertPEM)
		require.NoError(t, err)
		assert.Equal(t, "acme", cert.Subject.OrganizationalUnit[0], "a database holder's identity is in the database's tenant")
		_, isHolder := auth.HolderProfile(cert)
		assert.True(t, isHolder, "a database holder's certificate is a holder certificate")
		assert.Equal(t, []string{"spiffe://acme/user/" + h.username}, uriStrings(cert),
			"a holder certificate's one SAN is its agreeing tenant SPIFFE ID")
	}
	_, err = barrier.InitializeShamir(ctx, seal.FactorPolicyDesignated)
	require.NoError(t, err)

	for _, h := range []*testHolder{a, b} {
		ch, err := svc.BeginClaimShare(ctx, h.username, h.thumb)
		require.NoError(t, err)
		sig, err := SignShareClaim(h.certKey, DatabaseClaimLabel("orders"), h.username, ch.Nonce)
		require.NoError(t, err)
		res, err := svc.CompleteClaimShare(ctx, h.username, hex.EncodeToString(ch.Nonce), sig, h.thumb)
		require.NoError(t, err)
		h.envelope = res.Envelope
	}

	submit := func(op seal.QuorumOp, h *testHolder) (*seal.QuorumOutcome, error) {
		ch, err := svc.BeginQuorum(ctx, barrier, op, h.username, "")
		if err != nil {
			return nil, err
		}
		return barrier.SubmitHolderShare(ctx, &seal.HolderSubmission{
			Domain: seal.DomainUnseal, Op: op, Holder: h.username,
			Proof: seal.HolderProof{ChallengeID: ch.ChallengeID, Factor: ch.Factor, Response: h.answer(t, ch)},
			Share: h.openShare(t),
		})
	}
	_, err = submit(seal.OpSeal, a)
	require.NoError(t, err)
	out, err := submit(seal.OpSeal, b)
	require.NoError(t, err)
	require.True(t, out.Complete)
	require.True(t, barrier.IsSealed())

	_, err = submit(seal.OpUnseal, b)
	require.NoError(t, err)
	out, err = submit(seal.OpUnseal, a)
	require.NoError(t, err)
	assert.True(t, out.Complete)
	assert.False(t, barrier.IsSealed())

	svc.Cleanup()
}

// TestDatabaseCeremony_ScopesAreDistinct pins that a database's holder
// registry is its own: a holder enrolled for one database is unknown to the
// tenant's barrier and to another database, even over the same storage.
func TestDatabaseCeremony_ScopesAreDistinct(t *testing.T) {
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	deps := HolderDeps{TrustDomain: testTrustDomain, CA: testCA(t)}
	orders, err := NewDatabaseCeremonyService("acme", "orders", backend, deps, testLogger())
	require.NoError(t, err)
	billing, err := NewDatabaseCeremonyService("acme", "billing", backend, deps, testLogger())
	require.NoError(t, err)
	tenant, err := NewTenantCeremonyService("acme", backend, deps, testLogger())
	require.NoError(t, err)

	a := newHolder(t, "alice", "")
	_, err = orders.RegisterOfficer(ctx, a.request("db-admin"))
	require.NoError(t, err)

	for name, svc := range map[string]*ScopedCeremonyService{"billing": billing, "tenant": tenant} {
		list, err := svc.ListOfficers(ctx)
		require.NoError(t, err, name)
		assert.Empty(t, list, "%s sees another scope's holder", name)
	}
	list, err := orders.ListOfficers(ctx)
	require.NoError(t, err)
	assert.Len(t, list, 1)
}

// TestDatabaseCeremony_ConstructorRefusals covers the constructor checks.
func TestDatabaseCeremony_ConstructorRefusals(t *testing.T) {
	deps := HolderDeps{TrustDomain: testTrustDomain, CA: testCA(t)}
	backend := seal.NewMemoryBackend()
	_, err := NewDatabaseCeremonyService("", "orders", backend, deps, testLogger())
	assert.ErrorIs(t, err, ErrEmptyTenantID)
	_, err = NewDatabaseCeremonyService("acme", "", backend, deps, testLogger())
	assert.ErrorIs(t, err, ErrEmptyDatabase)
	_, err = NewDatabaseCeremonyService("acme", "orders", nil, deps, testLogger())
	assert.ErrorIs(t, err, ErrNilBackend)
	// A nil CA is accepted: only enrolment and sign-csr need it (CA m829).
	_, err = NewDatabaseCeremonyService("acme", "orders", backend, HolderDeps{}, testLogger())
	assert.NoError(t, err)
	_, err = NewDatabaseCeremonyService("acme", "orders", backend, deps, nil)
	assert.ErrorIs(t, err, ErrNilLogger)
}

// TestScopeDatabase pins the database scope's registry prefix and its names.
func TestScopeDatabase(t *testing.T) {
	s := ScopeDatabase("acme", "orders")
	assert.Equal(t, "ceremony/tenants/acme/databases/orders/officers/", s.StoragePrefix())
	assert.Equal(t, "database:acme/orders", s.String())
	assert.Equal(t, slog.KindGroup, s.LogValue().Kind())
	assert.NotEqual(t, ScopeTenant("acme").StoragePrefix(), s.StoragePrefix())
}
