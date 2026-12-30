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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// tenantRecoveryEnv is a system-managed tenant barrier (no Shamir unseal
// domain) with its tenant ceremony service, as TenantService builds it:
// the service's holder records live in the barrier itself.
type tenantRecoveryEnv struct {
	t       *testing.T
	deps    HolderDeps
	barrier *seal.StorageBarrier
	svc     *ScopedCeremonyService
}

func newTenantRecoveryEnv(t *testing.T) *tenantRecoveryEnv {
	t.Helper()
	ctx := context.Background()
	b := testBarrier(t)
	require.NoError(t, b.Initialize(ctx, seal.MustCredentials(ctx, []byte("test-master-password"))))
	e := &tenantRecoveryEnv{t: t, deps: HolderDeps{TrustDomain: testTrustDomain, CA: testCA(t), Factors: testFactors(t)}, barrier: b}
	e.svc = e.service(b)
	return e
}

func (e *tenantRecoveryEnv) service(b *seal.StorageBarrier) *ScopedCeremonyService {
	e.t.Helper()
	svc, err := NewTenantCeremonyService("acme", b, e.deps, testLogger())
	require.NoError(e.t, err)
	b.SetCeremonyDistributor(svc)
	b.SetHolderVerifier(svc)
	return svc
}

// register enrols holders as recovery holders, recording their certificates.
func (e *tenantRecoveryEnv) register(holders ...*testHolder) {
	e.t.Helper()
	for _, h := range holders {
		res, err := e.svc.RegisterRecoveryOfficer(context.Background(), h.request("admin"))
		require.NoError(e.t, err, h.username)
		h.recordCert(e.t, res.CertPEM)
	}
}

// claim runs h's recovery claim handshake, signed for the scope labelled
// label.
func (e *tenantRecoveryEnv) claim(h *testHolder, label string) (*ShareClaimResult, error) {
	e.t.Helper()
	ctx := context.Background()
	ch, err := e.svc.BeginClaimRecoveryShare(ctx, h.username, h.thumb)
	require.NoError(e.t, err, h.username)
	sig, err := SignShareClaim(h.certKey, label, h.username, ch.Nonce)
	require.NoError(e.t, err)
	return e.svc.CompleteClaimRecoveryShare(ctx, h.username, hex.EncodeToString(ch.Nonce), sig, h.thumb)
}

func (e *tenantRecoveryEnv) registerAndClaim(holders ...*testHolder) {
	e.t.Helper()
	e.register(holders...)
	_, err := e.svc.GenerateRecoveryKeys(context.Background(), e.barrier, 2, "")
	require.NoError(e.t, err)
	for _, h := range holders {
		res, err := e.claim(h, TenantRecoveryClaimLabel("acme"))
		require.NoError(e.t, err, h.username)
		h.envelope = res.Envelope
	}
}

func submitRecovery(t *testing.T, svc *ScopedCeremonyService, b *seal.StorageBarrier, h *testHolder) (*seal.QuorumOutcome, error) {
	t.Helper()
	ctx := context.Background()
	ch, err := svc.BeginQuorum(ctx, b, seal.OpRecover, h.username, "")
	if err != nil {
		return nil, err
	}
	return b.SubmitHolderShare(ctx, &seal.HolderSubmission{
		Domain: seal.DomainRecovery,
		Op:     seal.OpRecover,
		Holder: h.username,
		Proof:  seal.HolderProof{ChallengeID: ch.ChallengeID, Factor: ch.Factor, Response: h.answer(t, ch)},
		Share:  h.openShare(t),
	})
}

// A tenant barrier's recovery holders are registered and claimed through
// its tenant ceremony service, the recovery keyring it exports opens on a
// fresh barrier, and the holders' recovery quorum unseals it there.
func TestTenantRecovery_HoldersRecoverAnImportedKeyring(t *testing.T) {
	ctx := context.Background()
	e := newTenantRecoveryEnv(t)
	r1, r2, r3 := newHolder(t, "rec-1", seal.RoleCustodian), newHolder(t, "rec-2", seal.RoleCustodian), newHolder(t, "rec-3", seal.RoleCustodian)
	e.registerAndClaim(r1, r2, r3)

	unseal, err := e.svc.ListOfficers(ctx)
	require.NoError(t, err)
	assert.Empty(t, unseal, "recovery holders are not unseal holders")
	recovery, err := e.svc.ListRecoveryOfficers(ctx)
	require.NoError(t, err)
	assert.Len(t, recovery, 3)

	ct, err := e.barrier.Encrypt([]byte("tenant row"))
	require.NoError(t, err)
	blob, err := e.barrier.ExportRecoveryKeyring(ctx)
	require.NoError(t, err)

	dst := testBarrier(t)
	require.NoError(t, dst.ImportRecoveryKeyring(ctx, blob))
	require.True(t, dst.IsSealed())
	svc2 := e.service(dst)

	_, err = submitRecovery(t, svc2, dst, r1)
	require.NoError(t, err)
	out, err := submitRecovery(t, svc2, dst, r3)
	require.NoError(t, err)
	assert.True(t, out.Complete)
	require.False(t, dst.IsSealed(), "the recovery quorum did not unseal the imported tenant barrier")
	pt, err := dst.Decrypt(ct)
	require.NoError(t, err)
	assert.Equal(t, "tenant row", string(pt))
}

// A recovery quorum on a tenant with no recovery holders, and on a database
// barrier, which has no recovery domain, is refused with a typed error.
func TestTenantRecovery_RefusedWithoutRecoveryDomain(t *testing.T) {
	ctx := context.Background()
	e := newTenantRecoveryEnv(t)
	h := newHolder(t, "rec-1", seal.RoleCustodian)
	_, err := e.svc.BeginQuorum(ctx, e.barrier, seal.OpRecover, h.username, "")
	require.ErrorIs(t, err, seal.ErrHolderRosterMissing)
	_, err = e.svc.GenerateRecoveryKeys(ctx, e.barrier, 2, "")
	require.ErrorIs(t, err, ErrInsufficientOfficers, "no recovery holders to split to")
	_, err = e.svc.GenerateRecoveryKeys(ctx, nil, 2, "")
	require.ErrorIs(t, err, ErrNilBackend)

	dbBarrier := testBarrier(t)
	db, err := NewDatabaseCeremonyService("acme", "orders", dbBarrier, e.deps, testLogger())
	require.NoError(t, err)
	roster := seal.NewHolderRoster(seal.DomainRecovery, "", 2)
	for name, call := range map[string]func() error{
		"register":       func() error { _, err := db.RegisterRecoveryOfficer(ctx, h.request("admin")); return err },
		"list":           func() error { _, err := db.ListRecoveryOfficers(ctx); return err },
		"begin claim":    func() error { _, err := db.BeginClaimRecoveryShare(ctx, "rec-1", ""); return err },
		"complete claim": func() error { _, err := db.CompleteClaimRecoveryShare(ctx, "rec-1", "00", nil, ""); return err },
		"generate":       func() error { _, err := db.GenerateRecoveryKeys(ctx, dbBarrier, 2, ""); return err },
		"begin quorum":   func() error { _, err := db.BeginQuorum(ctx, dbBarrier, seal.OpRecover, "rec-1", ""); return err },
		"roster":         func() error { _, err := db.PrepareRoster(ctx, seal.DomainRecovery, 2, "", nil); return err },
		"distribute":     func() error { _, err := db.Distribute(ctx, nil, roster, nil); return err },
		"committed":      func() error { return db.Committed(ctx, roster, nil) },
		"admit":          func() error { return db.AdmitSubmission(ctx, seal.DomainRecovery) },
		"verify": func() error {
			return db.VerifyHolder(ctx, seal.DomainRecovery, seal.OpRecover, "rec-1", roster, nil, seal.HolderProof{})
		},
	} {
		t.Run(name, func(t *testing.T) {
			var invalid *seal.QuorumOpInvalidError
			require.ErrorAs(t, call(), &invalid)
			assert.Equal(t, seal.DomainRecovery, invalid.Domain)
			if name == "begin quorum" || name == "verify" {
				assert.Equal(t, seal.OpRecover, invalid.Op, "the refusal names the operation")
			}
		})
	}
	db.Cleanup()
}

// A domain that is neither unseal nor recovery, and a missing roster, are
// refused on a tenant barrier too: neither falls through to a holder set.
func TestTenantRecovery_UnknownDomainAndMissingRosterRefused(t *testing.T) {
	ctx := context.Background()
	e := newTenantRecoveryEnv(t)
	var invalid *seal.QuorumOpInvalidError
	for _, domain := range []seal.QuorumDomain{"", "other"} {
		_, err := e.svc.PrepareRoster(ctx, domain, 2, "", nil)
		require.ErrorAs(t, err, &invalid)
		require.ErrorAs(t, e.svc.AdmitSubmission(ctx, domain), &invalid)
	}
	_, err := e.svc.BeginQuorum(ctx, e.barrier, "other", "rec-1", "")
	require.ErrorAs(t, err, &invalid)

	var bad *seal.InvalidRosterError
	_, err = e.svc.Distribute(ctx, nil, nil, nil)
	require.ErrorAs(t, err, &bad)
	require.ErrorAs(t, e.svc.Committed(ctx, nil, nil), &bad)
}

// The recovery scope of a tenant has a name, a storage prefix and a claim
// label of its own, distinct from the tenant's unseal scope, the system
// recovery scope and another tenant's.
func TestTenantRecovery_ScopeIsItsOwn(t *testing.T) {
	sc := tenantRecoveryScope("acme")
	assert.Equal(t, "ceremony/tenants/acme/recovery/officers/", sc.StoragePrefix())
	assert.Equal(t, "tenant-recovery:acme", sc.String())
	assert.Equal(t, "tenant-recovery:acme", sc.ClaimLabel())
	assert.Equal(t, sc.ClaimLabel(), TenantRecoveryClaimLabel("acme"))
	assert.Equal(t, "[kind=tenant-recovery tenant_id=acme]", sc.LogValue().String())
	for _, other := range []BarrierScope{ScopeTenant("acme"), ScopeRecovery, ScopeSystem, tenantRecoveryScope("umbrella")} {
		assert.NotEqual(t, other.StoragePrefix(), sc.StoragePrefix())
		assert.NotEqual(t, other.String(), sc.String())
		assert.NotEqual(t, other.ClaimLabel(), sc.ClaimLabel())
	}
}

// A recovery share is released only for a claim signed for this tenant's
// recovery domain: a signature made for its unseal domain or for another
// tenant's recovery domain is refused, the unseal claim path knows no such
// holder, and Cleanup destroys the unclaimed envelope.
func TestTenantRecovery_ClaimIsBoundToTheTenantsRecoveryDomain(t *testing.T) {
	ctx := context.Background()
	e := newTenantRecoveryEnv(t)
	r1, r2 := newHolder(t, "rec-1", seal.RoleCustodian), newHolder(t, "rec-2", seal.RoleCustodian)
	e.register(r1, r2)
	_, err := e.svc.GenerateRecoveryKeys(ctx, e.barrier, 2, "")
	require.NoError(t, err)

	_, err = e.svc.BeginClaimShare(ctx, r1.username, r1.thumb)
	require.ErrorIs(t, err, ErrOfficerNotFound, "a recovery holder is not an unseal holder")
	_, err = e.svc.BeginClaimRecoveryShare(ctx, r1.username, r2.thumb)
	require.ErrorIs(t, err, ErrCertThumbprintMismatch)
	for _, label := range []string{TenantClaimLabel("acme"), RecoveryClaimLabel, TenantRecoveryClaimLabel("umbrella")} {
		_, err := e.claim(r1, label)
		require.ErrorIs(t, err, ErrChallengeVerificationFailed, label)
	}
	_, err = e.claim(r1, TenantRecoveryClaimLabel("acme"))
	require.NoError(t, err, "a refused claim leaves the envelope held")

	e.svc.Cleanup()
	_, err = e.svc.BeginClaimRecoveryShare(ctx, r2.username, r2.thumb)
	require.ErrorIs(t, err, ErrNoPendingShare, "Cleanup destroys the recovery envelopes")
}

// While the recovery key is generated the recovery holder set is fixed: a
// registration and a second generation are refused.
func TestTenantRecovery_HoldersFixedWhileTheKeyIsGenerated(t *testing.T) {
	ctx := context.Background()
	e := newTenantRecoveryEnv(t)
	e.register(newHolder(t, "rec-1", seal.RoleCustodian), newHolder(t, "rec-2", seal.RoleCustodian))
	var registerErr, secondErr error
	dist := &hookedDistributor{CeremonyDistributor: e.svc, hook: func() {
		_, registerErr = e.svc.RegisterRecoveryOfficer(ctx, newHolder(t, "rec-3", seal.RoleCustodian).request("admin"))
		// Bounded: without the refusal a second generation waits for the
		// slot the first holds until it returns.
		bounded, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_, secondErr = e.svc.GenerateRecoveryKeys(bounded, e.barrier, 2, "")
	}}
	e.barrier.SetCeremonyDistributor(dist)

	res, err := e.svc.GenerateRecoveryKeys(ctx, e.barrier, 2, "")
	require.NoError(t, err)
	assert.Equal(t, 2, res.ShareCount)
	require.ErrorIs(t, registerErr, ErrInitializationInProgress)
	require.ErrorIs(t, secondErr, ErrInitializationInProgress)
	list, err := e.svc.ListRecoveryOfficers(ctx)
	require.NoError(t, err)
	assert.Len(t, list, 2, "rec-3 was not enrolled")
}

// A recovery holder's enrolment is recorded on the tenant's trail under the
// recovery scope's own name.
func TestTenantRecovery_EnrolmentIsAuditedUnderItsScope(t *testing.T) {
	e := newTenantRecoveryEnv(t)
	ring := audit.NewRingBuffer(16)
	e.deps.Audit = ring
	e.svc = e.service(e.barrier)
	e.register(newHolder(t, "rec-1", seal.RoleCustodian))
	evs := eventsOf(scopeEvents(ring, "tenant-recovery:acme"), ActionHolderRegister)
	require.NotEmpty(t, evs)
	for _, ev := range evs {
		assert.Equal(t, "acme", ev.TenantID)
	}
	assert.Empty(t, scopeEvents(ring, "tenant:acme"))
}
