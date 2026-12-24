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
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestRegister_DatabaseRefusesPastNBeforeInitialization is the regression for
// the enrolment dead end: a database barrier's M-of-N is fixed at its create,
// and before initialization more than N holders could be enrolled -- two
// browser tabs, the wizard and the database view, or the CLI -- after which
// initialization refused the count and no holder could be revoked. The
// N+1th enrolment is refused, and initialization goes ahead with the N.
func TestRegister_DatabaseRefusesPastNBeforeInitialization(t *testing.T) {
	ring := audit.NewRingBuffer(64)
	a := auditScopes(t, ring)["database"](t)
	ctx := context.Background()
	a.enrol(t, ctx, newHolder(t, "alice", ""), newHolder(t, "bob", ""), newHolder(t, "carol", ""))

	_, err := a.register(ctx, newHolder(t, "dave", "").request("admin-1"))
	var limit *HolderLimitReachedError
	require.ErrorAs(t, err, &limit, "a fourth holder of a 2-of-3 database barrier is refused before initialization")
	assert.Equal(t, 3, limit.Total)

	require.NoError(t, a.distribute(ctx), "initialization proceeds with the N enrolled")

	var refused []audit.AuditEvent
	for _, ev := range eventsOf(scopeEvents(ring, a.scope), ActionHolderRegister) {
		if ev.Attributes["holder"] == "dave" {
			refused = append(refused, ev)
		}
	}
	require.Len(t, refused, 1)
	assert.True(t, strings.HasPrefix(refused[0].Outcome, audit.OutcomeFailure+":"), refused[0].Outcome)

	// Once initialized, a new holder enrols and joins at the next rekey.
	_, err = a.register(ctx, newHolder(t, "dave", "").request("admin-1"))
	require.NoError(t, err)
}

// TestRegister_ScopesThatChooseNAtInitializationAreNotLimited pins that only
// a scope whose N is fixed before initialization limits enrolment: the system
// barrier's and a tenant's initialization take the M-of-N with the request,
// so a fourth holder enrols and the operator initializes with the count
// enrolled.
func TestRegister_ScopesThatChooseNAtInitializationAreNotLimited(t *testing.T) {
	for _, name := range []string{"system", "tenant"} {
		t.Run(name, func(t *testing.T) {
			a := auditScopes(t, nil)[name](t)
			ctx := context.Background()
			a.enrol(t, ctx, newHolder(t, "alice", ""), newHolder(t, "bob", ""), newHolder(t, "carol", ""))
			_, err := a.register(ctx, newHolder(t, "dave", "").request("admin-1"))
			require.NoError(t, err)
			a.barrier.SetShamirConfig(&seal.ShamirConfig{Threshold: 2, TotalShares: 4})
			require.NoError(t, a.distribute(ctx))
		})
	}
}

// TestRegister_RecoveryDomainHasNoFixedN pins that recovery holders are not
// limited: a recovery key is split to every recovery holder enrolled.
func TestRegister_RecoveryDomainHasNoFixedN(t *testing.T) {
	e := newHolderEnv(t, 2, 2)
	e.initShamir("", newHolder(t, "so-1", ""), newHolder(t, "so-2", ""))
	e.register(seal.DomainRecovery, newHolder(t, "r1", ""), newHolder(t, "r2", ""), newHolder(t, "r3", ""))
	res, err := e.barrier.GenerateRecoveryKeys(context.Background(), 2, "")
	require.NoError(t, err)
	assert.Equal(t, 3, res.TotalShares)
}

// TestCapacityProbe covers the probe: only a database barrier with a Shamir
// configuration fixes N before initialization.
func TestCapacityProbe(t *testing.T) {
	shamir := shamirBarrier(t, seal.NewMemoryBackend(), 2, 5)
	db := ScopeDatabase("acme", "orders")
	assert.Equal(t, 5, capacityProbe(db, shamir)())
	assert.Zero(t, capacityProbe(ScopeSystem, shamir)(), "the system barrier's initialization chooses N")
	assert.Zero(t, capacityProbe(ScopeTenant("acme"), shamir)(), "a tenant's initialization chooses N")
	assert.Zero(t, capacityProbe(ScopeRecovery, shamir)(), "a recovery key is split to every recovery holder")
	assert.Zero(t, capacityProbe(db, testBarrier(t))(), "a barrier with no Shamir configuration fixes none")
	assert.Zero(t, capacityProbe(db, seal.NewMemoryBackend())(), "a backend that is not a barrier fixes none")
}

// databaseUnenrol returns the database scope's authority from an audit scope.
func databaseUnenrol(t *testing.T, ring audit.AuditLogger) (*auditScope, func(context.Context, string) error) {
	t.Helper()
	barrier := shamirBarrier(t, seal.NewMemoryBackend(), 2, 3)
	svc, err := NewDatabaseCeremonyService("acme", "orders", barrier, HolderDeps{TrustDomain: testTrustDomain, CA: testCA(t), Factors: testFactors(t), Audit: ring}, testLogger())
	require.NoError(t, err)
	barrier.SetCeremonyDistributor(svc)
	barrier.SetHolderVerifier(svc)
	a := &auditScope{
		tenantID: "acme", scope: ScopeDatabase("acme", "orders").String(), domain: seal.DomainUnseal,
		quorumOp: seal.OpUnseal, barrier: barrier, claimLabel: svc.holder.scope.ClaimLabel(),
		register: svc.RegisterOfficer, beginClaim: svc.BeginClaimShare, complete: svc.CompleteClaimShare,
		distribute: func(ctx context.Context) error {
			_, err := barrier.InitializeShamir(ctx, "")
			return err
		},
	}
	return a, svc.UnenrolOfficer
}

// TestUnenrol_BeforeInitializationFreesTheSlot pins the way out of an
// enrolment that cannot be initialized: before initialization a holder holds
// no share, so it is removed without a quorum, its slot is free for another
// holder, and initialization goes ahead with the N enrolled.
func TestUnenrol_BeforeInitializationFreesTheSlot(t *testing.T) {
	ring := audit.NewRingBuffer(64)
	a, unenrol := databaseUnenrol(t, ring)
	ctx := context.Background()
	a.enrol(t, ctx, newHolder(t, "alice", ""), newHolder(t, "bob", ""), newHolder(t, "carol", ""))

	require.NoError(t, unenrol(ctx, "bob"))
	_, err := a.register(ctx, newHolder(t, "dave", "").request("admin-1"))
	require.NoError(t, err, "the unenrolled holder's slot is free")
	require.NoError(t, a.distribute(ctx))

	removed := eventsOf(scopeEvents(ring, a.scope), ActionHolderUnenrol)
	require.Len(t, removed, 2, "permitted before the removal, success after it")
	assert.Equal(t, audit.OutcomePermitted, removed[0].Outcome)
	assert.Equal(t, audit.OutcomeSuccess, removed[1].Outcome)
	for _, ev := range removed {
		assert.Equal(t, "bob", ev.Attributes["holder"])
		assert.Equal(t, "acme", ev.TenantID)
	}
}

// TestUnenrol_Refusals pins the refusals: no name, a name never enrolled,
// and any holder once the barrier is initialized -- then every holder may
// hold a share, and only a revocation removes one. Each refusal is recorded.
func TestUnenrol_Refusals(t *testing.T) {
	ring := audit.NewRingBuffer(64)
	a, unenrol := databaseUnenrol(t, ring)
	ctx := context.Background()
	a.enrol(t, ctx, newHolder(t, "alice", ""), newHolder(t, "bob", ""), newHolder(t, "carol", ""))

	require.ErrorIs(t, unenrol(ctx, ""), ErrMissingUsername)
	require.ErrorIs(t, unenrol(ctx, "mallory"), ErrOfficerNotFound)
	require.NoError(t, a.distribute(ctx))
	require.ErrorIs(t, unenrol(ctx, "bob"), ErrUnenrolInitialized)

	refused := eventsOf(scopeEvents(ring, a.scope), ActionHolderUnenrol)
	require.Len(t, refused, 3)
	for _, ev := range refused {
		assert.True(t, strings.HasPrefix(ev.Outcome, audit.OutcomeFailure+":"), ev.Outcome)
	}
}
