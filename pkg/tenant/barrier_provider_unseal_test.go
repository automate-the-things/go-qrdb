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

package tenant

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal/clustersealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

// unattendedFixture is a node serving tenants whose barriers are keyed under
// a key reference, over stores that outlive its restarts.
type unattendedFixture struct {
	svc      *TenantService
	reg      *seal.BarrierRegistry
	store    seal.StorageBackend
	provider *sealtest.KeyProvider
	book     *bookDouble
	opts     []TenantServiceOption
	ids      []string
}

// newUnattendedFixture keys one barrier per ID, stores a value in each and
// restarts the node. wrap, when not nil, stands between the node and the
// fixture's provider.
func newUnattendedFixture(t *testing.T, sealer *clustersealtest.Sealer, wrap func(seal.BarrierKeyProvider) seal.BarrierKeyProvider, ids ...string) *unattendedFixture {
	t.Helper()
	f := &unattendedFixture{
		reg: newTestBarrierRegistry(t), store: seal.NewMemoryBackend(),
		provider: sealtest.NewKeyProvider(), book: &bookDouble{}, ids: ids,
	}
	var provider seal.BarrierKeyProvider = f.provider
	if wrap != nil {
		provider = wrap(provider)
	}
	f.opts = []TenantServiceOption{WithBarrierKeyProvider(provider), WithNodeID("node-a"), WithBarrierInitBook(f.book)}
	if sealer != nil {
		f.opts = append(f.opts, WithClusterSealer(sealer))
		sealer.OnSeal(func(b clusterseal.Barrier) error { return f.reg.SealTenant(b.Tenant()) })
	}
	f.newService(t)
	for _, id := range ids {
		_, err := f.svc.CreateTenant(context.Background(), id, id, "", testFirstAdmin())
		require.NoError(t, err)
		entitleKeyStrategy(t, f.svc, id)
		_, err = f.svc.TenantBarrierInitWithStrategy(ownerCtx(id), id, nil, 0, 0, keyStatusStrategy, nil,
			WithInitStatement([]byte("signed")), WithBarrierKeyRef(providerUnsealKeyRef))
		require.NoError(t, err)
		require.NoError(t, f.barrier(t, id).Barrier().Put(context.Background(), "k", []byte("v")))
	}
	f.restart(t)
	return f
}

func (f *unattendedFixture) newService(t *testing.T) {
	t.Helper()
	svc, err := NewTenantService(f.store, f.reg, testLogger(), f.opts...)
	require.NoError(t, err)
	f.svc = svc
}

// restart puts a new service, holding nothing in memory, over the same
// stores, with every tenant barrier a sealed shell as the boot path leaves it.
func (f *unattendedFixture) restart(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	f.newService(t)
	var system []seal.SealingStrategy
	for _, s := range f.reg.SystemBarrier().Strategies() {
		system = append(system, s)
	}
	for _, id := range f.ids {
		require.NoError(t, f.reg.ReleaseTenant(ctx, id))
		_, err := f.reg.RegisterTenantPooledWithStrategy(ctx, id, system...)
		require.NoError(t, err)
		require.True(t, f.sealed(t, id), "test precondition: a restarted barrier is sealed")
	}
}

// poll is one poll of the node's init watcher: the barrier's verified
// statement, handed to the service again.
func (f *unattendedFixture) poll(id string) error {
	return f.svc.TenantBarrierSelfInit(context.Background(), id, keyStatusStrategy, providerUnsealKeyRef, 1)
}

func (f *unattendedFixture) barrier(t *testing.T, id string) *seal.TenantBarrier {
	t.Helper()
	tb, err := f.reg.GetTenant(id)
	require.NoError(t, err)
	return tb
}

func (f *unattendedFixture) sealed(t *testing.T, id string) bool {
	t.Helper()
	st, err := f.reg.TenantStatus(id)
	require.NoError(t, err)
	return st.Sealed
}

// serves requires that id's barrier is open over the data written before.
func (f *unattendedFixture) serves(t *testing.T, id string) {
	t.Helper()
	require.False(t, f.sealed(t, id), "the barrier is still sealed")
	got, err := f.barrier(t, id).Barrier().Get(context.Background(), "k")
	require.NoError(t, err)
	require.Equal(t, "v", string(got))
}

// staysSealed polls id's barrier and requires that nobody was asked for its
// key and that it is sealed.
func (f *unattendedFixture) staysSealed(t *testing.T, id string) {
	t.Helper()
	asked := len(f.provider.Requests())
	require.NoError(t, f.poll(id))
	require.True(t, f.sealed(t, id), "a barrier its owner sealed was opened with no call from the owner")
	require.Len(t, f.provider.Requests(), asked, "the provider was asked for a barrier its owner sealed")
}

func (f *unattendedFixture) seal(id string) error { return f.svc.TenantBarrierSeal(ownerCtx(id), id) }
func (f *unattendedFixture) unseal(id string) error {
	return f.svc.TenantBarrierUnseal(ownerCtx(id), id, nil)
}

// at puts the retries' clock under the test's hand.
func (f *unattendedFixture) at() *time.Time {
	now := time.Unix(1_700_000_000, 0)
	f.svc.unattended.now = func() time.Time { return now }
	return &now
}

// ownerSealFaultStore fails the operations on owner-seal records it is told to.
type ownerSealFaultStore struct {
	seal.StorageBackend
	getErr, putErr, deleteErr error
}

func (s *ownerSealFaultStore) Get(ctx context.Context, key string) ([]byte, error) {
	if s.getErr != nil && strings.HasPrefix(key, ownerSealPrefix) {
		return nil, s.getErr
	}
	return s.StorageBackend.Get(ctx, key)
}

func (s *ownerSealFaultStore) Put(ctx context.Context, key string, data []byte) error {
	if s.putErr != nil && strings.HasPrefix(key, ownerSealPrefix) {
		return s.putErr
	}
	return s.StorageBackend.Put(ctx, key, data)
}

func (s *ownerSealFaultStore) Delete(ctx context.Context, key string) error {
	if s.deleteErr != nil && strings.HasPrefix(key, ownerSealPrefix) {
		return s.deleteErr
	}
	return s.StorageBackend.Delete(ctx, key)
}

func faultOwnerSeals(svc *TenantService) *ownerSealFaultStore {
	store := &ownerSealFaultStore{StorageBackend: svc.keyRefMarkers}
	svc.keyRefMarkers = store
	return store
}

var errDisk = errors.New("disk failure")

// After a restart the barrier is opened by the poll alone, and what was
// written before is served. An open one is not asked about again.
func TestProviderUnseal_AfterRestart(t *testing.T) {
	f := newUnattendedFixture(t, nil, nil, "acme")
	require.NoError(t, f.poll("acme"))
	f.serves(t, "acme")
	asked := len(f.provider.Requests())
	require.NoError(t, f.poll("acme"))
	require.Len(t, f.provider.Requests(), asked)
}

func TestProviderUnseal_RefusedStaysSealedThenAllowed(t *testing.T) {
	f := newUnattendedFixture(t, nil, nil, "acme")
	now := f.at()
	f.provider.Refuse("not this node")
	require.ErrorIs(t, f.poll("acme"), seal.ErrBarrierKeyRefused)
	require.True(t, f.sealed(t, "acme"))

	f.provider.Allow()
	*now = now.Add(unattendedRetryMin)
	require.NoError(t, f.poll("acme"))
	f.serves(t, "acme")
}

// An unreachable provider is asked again after a wait that doubles up to its
// bound, and at once when the node barrier is unsealed.
func TestProviderUnseal_UnavailableBacksOff(t *testing.T) {
	f := newUnattendedFixture(t, nil, nil, "acme")
	now := f.at()
	f.provider.TakeDown()
	asked := func() int { return len(f.provider.Requests()) }

	want := unattendedRetryMin
	for range 9 {
		before := asked()
		require.ErrorIs(t, f.poll("acme"), seal.ErrBarrierKeyUnavailable)
		require.Equal(t, before+1, asked())
		*now = now.Add(want - time.Nanosecond)
		require.NoError(t, f.poll("acme"))
		require.Equal(t, before+1, asked(), "asked again before %s passed", want)
		*now = now.Add(time.Nanosecond)
		want = min(2*want, unattendedRetryMax)
	}
	require.Equal(t, unattendedRetryMax, want)
	require.True(t, f.sealed(t, "acme"))

	require.ErrorIs(t, f.poll("acme"), seal.ErrBarrierKeyUnavailable)
	f.provider.Allow()
	require.NoError(t, f.poll("acme"))
	require.True(t, f.sealed(t, "acme"), "the wait is not over")
	f.svc.unattended.retryNow("")
	require.NoError(t, f.poll("acme"))
	f.serves(t, "acme")
}

// Cluster sealing is inactive: only the owner-seal record says that the owner
// sealed the barrier, and it outlives the restart.
func TestProviderUnseal_OwnerSealedStaysSealed(t *testing.T) {
	for name, sealer := range map[string]*clustersealtest.Sealer{"no sealer": nil, "inactive": clustersealtest.New(false)} {
		t.Run(name, func(t *testing.T) {
			f := newUnattendedFixture(t, sealer, nil, "acme")
			require.NoError(t, f.poll("acme"))
			require.NoError(t, f.seal("acme"))
			f.staysSealed(t, "acme")

			f.restart(t)
			f.staysSealed(t, "acme")
			require.True(t, f.svc.staysSealed("acme"), "the node unseal's gate lets the barrier through")

			data, err := f.svc.keyRefMarkers.Get(context.Background(), ownerSealKey("acme"))
			require.NoError(t, err)
			var rec ownerSealRecord
			require.NoError(t, json.Unmarshal(data, &rec))
			require.Equal(t, "admin", rec.Principal)
			require.Equal(t, "acme", rec.PrincipalTenant)
			require.False(t, rec.SealedAt.IsZero())
		})
	}
}

// With cluster sealing active the cluster's record says it, on every node, and
// no owner-seal record is written beside it.
func TestProviderUnseal_OwnerSealedStaysSealedClusterSealActive(t *testing.T) {
	f := newUnattendedFixture(t, clustersealtest.New(true), nil, "acme")
	require.NoError(t, f.poll("acme"))
	require.NoError(t, f.seal("acme"))
	f.restart(t)
	f.staysSealed(t, "acme")
	sealed, err := f.svc.ownerSealed(context.Background(), "acme")
	require.NoError(t, err)
	require.False(t, sealed)

	require.NoError(t, f.unseal("acme"))
	f.restart(t)
	require.NoError(t, f.poll("acme"))
	f.serves(t, "acme")
}

func TestProviderUnseal_OwnerUnsealClearsTheRecord(t *testing.T) {
	f := newUnattendedFixture(t, nil, nil, "acme")
	require.NoError(t, f.poll("acme"))
	require.NoError(t, f.seal("acme"))
	f.restart(t)
	require.NoError(t, f.unseal("acme"))
	f.serves(t, "acme")
	require.False(t, f.svc.staysSealed("acme"))

	f.restart(t)
	require.NoError(t, f.poll("acme"))
	f.serves(t, "acme")
}

// The record comes first: one that cannot be written seals nothing, and the
// owner is told.
func TestProviderUnseal_OwnerSealRecordWriteFailsLeavesUnsealed(t *testing.T) {
	f := newUnattendedFixture(t, nil, nil, "acme")
	require.NoError(t, f.poll("acme"))
	faultOwnerSeals(f.svc).putErr = errDisk

	err := f.seal("acme")
	var barrierErr *BarrierError
	require.ErrorAs(t, err, &barrierErr)
	require.Equal(t, "seal", barrierErr.Op)
	require.ErrorIs(t, err, errDisk)
	f.serves(t, "acme")
}

// The owner seals while a release is on its way: the key that arrives after
// is not applied, for all that it was asked for before.
func TestProviderUnseal_OwnerSealDuringUnattendedUnseal(t *testing.T) {
	var gated *gatedKeyProvider
	f := newUnattendedFixture(t, nil, func(p seal.BarrierKeyProvider) seal.BarrierKeyProvider {
		gated = &gatedKeyProvider{inner: p}
		return gated
	}, "acme")
	entered, release := gated.hold()
	polled := make(chan error, 1)
	go func() { polled <- f.poll("acme") }()
	<-entered
	// The owner is not kept waiting by the provider.
	require.NoError(t, f.seal("acme"))
	require.NoError(t, f.poll("acme"), "a second request while one is in flight")
	close(release)
	require.NoError(t, <-polled)
	require.True(t, f.sealed(t, "acme"), "a key released before the owner's seal opened the barrier after it")

	// The count alone keeps it sealed too: the owner sealed and unsealed
	// meanwhile, so the record is gone, and the restart's shell is sealed.
	req := &unsealRequest{unattended: true, seals: f.svc.ownerIntents.generation("acme")}
	require.NoError(t, f.seal("acme"))
	require.NoError(t, f.unseal("acme"))
	require.ErrorIs(t, f.svc.applyUnseal(context.Background(), "acme", req), errStaysSealed)
	req.release()
}

func TestProviderUnseal_OwnerSealRecordUnreadableStaysSealed(t *testing.T) {
	ctx := context.Background()
	t.Run("read fails", func(t *testing.T) {
		f := newUnattendedFixture(t, nil, nil, "acme")
		faults := faultOwnerSeals(f.svc)
		faults.getErr = errDisk
		asked := len(f.provider.Requests())
		require.ErrorIs(t, f.poll("acme"), errDisk)
		require.True(t, f.sealed(t, "acme"))
		require.Len(t, f.provider.Requests(), asked)
		require.True(t, f.svc.staysSealed("acme"), "the node unseal's gate lets the barrier through")

		// The next poll asks again, with no wait.
		faults.getErr = nil
		require.NoError(t, f.poll("acme"))
		f.serves(t, "acme")
	})
	t.Run("does not decode", func(t *testing.T) {
		f := newUnattendedFixture(t, nil, nil, "acme")
		for _, data := range []string{"{", "{}"} {
			require.NoError(t, f.svc.keyRefMarkers.Put(ctx, ownerSealKey("acme"), []byte(data)))
			require.ErrorIs(t, f.poll("acme"), errOwnerSealUndecodable)
			require.True(t, f.sealed(t, "acme"))
		}
		// The owner's unseal opens it and removes the record.
		require.NoError(t, f.unseal("acme"))
		f.serves(t, "acme")
		require.False(t, f.svc.staysSealed("acme"))
	})
	t.Run("fails when the key arrives", func(t *testing.T) {
		var gated *gatedKeyProvider
		f := newUnattendedFixture(t, nil, func(p seal.BarrierKeyProvider) seal.BarrierKeyProvider {
			gated = &gatedKeyProvider{inner: p}
			return gated
		}, "acme")
		faults := faultOwnerSeals(f.svc)
		entered, release := gated.hold()
		polled := make(chan error, 1)
		go func() { polled <- f.poll("acme") }()
		<-entered
		faults.getErr = errDisk
		close(release)
		require.ErrorIs(t, <-polled, errDisk)
		require.True(t, f.sealed(t, "acme"))
	})
}

// A record that cannot be removed would keep the barrier sealed after the
// next restart although its owner unsealed it: the unseal fails instead.
func TestProviderUnseal_ClearOwnerSealFailsSealsAgain(t *testing.T) {
	f := newUnattendedFixture(t, nil, nil, "acme")
	require.NoError(t, f.poll("acme"))
	require.NoError(t, f.seal("acme"))
	faults := faultOwnerSeals(f.svc)
	faults.deleteErr = errDisk

	err := f.unseal("acme")
	var barrierErr *BarrierError
	require.ErrorAs(t, err, &barrierErr)
	require.Equal(t, "clear-owner-seal", barrierErr.Op)
	require.ErrorIs(t, err, errDisk)
	require.True(t, f.sealed(t, "acme"))
	f.staysSealed(t, "acme")

	faults.deleteErr = nil
	require.NoError(t, f.unseal("acme"))
	f.serves(t, "acme")
}

// A holders' seal quorum is the owner's seal, and their unseal quorum the
// owner's unseal.
func TestProviderUnseal_HolderSealVoteRecordsIntent(t *testing.T) {
	ctx := context.Background()
	c := newClusterQuorumTenant(t, clustersealtest.New(false))
	out, err := c.quorum(t, seal.OpSeal)
	require.NoError(t, err)
	require.True(t, out.Complete)
	require.True(t, c.sealed(t))
	sealed, err := c.svc.ownerSealed(ctx, clusterQuorumTenantID)
	require.NoError(t, err)
	require.True(t, sealed, "the holders' seal left no record")
	require.True(t, c.svc.staysSealed(clusterQuorumTenantID))

	out, err = c.quorum(t, seal.OpUnseal)
	require.NoError(t, err)
	require.True(t, out.Complete)
	require.False(t, c.sealed(t))
	require.False(t, c.svc.staysSealed(clusterQuorumTenantID), "the holders' unseal left the record")
}

// A cluster seal record refuses the unattended unseal whatever this node's
// own record says, including one recorded while the provider was asked.
func TestProviderUnseal_ClusterSealRecordWins(t *testing.T) {
	sealer := clustersealtest.New(true)
	var gated *gatedKeyProvider
	f := newUnattendedFixture(t, sealer, func(p seal.BarrierKeyProvider) seal.BarrierKeyProvider {
		gated = &gatedKeyProvider{inner: p}
		return gated
	}, "acme")
	b := clusterseal.TenantBarrier("acme")

	entered, release := gated.hold()
	polled := make(chan error, 1)
	go func() { polled <- f.poll("acme") }()
	<-entered
	sealer.Put(clusterseal.Record{Barrier: b, Epoch: 1, Sealed: true})
	close(release)
	require.NoError(t, <-polled)
	require.True(t, f.sealed(t, "acme"))
	f.staysSealed(t, "acme")

	sealer.Put(clusterseal.Record{Barrier: b, Epoch: 2})
	require.NoError(t, f.poll("acme"))
	f.serves(t, "acme")
}

// refuseOneProvider refuses one barrier and answers for every other.
type refuseOneProvider struct {
	inner   seal.BarrierKeyProvider
	barrier string
	mu      sync.Mutex
	on      bool
}

func (p *refuseOneProvider) refuse() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.on = true
}

func (p *refuseOneProvider) BarrierStrategy(ctx context.Context, req seal.BarrierKeyRequest) (seal.BarrierKeyStrategy, error) {
	p.mu.Lock()
	on := p.on
	p.mu.Unlock()
	if on && req.Barrier == p.barrier {
		return seal.BarrierKeyStrategy{}, &seal.BarrierKeyRefusedError{Barrier: req.Barrier}
	}
	return p.inner.BarrierStrategy(ctx, req)
}

func TestProviderUnseal_OneRefusalDoesNotHoldOthers(t *testing.T) {
	one := &refuseOneProvider{barrier: string(clusterseal.TenantBarrier("acme"))}
	f := newUnattendedFixture(t, nil, func(p seal.BarrierKeyProvider) seal.BarrierKeyProvider {
		one.inner = p
		return one
	}, "acme", "bravo")
	one.refuse()
	require.ErrorIs(t, f.poll("acme"), seal.ErrBarrierKeyRefused)
	require.NoError(t, f.poll("bravo"))
	f.serves(t, "bravo")
	require.True(t, f.sealed(t, "acme"))
}

// A statement that names another strategy than the one the root key is sealed
// under opens nothing.
func TestProviderUnseal_StatementNamesAnotherStrategy(t *testing.T) {
	f := newUnattendedFixture(t, nil, nil, "acme")
	const other = seal.StrategyID("other-kms")
	f.book.mu.Lock()
	f.book.recorded = map[string]BarrierInitTerms{"acme": {StrategyID: other, KeyRef: providerUnsealKeyRef, Epoch: 1}}
	f.book.mu.Unlock()
	putMarker(t, f.svc, "acme", barrierKeyRefMarker{StrategyID: other, KeyRef: providerUnsealKeyRef})
	err := f.svc.TenantBarrierSelfInit(context.Background(), "acme", other, providerUnsealKeyRef, 1)
	require.ErrorIs(t, err, seal.ErrStrategyMismatch)
	require.True(t, f.sealed(t, "acme"))
}

// The owner's unseal of such a barrier carries no key: one that does is
// refused before the provider is asked, and the barrier stays sealed.
func TestTenantBarrierUnseal_KeyRefusedForAKeyReference(t *testing.T) {
	f := newUnattendedFixture(t, nil, nil, "acme")
	asked := len(f.provider.Requests())
	err := f.svc.TenantBarrierUnseal(ownerCtx("acme"), "acme", []byte("a passphrase"))
	var field *TenantFieldError
	require.ErrorAs(t, err, &field)
	require.Equal(t, "key", field.Field)
	require.NotContains(t, err.Error(), "a passphrase")
	require.True(t, f.sealed(t, "acme"))
	require.Len(t, f.provider.Requests(), asked)

	require.NoError(t, f.unseal("acme"))
	f.serves(t, "acme")
}

// Nothing is asked while the node barrier, which the owner-seal record lies
// under, is sealed; a failure's wait ends with the node's unseal.
func TestProviderUnseal_WaitsForTheNodeBarrier(t *testing.T) {
	f := newUnattendedFixture(t, nil, nil, "acme")
	f.at()
	f.provider.TakeDown()
	require.ErrorIs(t, f.poll("acme"), seal.ErrBarrierKeyUnavailable)
	f.provider.Allow()
	asked := len(f.provider.Requests())

	system := f.reg.SystemBarrier()
	require.NoError(t, system.Seal())
	require.NoError(t, f.svc.unsealUnattended(context.Background(), "acme", 1))
	require.Len(t, f.provider.Requests(), asked)

	require.NoError(t, system.Unseal(context.Background(), seal.Credentials{}))
	require.NoError(t, f.poll("acme"))
	f.serves(t, "acme")
}

// Whatever opens a barrier its owner sealed, other than the owner, it is
// sealed again.
func TestOwnerSeal_OpenedByAnotherPathIsSealedAgain(t *testing.T) {
	for name, fail := range map[string]bool{"recorded": false, "unreadable": true} {
		t.Run(name, func(t *testing.T) {
			svc, reg := newClusterTenant(t, clustersealtest.New(false), "acme")
			require.NoError(t, svc.TenantBarrierSeal(ownerCtx("acme"), "acme"))
			if fail {
				faultOwnerSeals(svc).getErr = errDisk
			}
			creds, err := seal.CredentialsFor(context.Background(), []byte("tenant-passphrase"))
			require.NoError(t, err)
			defer seal.DestroyCredentials(creds)
			require.NoError(t, reg.UnsealTenant(context.Background(), "acme", creds))
			require.Eventually(t, func() bool {
				st, err := reg.TenantStatus("acme")
				return err == nil && st.Sealed
			}, 10*time.Second, 5*time.Millisecond)
		})
	}
}

// A barrier with no key has nothing to keep sealed, and one this node does not
// hold is an error: neither leaves a record a later tenant would inherit.
func TestOwnerSeal_RecordsOnlyAKeyedBarrier(t *testing.T) {
	ctx := context.Background()
	svc := newKeyProviderService(t, "acme", sealtest.NewKeyProvider())
	var system []seal.SealingStrategy
	for _, s := range svc.registry.SystemBarrier().Strategies() {
		system = append(system, s)
	}
	_, err := svc.registry.RegisterTenantPooledWithStrategy(ctx, "acme", system...)
	require.NoError(t, err)
	require.NoError(t, svc.recordOwnerSeal(ctx, "acme"))
	require.ErrorIs(t, svc.recordOwnerSeal(ctx, "missing"), seal.ErrTenantNotFound)
	for _, id := range []string{"acme", "missing"} {
		sealed, err := svc.ownerSealed(ctx, id)
		require.NoError(t, err)
		require.False(t, sealed)
	}
	for _, id := range []string{"acme", "missing"} {
		keyed, err := svc.holdsRootKey(ctx, id)
		require.NoError(t, err)
		require.False(t, keyed)
	}
}

// One request per barrier is in flight at a time, a failure waits only for the
// epoch it was made for, and the end of a request nobody began is nothing.
func TestUnattendedUnseals_OneRequestPerBarrier(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	u := unattendedUnseals{now: func() time.Time { return now }}
	u.end("acme", true)
	require.True(t, u.begin("acme", 1))
	require.False(t, u.begin("acme", 1), "a second request while one is in flight")
	require.False(t, u.begin("acme", 2), "a second request, for another epoch, while one is in flight")
	require.True(t, u.begin("bravo", 1))

	u.end("acme", true)
	require.False(t, u.begin("acme", 1), "asked again before the wait is over")
	require.True(t, u.begin("acme", 2), "a new epoch waits for the old one's failure")
}

// A cluster seal another node recorded lands as the released key is applied:
// the barrier is closed again and the poll reports no failure.
func TestProviderUnseal_ClusterSealAsTheKeyIsApplied(t *testing.T) {
	sealer := clustersealtest.New(true)
	f := newUnattendedFixture(t, sealer, nil, "acme")
	b := clusterseal.TenantBarrier("acme")
	opened := false
	f.reg.OnTenantUnsealed(func(context.Context, string) {
		opened = true
		sealer.Put(clusterseal.Record{Barrier: b, Epoch: 1, Sealed: true})
	})
	require.NoError(t, f.poll("acme"))
	require.True(t, opened, "test precondition: the key was applied")
	require.True(t, f.sealed(t, "acme"))
}

// A barrier or a tenant this node does not know is an error, not an unseal.
func TestProviderUnseal_UnknownTenant(t *testing.T) {
	ctx := context.Background()
	f := newUnattendedFixture(t, nil, nil, "acme")
	require.ErrorIs(t, f.svc.unsealUnattended(ctx, "missing", 1), seal.ErrTenantNotFound)
	require.Error(t, f.svc.openUnattended(ctx, "missing", &unsealRequest{unattended: true}))
	require.Empty(t, f.svc.unattended.barriers)
}

// The owner's record alone, read again under the owner lock, stops a released
// key, and a barrier with no key reference is never opened unattended.
func TestApplyUnseal_RecordReadAgainUnderTheLock(t *testing.T) {
	ctx := context.Background()
	f := newUnattendedFixture(t, nil, nil, "acme")
	require.NoError(t, f.svc.recordOwnerSeal(ctx, "acme"))
	req := &unsealRequest{unattended: true, seals: f.svc.ownerIntents.generation("acme")}
	require.ErrorIs(t, f.svc.applyUnseal(ctx, "acme", req), errStaysSealed)
	req.release()
	require.ErrorIs(t, req.checkUnsealKey(false), errStaysSealed)
	req.keyless = true
	require.ErrorIs(t, req.checkUnsealKey(false), errStaysSealed, "a barrier with no key was opened with no call")
}

// An open barrier with no owner-seal record is left open by the check that
// seals the others again, and a barrier that is gone is left alone.
func TestOwnerSeal_CheckLeavesAnUnrecordedBarrierOpen(t *testing.T) {
	ctx := context.Background()
	f := newUnattendedFixture(t, nil, nil, "acme")
	require.NoError(t, f.poll("acme"))
	f.svc.sealOwnerSealed(ctx, "acme")
	f.serves(t, "acme")
	f.svc.sealOwnerSealed(ctx, "missing")
}

// A retired tenant's record goes with it.
func TestOwnerSeal_ForgottenWithTheTenant(t *testing.T) {
	ctx := context.Background()
	f := newUnattendedFixture(t, nil, nil, "acme")
	require.NoError(t, f.seal("acme"))
	require.NoError(t, f.svc.forgetOwnerSeal(ctx, "acme"))
	sealed, err := f.svc.ownerSealed(ctx, "acme")
	require.NoError(t, err)
	require.False(t, sealed)
	require.NoError(t, f.svc.forgetOwnerSeal(ctx, "acme"), "an absent record is removed already")
}
