// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// tenantCredentialFixture is a node with a barrier-strategy node-wide store
// over the system barrier and two tenants, acme and globex, each with its own
// initialized barrier.
type tenantCredentialFixture struct {
	svc      CredentialServicer
	registry *seal.BarrierRegistry
	homes    *memoryHomes
	system   context.Context
	acme     context.Context
	globex   context.Context
}

func newTenantCredentialFixture(t *testing.T, opts ...credentials.Option) *tenantCredentialFixture {
	t.Helper()
	ctx := context.Background()
	sysBarrier, _ := newTestSoftwareBarrier(t)
	require.NoError(t, sysBarrier.Initialize(ctx, seal.MustCredentials(ctx, []byte("sys-pass"))))
	registry, err := seal.NewBarrierRegistry(testLogger(), sysBarrier)
	require.NoError(t, err)
	for _, id := range []string{"acme", "globex"} {
		strategy, err := seal.NewSoftwareStrategy(ctx, []byte(id+"-pass"))
		require.NoError(t, err)
		tb, err := registry.RegisterTenant(ctx, id, seal.NewMemoryBackend(), seal.BarrierConfig{}, strategy)
		require.NoError(t, err)
		require.NoError(t, tb.Barrier().Initialize(ctx, seal.MustCredentials(ctx, []byte(id+"-pass"))))
	}
	inner, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier}, sysBarrier, testLogger(), opts...)
	require.NoError(t, err)
	svc := NewCredentialService(inner, WithCredentialTenantBarriers(registry)).(*CredentialService)
	homes := newMemoryHomes()
	svc.SetTenantHomes(homes)
	return &tenantCredentialFixture{
		svc:      svc,
		registry: registry,
		homes:    homes,
		system:   ctx,
		acme:     tenant.WithTenantID(ctx, "acme"),
		globex:   tenant.WithTenantID(ctx, "globex"),
	}
}

// A credential acme stores is invisible to globex under every verb, and the
// node-wide store neither sees it nor lends its own to a tenant.
func TestCredentialService_TenantStoresAreIsolated(t *testing.T) {
	f := newTenantCredentialFixture(t)
	require.NoError(t, f.svc.CredentialStore(f.acme, "db-pass", []byte("acme-secret")))
	require.NoError(t, f.svc.CredentialStore(f.system, "node-pass", []byte("node-secret")))

	names, err := f.svc.CredentialList(f.globex)
	require.NoError(t, err)
	assert.Empty(t, names, "globex lists acme's credentials")

	_, err = retrieveBytesFrom(f.globex, f.svc, "db-pass")
	assert.ErrorIs(t, err, credentials.ErrCredentialNotFound)
	_, err = f.svc.CredentialRetrieveVersionBuffer(f.globex, "db-pass", 0)
	assert.Error(t, err, "globex retrieves a version of acme's credential")
	versions, err := f.svc.CredentialListVersions(f.globex, "db-pass")
	if err == nil {
		assert.Empty(t, versions, "globex lists versions of acme's credential")
	}

	// Whatever globex's rotate does in its own store, acme's value stands.
	_, _ = f.svc.CredentialRotate(f.globex, "db-pass", credentials.RotateOptions{NewValue: []byte("globex-overwrite")})
	_ = f.svc.CredentialDelete(f.globex, "db-pass")
	got, err := retrieveBytesFrom(f.acme, f.svc, "db-pass")
	require.NoError(t, err)
	assert.Equal(t, []byte("acme-secret"), got)

	names, err = f.svc.CredentialList(f.acme)
	require.NoError(t, err)
	assert.Equal(t, []string{"db-pass"}, names, "acme's store holds the node-wide credential")

	names, err = f.svc.CredentialList(f.system)
	require.NoError(t, err)
	assert.Equal(t, []string{"node-pass"}, names, "the node-wide store holds a tenant credential")
	_, err = retrieveBytesFrom(f.acme, f.svc, "node-pass")
	assert.ErrorIs(t, err, credentials.ErrCredentialNotFound)
}

// The full versioned rotation API works against a tenant's own store.
func TestCredentialService_TenantRotationLifecycle(t *testing.T) {
	f := newTenantCredentialFixture(t)
	require.NoError(t, f.svc.CredentialSubmit(f.acme, "api-key", []byte("v1")))
	res, err := f.svc.CredentialRotate(f.acme, "api-key", credentials.RotateOptions{NewValue: []byte("v2"), GracePeriod: 3600e9})
	require.NoError(t, err)
	assert.Greater(t, res.NewVersion, res.PreviousVersion)

	versions, err := f.svc.CredentialListVersions(f.acme, "api-key")
	require.NoError(t, err)
	assert.Len(t, versions, 2)

	buf, err := f.svc.CredentialRetrieveVersionBuffer(f.acme, "api-key", res.PreviousVersion)
	require.NoError(t, err)
	prev, err := CredentialWireValue(buf)
	require.NoError(t, err)
	assert.Equal(t, []byte("v1"), prev)

	reaped, err := f.svc.CredentialGCExpired(f.acme, "api-key")
	require.NoError(t, err)
	assert.Zero(t, reaped, "a version still in its grace period was reaped")

	require.NoError(t, f.svc.CredentialDelete(f.acme, "api-key"))
	_, err = retrieveBytesFrom(f.acme, f.svc, "api-key")
	assert.ErrorIs(t, err, credentials.ErrCredentialNotFound)
}

// A tenant's store is always barrier-backed; the system tenant reports the
// node-wide store's own strategy.
func TestCredentialService_StrategyFollowsTheCallersStore(t *testing.T) {
	ctx := context.Background()
	registry, err := seal.NewBarrierRegistry(testLogger(), func() *seal.StorageBarrier {
		b, _ := newTestSoftwareBarrier(t)
		require.NoError(t, b.Initialize(ctx, seal.MustCredentials(ctx, []byte("sys-pass"))))
		return b
	}())
	require.NoError(t, err)
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("acme-pass"))
	require.NoError(t, err)
	tb, err := registry.RegisterTenant(ctx, "acme", seal.NewMemoryBackend(), seal.BarrierConfig{}, strategy)
	require.NoError(t, err)
	require.NoError(t, tb.Barrier().Initialize(ctx, seal.MustCredentials(ctx, []byte("acme-pass"))))
	manual, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyManual}, nil, testLogger())
	require.NoError(t, err)
	svc := NewCredentialService(manual, WithCredentialTenantBarriers(registry)).(*CredentialService)
	svc.SetTenantHomes(newMemoryHomes())

	got, err := svc.CredentialStrategy(ctx)
	require.NoError(t, err)
	assert.Equal(t, "manual", got)
	got, err = svc.CredentialStrategy(tenant.WithTenantID(ctx, "acme"))
	require.NoError(t, err)
	assert.Equal(t, "barrier", got)
}

// credentialVerbs drives every verb of the servicer once for the refusal
// tables below.
var credentialVerbs = map[string]func(context.Context, CredentialServicer) error{
	"store": func(ctx context.Context, s CredentialServicer) error {
		return s.CredentialStore(ctx, "n", []byte("v"))
	},
	"retrieve": func(ctx context.Context, s CredentialServicer) error {
		_, err := s.CredentialRetrieveBuffer(ctx, "n")
		return err
	},
	"submit": func(ctx context.Context, s CredentialServicer) error {
		return s.CredentialSubmit(ctx, "n", []byte("v"))
	},
	"delete": func(ctx context.Context, s CredentialServicer) error {
		return s.CredentialDelete(ctx, "n")
	},
	"strategy": func(ctx context.Context, s CredentialServicer) error {
		_, err := s.CredentialStrategy(ctx)
		return err
	},
	"list": func(ctx context.Context, s CredentialServicer) error {
		_, err := s.CredentialList(ctx)
		return err
	},
	"rotate": func(ctx context.Context, s CredentialServicer) error {
		_, err := s.CredentialRotate(ctx, "n", credentials.RotateOptions{NewValue: []byte("v")})
		return err
	},
	"retrieve_version": func(ctx context.Context, s CredentialServicer) error {
		_, err := s.CredentialRetrieveVersionBuffer(ctx, "n", 0)
		return err
	},
	"list_versions": func(ctx context.Context, s CredentialServicer) error {
		_, err := s.CredentialListVersions(ctx, "n")
		return err
	},
	"gc_expired": func(ctx context.Context, s CredentialServicer) error {
		_, err := s.CredentialGCExpired(ctx, "n")
		return err
	},
	"set_rotation_policy": func(ctx context.Context, s CredentialServicer) error {
		return s.CredentialSetRotationPolicy(ctx, "n", credentials.RotationPolicy{})
	},
	"rotation_policy": func(ctx context.Context, s CredentialServicer) error {
		_, err := s.CredentialRotationPolicy(ctx, "n")
		return err
	},
	"migration_conflicts": func(ctx context.Context, s CredentialServicer) error {
		_, err := s.CredentialMigrationConflicts(ctx)
		return err
	},
	"resolve_migration_conflict": func(ctx context.Context, s CredentialServicer) error {
		return s.CredentialResolveMigrationConflict(ctx, "n", credentials.MigrationDiscard)
	},
}

// A tenant caller neither reads, disables nor replaces the rotation policy of
// a system credential of the same name: the policy verbs resolve the caller's
// own store like every other verb.
func TestCredentialService_TenantCannotTouchSystemRotationPolicy(t *testing.T) {
	f := newTenantCredentialFixture(t)
	require.NoError(t, f.svc.CredentialStore(f.system, "node-pass", []byte("node-secret")))
	sysPolicy := credentials.RotationPolicy{Enabled: true, Interval: time.Hour, RetainVersions: 2}
	require.NoError(t, f.svc.CredentialSetRotationPolicy(f.system, "node-pass", sysPolicy))

	_, err := f.svc.CredentialRotationPolicy(f.acme, "node-pass")
	assert.ErrorIs(t, err, credentials.ErrCredentialNotFound, "acme reads the system credential's policy")
	err = f.svc.CredentialSetRotationPolicy(f.acme, "node-pass", credentials.RotationPolicy{})
	assert.ErrorIs(t, err, credentials.ErrCredentialNotFound, "acme disables the system credential's policy")
	err = f.svc.CredentialSetRotationPolicy(f.acme, "node-pass", credentials.RotationPolicy{Enabled: true, Interval: time.Minute, RetainVersions: 1})
	assert.ErrorIs(t, err, credentials.ErrCredentialNotFound, "acme replaces the system credential's policy")

	got, err := f.svc.CredentialRotationPolicy(f.system, "node-pass")
	require.NoError(t, err)
	assert.Equal(t, sysPolicy, got.Policy)

	// acme's own credential of the same name carries its own policy.
	require.NoError(t, f.svc.CredentialStore(f.acme, "node-pass", []byte("acme-secret")))
	acmePolicy := credentials.RotationPolicy{Enabled: true, Interval: time.Minute, RetainVersions: 1}
	require.NoError(t, f.svc.CredentialSetRotationPolicy(f.acme, "node-pass", acmePolicy))
	got, err = f.svc.CredentialRotationPolicy(f.acme, "node-pass")
	require.NoError(t, err)
	assert.Equal(t, acmePolicy, got.Policy)
	got, err = f.svc.CredentialRotationPolicy(f.system, "node-pass")
	require.NoError(t, err)
	assert.Equal(t, sysPolicy, got.Policy, "acme's policy reached the system store")
}

// A servicer built without tenant barriers refuses a tenant caller on every
// verb instead of serving it the node-wide store.
func TestCredentialService_UnboundTenantStoresRefuse(t *testing.T) {
	svc := newTestBarrierCredentialServiceSvc(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	for name, verb := range credentialVerbs {
		t.Run(name, func(t *testing.T) {
			var unsupported *CapabilityUnsupportedError
			assert.True(t, errors.As(verb(ctx, svc), &unsupported), "want *CapabilityUnsupportedError")
		})
	}
}

// A tenant with no dedicated barrier (one on the shared system barrier) is
// refused on every verb with *NoTenantCredentialStoreError naming it
// (go-qrdb#2081: a state of the tenant, not a missing node capability).
func TestCredentialService_SharedBarrierTenantRefuses(t *testing.T) {
	f := newTenantCredentialFixture(t)
	ctx := tenant.WithTenantID(context.Background(), "initech")
	for name, verb := range credentialVerbs {
		t.Run(name, func(t *testing.T) {
			var noStore *NoTenantCredentialStoreError
			err := verb(ctx, f.svc)
			require.True(t, errors.As(err, &noStore), "got %v, want *NoTenantCredentialStoreError", err)
			assert.Equal(t, "initech", noStore.TenantID)
			assert.ErrorIs(t, err, credentials.ErrNoTenantBarrier)
			assert.Contains(t, err.Error(), "dedicated barrier")
		})
	}
}

// A sealed tenant barrier refuses its tenant's verbs with *BarrierSealedError
// and leaves every other store serving.
func TestCredentialService_SealedTenantRefuses(t *testing.T) {
	f := newTenantCredentialFixture(t)
	require.NoError(t, f.svc.CredentialStore(f.globex, "n", []byte("v")))
	tb, err := f.registry.GetTenant("acme")
	require.NoError(t, err)
	require.NoError(t, tb.Seal())
	for name, verb := range credentialVerbs {
		t.Run(name, func(t *testing.T) {
			var sealed *BarrierSealedError
			err := verb(f.acme, f.svc)
			require.True(t, errors.As(err, &sealed), "got %v, want *BarrierSealedError", err)
			assert.Equal(t, "acme", sealed.TenantID)
		})
	}
	got, err := retrieveBytesFrom(f.globex, f.svc, "n")
	require.NoError(t, err)
	assert.Equal(t, []byte("v"), got)
}

// A registry lookup failure other than an unknown tenant is returned as is.
func TestCredentialService_TenantLookupErrorPassesThrough(t *testing.T) {
	svc := newTestBarrierCredentialServiceSvc(t).(*CredentialService)
	svc.tenants = failingTenantBarriers{}
	_, err := svc.CredentialList(tenant.WithTenantID(context.Background(), "acme"))
	assert.ErrorIs(t, err, errTenantLookup)
}

// TestCredentialService_TenantWithoutHomesRefuses: a tenant caller on a node
// whose home stores are not attached, or were detached, is refused with a
// CapabilityUnsupportedError rather than served from the node-local barrier.
func TestCredentialService_TenantWithoutHomesRefuses(t *testing.T) {
	f := newTenantCredentialFixture(t)
	svc := f.svc.(*CredentialService)
	svc.SetTenantHomes(nil)
	for name, verb := range credentialVerbs {
		t.Run(name, func(t *testing.T) {
			var unsupported *CapabilityUnsupportedError
			assert.True(t, errors.As(verb(f.acme, svc), &unsupported), "want *CapabilityUnsupportedError")
		})
	}
	require.NoError(t, svc.CredentialStore(f.system, "sys-only", []byte("v")),
		"a system caller needs no tenant home store")
}

// TestCredentialService_TenantHomeStoreErrors: a home store the source cannot
// return, or one that serves no conditional writes, fails the tenant call.
func TestCredentialService_TenantHomeStoreErrors(t *testing.T) {
	f := newTenantCredentialFixture(t)
	svc := f.svc.(*CredentialService)

	homes := newMemoryHomes()
	homes.err = errHomeLookup
	svc.SetTenantHomes(homes)
	_, err := svc.CredentialList(f.acme)
	assert.ErrorIs(t, err, errHomeLookup)

	homes = newMemoryHomes()
	homes.plain = true
	svc.SetTenantHomes(homes)
	_, err = svc.CredentialList(f.acme)
	assert.ErrorIs(t, err, credentials.ErrStoreNotAtomic)
}

var errHomeLookup = errors.New("home store lookup failed")

// memoryHomes is a tenant.HomeStoreSource over one in-memory atomic KV per
// tenant, as a cluster's home groups serve one store per tenant to every node.
type memoryHomes struct {
	mu     sync.Mutex
	stores map[string]*kvstoretest.GuardedMemoryStore
	err    error
	plain  bool
}

var _ tenant.HomeStoreSource = (*memoryHomes)(nil)

func newMemoryHomes() *memoryHomes {
	return &memoryHomes{stores: make(map[string]*kvstoretest.GuardedMemoryStore)}
}

func (h *memoryHomes) EnsureHome(ctx context.Context, tenantID string) error {
	_, err := h.HomeStore(ctx, tenantID)
	return err
}

func (h *memoryHomes) HomeStore(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	if h.err != nil {
		return nil, h.err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	store, ok := h.stores[tenantID]
	if !ok {
		store = kvstoretest.NewGuardedMemoryStore()
		h.stores[tenantID] = store
	}
	if h.plain {
		return struct{ kvstore.KVStore }{store}, nil
	}
	return store, nil
}

// A scheduled rotation reaches a tenant's own store: a due policy in acme's
// store rotates acme's credential under acme's context, and globex's
// credential and the system credential of the same name are untouched.
func TestCredentialService_RotateDueRotatesATenantsCredential(t *testing.T) {
	var sources []string
	f := newTenantCredentialFixture(t, credentials.WithRotationValueSource(
		func(ctx context.Context, name, _ string) (*secure.Buffer, error) {
			id := tenant.FromContext(ctx)
			sources = append(sources, id+"/"+name)
			return secure.NewBufferFromBytes([]byte(id + "-rotated"))
		}))
	for _, c := range []struct {
		ctx   context.Context
		value string
	}{{f.system, "sys-secret"}, {f.acme, "acme-secret"}, {f.globex, "globex-secret"}} {
		require.NoError(t, f.svc.CredentialStore(c.ctx, "db-pass", []byte(c.value)))
	}
	policy := credentials.RotationPolicy{Enabled: true, Interval: time.Hour, RetainVersions: 1}
	require.NoError(t, f.svc.CredentialSetRotationPolicy(f.acme, "db-pass", policy))

	rotated, err := f.svc.(*CredentialService).CredentialRotateDue(context.Background(), time.Now().Add(2*time.Hour))
	require.NoError(t, err)
	assert.Equal(t, 1, rotated)
	assert.Equal(t, []string{"acme/db-pass"}, sources, "the source was not called once under acme's context")
	assert.Equal(t, "acme-rotated", retrieveTenantCredential(f.acme, t, f.svc, "db-pass"))
	assert.Equal(t, "globex-secret", retrieveTenantCredential(f.globex, t, f.svc, "db-pass"))
	assert.Equal(t, "sys-secret", retrieveTenantCredential(f.system, t, f.svc, "db-pass"))
	got, err := f.svc.CredentialRotationPolicy(f.globex, "db-pass")
	require.NoError(t, err)
	assert.False(t, got.Policy.Enabled, "acme's policy reached globex's store")
}

// TestCredentialService_RotateDueAuditsTheTenant pins Codex P1-c on #1410:
// the scheduler runs with no identity, so the rotation's audit event must
// take its tenant from the tenant the scheduler binds, not come out empty
// and land in the system trail.
func TestCredentialService_RotateDueAuditsTheTenant(t *testing.T) {
	trail := audit.NewRingBuffer(0)
	f := newTenantCredentialFixture(t, credentials.WithAuditLogger(trail), credentials.WithRotationValueSource(
		func(ctx context.Context, _, _ string) (*secure.Buffer, error) {
			return secure.NewBufferFromBytes([]byte(tenant.FromContext(ctx) + "-rotated"))
		}))
	require.NoError(t, f.svc.CredentialStore(f.acme, "db-pass", []byte("acme-secret")))
	policy := credentials.RotationPolicy{Enabled: true, Interval: time.Hour, RetainVersions: 1}
	require.NoError(t, f.svc.CredentialSetRotationPolicy(f.acme, "db-pass", policy))
	before := len(trail.Snapshot())

	rotated, err := f.svc.(*CredentialService).CredentialRotateDue(context.Background(), time.Now().Add(2*time.Hour))
	require.NoError(t, err)
	require.Equal(t, 1, rotated)
	events := trail.Snapshot()[before:]
	require.NotEmpty(t, events, "the scheduled rotation emitted no audit event")
	for _, ev := range events {
		assert.Equal(t, "acme", ev.TenantID, "scheduled %s of %s audited without acme's tenant", ev.Action, ev.Resource)
	}
}

// A sealed tenant's store is skipped, not reported: its policies fall due at
// the first sweep after it is unsealed.
func TestCredentialService_RotateDueSkipsASealedTenant(t *testing.T) {
	var calls int
	f := newTenantCredentialFixture(t, credentials.WithRotationValueSource(
		func(context.Context, string, string) (*secure.Buffer, error) {
			calls++
			return secure.NewBufferFromBytes([]byte("rotated"))
		}))
	require.NoError(t, f.svc.CredentialStore(f.acme, "db-pass", []byte("acme-secret")))
	policy := credentials.RotationPolicy{Enabled: true, Interval: time.Hour, RetainVersions: 1}
	require.NoError(t, f.svc.CredentialSetRotationPolicy(f.acme, "db-pass", policy))
	tb, err := f.registry.GetTenant("acme")
	require.NoError(t, err)
	require.NoError(t, tb.Seal())

	rotated, err := f.svc.(*CredentialService).CredentialRotateDue(context.Background(), time.Now().Add(2*time.Hour))
	require.NoError(t, err)
	assert.Zero(t, rotated)
	assert.Zero(t, calls)
}

// sharedBarrierListing lists, beside the registry's own tenants, one tenant
// with no dedicated barrier: the registry answers it as unknown, so its
// store resolves to credentials.ErrNoTenantBarrier.
type sharedBarrierListing struct {
	*seal.BarrierRegistry
	shared string
}

func (l sharedBarrierListing) ListTenants() []string {
	return append(l.BarrierRegistry.ListTenants(), l.shared)
}

// TestCredentialService_RotateDueSkipsATenantWithoutBarrier: a tenant with
// no dedicated barrier keeps no credential store, so the sweep skips it
// without reporting it, and the other tenants' due policies still rotate
// (go-qrdb#2081).
func TestCredentialService_RotateDueSkipsATenantWithoutBarrier(t *testing.T) {
	f := newTenantCredentialFixture(t, credentials.WithRotationValueSource(
		func(ctx context.Context, _, _ string) (*secure.Buffer, error) {
			return secure.NewBufferFromBytes([]byte(tenant.FromContext(ctx) + "-rotated"))
		}))
	policy := credentials.RotationPolicy{Enabled: true, Interval: time.Hour, RetainVersions: 1}
	for _, ctx := range []context.Context{f.acme, f.globex} {
		require.NoError(t, f.svc.CredentialStore(ctx, "db-pass", []byte("secret")))
		require.NoError(t, f.svc.CredentialSetRotationPolicy(ctx, "db-pass", policy))
	}
	svc := f.svc.(*CredentialService)
	// "beta" sorts between acme and globex, so the sweep must go past it.
	svc.tenants = sharedBarrierListing{BarrierRegistry: f.registry, shared: "beta"}
	_, err := svc.CredentialList(tenant.WithTenantID(context.Background(), "beta"))
	require.ErrorIs(t, err, credentials.ErrNoTenantBarrier, "the listed tenant must have no dedicated barrier")

	rotated, err := svc.CredentialRotateDue(context.Background(), time.Now().Add(2*time.Hour))
	require.NoError(t, err, "a tenant without a dedicated barrier failed the sweep")
	assert.Equal(t, 2, rotated)
	assert.Equal(t, "acme-rotated", retrieveTenantCredential(f.acme, t, f.svc, "db-pass"))
	assert.Equal(t, "globex-rotated", retrieveTenantCredential(f.globex, t, f.svc, "db-pass"))
}

// TestNoTenantCredentialStoreError_Is: the refusal stores nothing, so it
// matches ErrNotStored, and it still matches credentials.ErrNoTenantBarrier.
func TestNoTenantCredentialStoreError_Is(t *testing.T) {
	err := error(&NoTenantCredentialStoreError{TenantID: "initech"})
	assert.ErrorIs(t, err, ErrNotStored)
	assert.ErrorIs(t, err, credentials.ErrNoTenantBarrier)
	wrapped := fmt.Errorf("list: %w", err)
	assert.ErrorIs(t, wrapped, ErrNotStored)
	assert.ErrorIs(t, wrapped, credentials.ErrNoTenantBarrier)
	assert.NotErrorIs(t, err, credentials.ErrTenantBarrierSealed)
}

// A tenant whose store cannot be resolved is reported by ID, wrapping the
// cause, and does not stop the system store's sweep.
func TestCredentialService_RotateDueReportsATenantFailure(t *testing.T) {
	svc := newTestBarrierCredentialServiceSvc(t).(*CredentialService)
	svc.tenants = failingTenantBarriers{}
	_, err := svc.CredentialRotateDue(context.Background(), time.Now())
	var tenantErr *CredentialTenantRotationError
	require.ErrorAs(t, err, &tenantErr)
	assert.Equal(t, "acme", tenantErr.TenantID)
	assert.ErrorIs(t, err, errTenantLookup)
	assert.Contains(t, err.Error(), `tenant "acme"`)
}

// stallHomes is a tenant.HomeStoreSource whose lookup of one tenant's home
// never answers: it ends only with the caller's context. Every other
// tenant's home comes from the wrapped memoryHomes.
type stallHomes struct {
	*memoryHomes
	stalled string
}

func (h stallHomes) HomeStore(ctx context.Context, tenantID string) (kvstore.KVStore, error) {
	if tenantID == h.stalled {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return h.memoryHomes.HomeStore(ctx, tenantID)
}

// TestRotateDue_StalledTenantStoreDoesNotBlockLaterTenants: a tenant whose
// store lookup never answers is reported and skipped at the lookup bound;
// the sweep goes on to the next tenant, whose due credential rotates.
func TestRotateDue_StalledTenantStoreDoesNotBlockLaterTenants(t *testing.T) {
	f := newTenantCredentialFixture(t, credentials.WithRotationValueSource(
		func(ctx context.Context, _, _ string) (*secure.Buffer, error) {
			return secure.NewBufferFromBytes([]byte(tenant.FromContext(ctx) + "-rotated"))
		}))
	policy := credentials.RotationPolicy{Enabled: true, Interval: time.Hour, RetainVersions: 1}
	for _, ctx := range []context.Context{f.acme, f.globex} {
		require.NoError(t, f.svc.CredentialStore(ctx, "db-pass", []byte("secret")))
		require.NoError(t, f.svc.CredentialSetRotationPolicy(ctx, "db-pass", policy))
	}
	svc := f.svc.(*CredentialService)
	svc.storeLookupTimeout = 50 * time.Millisecond
	svc.SetTenantHomes(stallHomes{memoryHomes: f.homes, stalled: "acme"})

	parent, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	rotated, err := svc.CredentialRotateDue(parent, time.Now().Add(2*time.Hour))
	require.NoError(t, parent.Err(), "the sweep ran to the parent's deadline")
	assert.Equal(t, 1, rotated)
	var tenantErr *CredentialTenantRotationError
	require.ErrorAs(t, err, &tenantErr)
	assert.Equal(t, "acme", tenantErr.TenantID)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	svc.SetTenantHomes(f.homes)
	assert.Equal(t, "globex-rotated", retrieveTenantCredential(f.globex, t, f.svc, "db-pass"))
}

// TestCredentialService_TenantMigrationConflictResolves verifies a tenant's
// node-local credentials/ record that differs from its replicated record is
// listed as a conflict for that tenant alone, and that importing it makes
// the node-local value the current version.
func TestCredentialService_TenantMigrationConflictResolves(t *testing.T) {
	f := newTenantCredentialFixture(t)
	tb, err := f.registry.GetTenant("acme")
	require.NoError(t, err)
	b := tb.Barrier()
	kv, err := f.homes.HomeStore(f.system, "acme")
	require.NoError(t, err)
	home, err := credentials.NewKVStore(kv)
	require.NoError(t, err)
	live, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier}, home, testLogger())
	require.NoError(t, err)
	require.NoError(t, live.StoreCredential(f.system, "db", []byte("replicated")))
	require.NoError(t, b.Put(f.system, "credentials/db", []byte("node-local")))

	conflicts, err := f.svc.CredentialMigrationConflicts(f.acme)
	require.NoError(t, err)
	require.Len(t, conflicts, 1)
	assert.Equal(t, "db", conflicts[0].Name)
	assert.True(t, conflicts[0].Value)
	assert.Equal(t, "replicated", retrieveTenantCredential(f.acme, t, f.svc, "db"))

	other, err := f.svc.CredentialMigrationConflicts(f.globex)
	require.NoError(t, err)
	assert.Empty(t, other, "globex sees acme's conflict")

	err = f.svc.CredentialResolveMigrationConflict(f.acme, "missing", credentials.MigrationImport)
	assert.ErrorIs(t, err, credentials.ErrMigrationConflictNotFound)
	err = f.svc.CredentialResolveMigrationConflict(f.acme, "db", "merge")
	assert.ErrorIs(t, err, credentials.ErrInvalidMigrationResolution)

	require.NoError(t, f.svc.CredentialResolveMigrationConflict(f.acme, "db", credentials.MigrationImport))
	assert.Equal(t, "node-local", retrieveTenantCredential(f.acme, t, f.svc, "db"))
	conflicts, err = f.svc.CredentialMigrationConflicts(f.acme)
	require.NoError(t, err)
	assert.Empty(t, conflicts)
}

// TestCredentialService_TenantLifecycleChecksPrecedeMigration: a tenant
// lifecycle call through the service resolves the tenant's store without
// migrating it, so on a tenant whose barrier still holds an old
// credentials/ record a call the inactive gate refuses returns
// ErrLifecycleInactive, and a call with invalid input under an active gate
// returns its validation error, each writing no migration record: the
// barrier's record stays and the tenant's home store stays empty. A valid
// call with the gate active then migrates and applies.
func TestCredentialService_TenantLifecycleChecksPrecedeMigration(t *testing.T) {
	f := newTenantCredentialFixture(t)
	inner := f.svc.(*CredentialService).creds
	tb, err := f.registry.GetTenant("acme")
	require.NoError(t, err)
	b := tb.Barrier()
	require.NoError(t, b.Put(f.system, "credentials/db", []byte("node-local")))
	kv, err := f.homes.HomeStore(f.system, "acme")
	require.NoError(t, err)
	home, err := credentials.NewKVStore(kv)
	require.NoError(t, err)
	// The barrier also keeps its own key records; its credentials live
	// under credentials/.
	contents := func(st credentials.Store, prefix string) map[string]string {
		keys, err := st.List(f.system, prefix)
		require.NoError(t, err)
		out := make(map[string]string, len(keys))
		for _, k := range keys {
			v, err := st.Get(f.system, k)
			require.NoError(t, err)
			out[k] = string(v)
		}
		return out
	}
	barrierBefore := contents(b, "credentials/")
	require.Contains(t, barrierBefore, "credentials/db")
	require.Empty(t, contents(home, ""))
	lc, err := CredentialLifecycle(f.svc)
	require.NoError(t, err)
	unchanged := func(name string) {
		t.Helper()
		assert.Equal(t, barrierBefore, contents(b, "credentials/"), "%s: the barrier's old record is not migrated", name)
		assert.Empty(t, contents(home, ""), "%s: no migration record reaches the home store", name)
	}

	inner.SetSealedFormatGate(func() bool { return false })
	for name, call := range map[string]func() error{
		"soft delete": func() error { return lc.CredentialSoftDelete(f.acme, "db") },
		"undelete":    func() error { return lc.CredentialUndelete(f.acme, "db") },
		"destroy":     func() error { return lc.CredentialDestroyVersions(f.acme, "db") },
		"metadata":    func() error { return lc.CredentialSetMetadata(f.acme, "db", map[string]string{"k": "v"}) },
	} {
		err := call()
		require.ErrorIs(t, err, credentials.ErrLifecycleInactive, name)
		var inactive *credentials.LifecycleInactiveError
		require.ErrorAs(t, err, &inactive, name)
		unchanged(name)
	}

	inner.SetSealedFormatGate(func() bool { return true })
	for name, tc := range map[string]struct {
		call func() error
		want error
	}{
		"soft delete, empty name": {func() error { return lc.CredentialSoftDelete(f.acme, "") }, credentials.ErrEmptyCredentialName},
		"undelete, empty name":    {func() error { return lc.CredentialUndelete(f.acme, "") }, credentials.ErrEmptyCredentialName},
		"destroy, empty name":     {func() error { return lc.CredentialDestroyVersions(f.acme, "", 1) }, credentials.ErrEmptyCredentialName},
		"metadata, empty key": {func() error {
			return lc.CredentialSetMetadata(f.acme, "db", map[string]string{"": "v"})
		}, credentials.ErrInvalidMetadata},
	} {
		require.ErrorIs(t, tc.call(), tc.want, name)
		unchanged(name)
	}

	require.NoError(t, lc.CredentialSetMetadata(f.acme, "db", map[string]string{"k": "v"}))
	assert.NotContains(t, contents(b, "credentials/"), "credentials/db", "the active gate lets the migration run")
	info, err := lc.CredentialDescribe(f.acme, "db")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"k": "v"}, info.Metadata)
	assert.Equal(t, "node-local", retrieveTenantCredential(f.acme, t, f.svc, "db"))
}

// TestCredentialService_TenantHardDeleteWithMigrationPending proves a hard
// delete on a tenant whose legacy migration has not run yet migrates first:
// the barrier's old record is consumed, so no later operation brings the
// deleted credential back, and the other tenant never sees it.
func TestCredentialService_TenantHardDeleteWithMigrationPending(t *testing.T) {
	f := newTenantCredentialFixture(t)
	tb, err := f.registry.GetTenant("acme")
	require.NoError(t, err)
	b := tb.Barrier()
	require.NoError(t, b.Put(f.system, "credentials/db", []byte("node-local")))
	kv, err := f.homes.HomeStore(f.system, "acme")
	require.NoError(t, err)
	home, err := credentials.NewKVStore(kv)
	require.NoError(t, err)
	homeKeys, err := home.List(f.system, "")
	require.NoError(t, err)
	require.Empty(t, homeKeys, "the migration is still pending")

	require.NoError(t, f.svc.CredentialDelete(f.acme, "db"))

	legacy, err := b.List(f.system, "credentials/")
	require.NoError(t, err)
	assert.NotContains(t, legacy, "credentials/db", "the delete consumed the legacy record")
	_, err = f.svc.CredentialRetrieveBuffer(f.acme, "db")
	require.ErrorIs(t, err, credentials.ErrCredentialNotFound)
	// A later operation that would migrate does not bring the record back.
	require.NoError(t, f.svc.CredentialStore(f.acme, "other", []byte("v")))
	names, err := f.svc.CredentialList(f.acme)
	require.NoError(t, err)
	assert.NotContains(t, names, "db")
	assert.Contains(t, names, "other")
	_, err = f.svc.CredentialRetrieveBuffer(f.acme, "db")
	require.ErrorIs(t, err, credentials.ErrCredentialNotFound)
	// The other tenant neither sees nor deletes acme's credential: its
	// delete of the name reaches only its own store, where it is absent.
	globexNames, err := f.svc.CredentialList(f.globex)
	require.NoError(t, err)
	assert.NotContains(t, globexNames, "other")
	require.NoError(t, f.svc.CredentialDelete(f.globex, "other"))
	assert.Equal(t, "v", retrieveTenantCredential(f.acme, t, f.svc, "other"))
}

// CredentialStrategy reports the tenant store's strategy without running its
// pending migration: the barrier's old record stays and nothing reaches the
// home store, until an operation that reads or writes credentials runs.
func TestCredentialService_TenantStrategyDoesNotMigrate(t *testing.T) {
	f := newTenantCredentialFixture(t)
	tb, err := f.registry.GetTenant("acme")
	require.NoError(t, err)
	b := tb.Barrier()
	require.NoError(t, b.Put(f.system, "credentials/db", []byte("node-local")))
	kv, err := f.homes.HomeStore(f.system, "acme")
	require.NoError(t, err)
	home, err := credentials.NewKVStore(kv)
	require.NoError(t, err)

	strategy, err := f.svc.CredentialStrategy(f.acme)
	require.NoError(t, err)
	assert.Equal(t, credentials.StrategyBarrier, strategy)
	_, err = b.Get(f.system, "credentials/db")
	require.NoError(t, err, "the old record is not migrated")
	keys, err := home.List(f.system, "__sys:")
	require.NoError(t, err)
	assert.Empty(t, keys, "no migration record reaches the home store")

	assert.Equal(t, "node-local", retrieveTenantCredential(f.acme, t, f.svc, "db"))
	_, err = b.Get(f.system, "credentials/db")
	require.Error(t, err, "the next read runs the migration")
	keys, err = home.List(f.system, "__sys:")
	require.NoError(t, err)
	assert.NotEmpty(t, keys, "the migrated record reaches the home store")
}

var errInjectedClaimRead = errors.New("injected migration claim read fault")

// claimFaultKV is an atomic home store whose reads of a migration claim
// fail while fail is set, so a tenant's pending legacy migration fails
// before it writes anything.
type claimFaultKV struct {
	*kvstoretest.GuardedMemoryStore
	fail atomic.Bool
}

func (s *claimFaultKV) Get(ctx context.Context, key string) ([]byte, error) {
	if s.fail.Load() && strings.HasPrefix(key, credentials.MigrationClaimPrefix) {
		return nil, errInjectedClaimRead
	}
	return s.GuardedMemoryStore.Get(ctx, key)
}

// claimFaultHomes serves acme's home from one claimFaultKV.
type claimFaultHomes struct {
	*memoryHomes
	acme *claimFaultKV
}

func (h claimFaultHomes) HomeStore(ctx context.Context, tenantID string) (kvstore.KVStore, error) {
	if tenantID == "acme" {
		return h.acme, nil
	}
	return h.memoryHomes.HomeStore(ctx, tenantID)
}

// TestCredentialService_TenantLifecycleOwnsMigrationFailure: TenantStore
// returns before migrating, so a lifecycle mutation that passes its checks
// runs the tenant's pending legacy migration itself. When that migration
// fails, the mutation returns the migration's error (an *OperationError with
// Op "migrate" wrapping the cause) and applies nothing: the barrier's old
// record stays and the home store stays empty. Once the fault clears, the
// same call, retried before any other call, runs the migration itself,
// consumes the legacy records and applies. Undelete and destroy start from a
// legacy credential soft-deleted in the old layout.
func TestCredentialService_TenantLifecycleOwnsMigrationFailure(t *testing.T) {
	// legacyDeletedMeta marks the legacy credential soft-deleted in the old
	// credentials/ layout, the precondition undelete and destroy act on.
	const legacyDeletedMeta = `{"current_version":1,"deleted_at":"2026-10-01T00:00:00Z"}`
	for name, tc := range map[string]struct {
		// deleted writes the legacy record soft-deleted.
		deleted bool
		call    func(lc CredentialLifecycleServicer, ctx context.Context) error
		// applied checks the retried mutation's effect.
		applied func(t *testing.T, info *credentials.CredentialInfo)
	}{
		"soft delete": {
			call: func(lc CredentialLifecycleServicer, ctx context.Context) error {
				return lc.CredentialSoftDelete(ctx, "db")
			},
			applied: func(t *testing.T, info *credentials.CredentialInfo) {
				assert.False(t, info.DeletedAt.IsZero(), "the retried soft delete is applied")
			},
		},
		"metadata": {
			call: func(lc CredentialLifecycleServicer, ctx context.Context) error {
				return lc.CredentialSetMetadata(ctx, "db", map[string]string{"k": "v"})
			},
			applied: func(t *testing.T, info *credentials.CredentialInfo) {
				assert.True(t, info.DeletedAt.IsZero(), "the credential stays live")
				assert.Equal(t, map[string]string{"k": "v"}, info.Metadata, "the retried metadata is applied")
			},
		},
		"undelete": {
			deleted: true,
			call: func(lc CredentialLifecycleServicer, ctx context.Context) error {
				return lc.CredentialUndelete(ctx, "db")
			},
			applied: func(t *testing.T, info *credentials.CredentialInfo) {
				assert.True(t, info.DeletedAt.IsZero(), "the retried undelete is applied")
				assert.Empty(t, info.Destroyed)
			},
		},
		"destroy": {
			deleted: true,
			call: func(lc CredentialLifecycleServicer, ctx context.Context) error {
				return lc.CredentialDestroyVersions(ctx, "db", 1)
			},
			applied: func(t *testing.T, info *credentials.CredentialInfo) {
				assert.Equal(t, []uint64{1}, info.Destroyed, "the retried destroy is applied")
				assert.False(t, info.DeletedAt.IsZero(), "the credential stays soft-deleted")
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newTenantCredentialFixture(t)
			svc := f.svc.(*CredentialService)
			svc.creds.SetSealedFormatGate(func() bool { return true })
			acmeKV := &claimFaultKV{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
			acmeKV.fail.Store(true)
			svc.SetTenantHomes(claimFaultHomes{memoryHomes: f.homes, acme: acmeKV})
			tb, err := f.registry.GetTenant("acme")
			require.NoError(t, err)
			b := tb.Barrier()
			legacy := map[string]string{"credentials/db": "node-local"}
			if tc.deleted {
				legacy["credentials/db#meta"] = legacyDeletedMeta
			}
			for k, v := range legacy {
				require.NoError(t, b.Put(f.system, k, []byte(v)))
			}
			lc, err := CredentialLifecycle(f.svc)
			require.NoError(t, err)

			err = tc.call(lc, f.acme)
			require.ErrorIs(t, err, errInjectedClaimRead, "the migration's error is the call's")
			var opErr *credentials.OperationError
			require.ErrorAs(t, err, &opErr)
			assert.Equal(t, "migrate", opErr.Op)
			for k, v := range legacy {
				value, err := b.Get(f.system, k)
				require.NoError(t, err, "the barrier's old record %s is not migrated", k)
				assert.Equal(t, v, string(value))
			}
			keys, err := acmeKV.List(f.system, "")
			require.NoError(t, err)
			assert.Empty(t, keys, "nothing reaches the home store: neither migration nor mutation")

			// The retry is the first call after the fault clears: it must
			// run the pending migration itself, then apply.
			acmeKV.fail.Store(false)
			require.NoError(t, tc.call(lc, f.acme), "the call succeeds once the fault clears")
			left, err := b.List(f.system, "credentials/")
			require.NoError(t, err)
			for k := range legacy {
				assert.NotContains(t, left, k, "the retried call consumed the legacy record")
			}
			info, err := lc.CredentialDescribe(f.acme, "db")
			require.NoError(t, err)
			tc.applied(t, info)
		})
	}
}

func retrieveTenantCredential(ctx context.Context, t *testing.T, svc CredentialServicer, name string) string {
	t.Helper()
	buf, err := svc.CredentialRetrieveBuffer(ctx, name)
	require.NoError(t, err)
	defer buf.Destroy()
	var out string
	require.NoError(t, buf.WithBytes(func(b []byte) error {
		out = string(b)
		return nil
	}))
	return out
}

var errTenantLookup = errors.New("tenant lookup failed")

type failingTenantBarriers struct{}

func (failingTenantBarriers) GetTenant(string) (*seal.TenantBarrier, error) {
	return nil, errTenantLookup
}

func (failingTenantBarriers) ListTenants() []string { return []string{"acme"} }

var _ CredentialTenantBarriers = failingTenantBarriers{}
