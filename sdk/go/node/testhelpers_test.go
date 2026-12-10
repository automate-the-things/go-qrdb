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

package node

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// createDefaultPool registers the "default" pool in n's replicated volume
// catalog. A pool record is a management-plane object an operator creates
// explicitly (qrdb volume-pool create, docs/volume-pools/cli.md) -- it is
// NOT derived from storage.volume_pools, which only tells THIS node which
// local directory to map a pool name onto. Tests that configure a volume
// pool and then create an IsolationVolume/IsolationRaft tenant must create
// the pool first, exactly as an operator would.
func createDefaultPool(t *testing.T, n *Node) {
	t.Helper()
	svc := n.Services()
	require.NotNil(t, svc, "precondition: the node must have booted a service graph")
	catalog, err := volume.NewCatalog(lifecycle.NewVolumeCatalogKVServicer(svc.KV), svc.Transaction, n.volumeRegistry)
	require.NoError(t, err)
	_, err = catalog.CreatePool(context.Background(), volume.CreatePoolRequest{Name: "default"})
	require.NoError(t, err)
}

// testhelpers_test.go holds test helpers shared across build-tag boundaries
// inside this package.
//
// It carries NO build constraint on purpose. sealedStandaloneConfig used to
// live in node_test.go and newSharedTenantNode in dao_tenant_index_test.go,
// both `!integration`, while sealedwindow_test.go and zz_iam_db_test.go consume
// them under no constraint at all -- so under BUILD_TAGS+integration the helpers
// vanished and this package stopped typechecking (#203; the same shape #178
// fixed in pkg/statemachine). `make vet-tags` did not see it either, because it
// swept only the root module until #221. A test helper's constraint must be a
// SUPERSET of every caller's; the union of these callers is unconstrained, so
// this file is too.
//
// newTenantIsolationConfig comes along because newSharedTenantNode calls it:
// hoisting a helper that still reaches into a constrained one would just move
// the same defect one call deep.

// sealedStandaloneConfig returns a config with seal enabled, passphrase
// strategy, and the supplied dataDir as the pebble backend root.
func sealedStandaloneConfig(t *testing.T, dataDir string) *qrdbconfig.Config {
	t.Helper()
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = dataDir
	cfg.Databases = []qrdbconfig.DatabaseConfig{
		{Name: "default", Backend: string(database.BackendPebble)},
	}
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = "passphrase"
	cfg.Seal.RootKeyPath = "root-key"
	cfg.Seal.CredentialStrategy = "barrier"
	// Disable all network-bound protocol servers so Start() doesn't need ports.
	cfg.Protocols.REST = false
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false
	// This fixture is consumed by functional tests (seal lifecycle, barrier
	// behavior) that drive the node through its embedded client with no
	// identity bound to ctx; none of them is ABOUT authorization. Auth off
	// here is the documented, unaffected case (an embedder that installs no
	// AuthMiddleware), matching the config an operator who disables RBAC
	// runs with -- not a weakening of the embedded-authorization fix, which
	// has its own dedicated, auth-ENABLED coverage in
	// sdk/go/transport/embedded and node/auth_middleware_test.go.
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	return cfg
}

// newBarrierTenantNode boots a standalone node and creates two barrier
// tenants, the default isolation (ruling 1897): each tenant's barrier is
// registered on the node's "default" volume pool, unsealed by the system
// (auto-unseal), and its home store is opened, so every tenant's data lives
// in its own store and not in the system store.
func newBarrierTenantNode(ctx context.Context, t *testing.T) *Node {
	t.Helper()
	cfg := newTenantIsolationConfig(t)
	n, err := NewStandaloneNode(ctx, cfg, nil,
		WithTenantIsolation(),
		WithDefaultTenantEntitlements(barrierEntitlements()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	require.False(t, n.IsSealed(), "none-strategy node must boot unsealed")
	createDefaultPool(t, n)

	for _, id := range []string{"acme", "globex"} {
		createBarrierTenant(ctx, t, n, id)
	}
	return n
}

// barrierEntitlements returns the entitlement set that permits creating
// IsolationBarrier tenants with system-managed auto-unseal barriers on the
// "default" volume pool. Production operators configure entitlements via the
// operator config.
func barrierEntitlements() *quota.Entitlements {
	return &quota.Entitlements{
		AllowedIsolationModes:     []string{quota.IsolationModeBarrier},
		AllowSystemManagedBarrier: true,
		AllowVolumeStorage:        true,
		AllowedVolumePools:        []string{"default"},
	}
}

// volumeAndBarrierEntitlements permits both IsolationVolume and
// IsolationBarrier tenants with system-managed auto-unseal barriers on the
// "default" volume pool, for tests that hold one tenant of each type.
func volumeAndBarrierEntitlements() *quota.Entitlements {
	ent := barrierEntitlements()
	ent.AllowedIsolationModes = []string{quota.IsolationModeBarrier, quota.IsolationModeVolume}
	return ent
}

// createBarrierTenant creates the barrier tenant id on n with a
// system-managed, auto-unsealed barrier and opens its home store, the way a
// node serves a freshly created tenant. The node must have been booted with
// barrierEntitlements and its "default" pool created (createDefaultPool).
func createBarrierTenant(ctx context.Context, t *testing.T, n *Node, id string) {
	t.Helper()
	_, err := n.Services().Tenant.CreateTenant(ctx, id, id,
		tenant.IsolationBarrier, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin())
	require.NoErrorf(t, err, "CreateTenant(%s, IsolationBarrier)", id)
	router, ok := n.Services().StoreResolver.(tenant.HomeRouter)
	require.True(t, ok, "the node's StoreResolver must route tenant homes")
	require.NoErrorf(t, router.EnsureHome(ctx, id), "EnsureHome(%s)", id)
}

// unsealTenantBarrier initializes tenantID's barrier with a passphrase and,
// if the init left it sealed, unseals it with the same passphrase: the
// tenant-managed path a tenant owner takes on a node whose entitlements give
// no system-managed barrier, before the tenant's records are reachable.
func unsealTenantBarrier(ctx context.Context, t *testing.T, tenants tenant.TenantServicer, tenantID string) {
	t.Helper()
	passphrase := []byte("node-test-" + tenantID + "-passphrase")
	_, err := tenants.TenantBarrierInit(ctx, tenantID, passphrase, 0, 0)
	require.NoErrorf(t, err, "TenantBarrierInit(%s)", tenantID)
	st, err := tenants.TenantBarrierStatus(ctx, tenantID)
	require.NoErrorf(t, err, "TenantBarrierStatus(%s)", tenantID)
	if st.Sealed {
		require.NoErrorf(t, tenants.TenantBarrierUnseal(ctx, tenantID, passphrase), "TenantBarrierUnseal(%s)", tenantID)
	}
}

// newTenantIsolationConfig builds a minimal standalone-node Config with a
// none-strategy system barrier, a single-path volume pool, and pebble storage.
// All protocol listeners are disabled so the node binds no ports.
func newTenantIsolationConfig(t *testing.T) *qrdbconfig.Config {
	t.Helper()
	dataDir := t.TempDir()
	poolDir := t.TempDir()
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = dataDir
	cfg.Databases = []qrdbconfig.DatabaseConfig{
		{Name: "default", Backend: string(database.BackendPebble)},
	}
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = "none"
	cfg.Storage.VolumePools = []qrdbconfig.VolumePoolConfig{
		{Name: "default", Path: poolDir},
	}
	cfg.Protocols.REST = false
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false
	// See sealedStandaloneConfig's comment: this fixture's callers test
	// tenant data isolation, not RBAC.
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	return cfg
}

// volumeEntitlements returns the entitlement set that permits creating
// IsolationVolume tenants with system-managed auto-unseal barriers. These are
// used only in tests; production operators configure entitlements via the
// operator config.
func volumeEntitlements() *quota.Entitlements {
	return &quota.Entitlements{
		AllowedIsolationModes:     []string{quota.IsolationModeVolume},
		AllowVolumeStorage:        true,
		AllowSystemManagedBarrier: true,
		AllowedVolumePools:        []string{"default"},
	}
}

// closeRefusalBound bounds how long a boot or migration WAITING on the
// lifecycle gate may take to be refused once Close begins. A failure bound: a
// correct gate refuses at once, and the waiter the test watches is otherwise
// parked on a slot the test itself holds, so without the refusal it does not
// return until the test gives up.
//
// It and waitForQueuedTransition live here rather than in the `!integration`
// lifecycle_test.go because migrate_encryption_test.go, which is unconstrained,
// calls the helper too.
const closeRefusalBound = 30 * time.Second

// waitForQueuedTransition waits until a transition is blocked on n's gate.
func waitForQueuedTransition(t *testing.T, n *Node) {
	t.Helper()
	require.Eventually(t, func() bool { return n.lifeGate.waiting.Load() > 0 },
		closeRefusalBound, time.Millisecond, "the migration never queued on the lifecycle gate")
}

// newTestBarrier creates a minimal sealed StorageBarrier backed by an
// in-memory PebbleDB instance in a temp directory for use in unit tests.
func newTestBarrier(t *testing.T) (*seal.StorageBarrier, func()) {
	t.Helper()
	dir := t.TempDir()
	store, err := pebbleStorage.New(pebbleStorage.DefaultConfig(dir))
	require.NoError(t, err)

	backend := seal.NewStorageAdapter(store)
	barrier, err := seal.NewStorageBarrier(
		slog.Default(), backend,
		seal.BarrierConfig{
			RootKeyPath:     "root-key",
			PreferenceOrder: []seal.StrategyID{seal.StrategyPassphrase},
		},
		seal.NewDeferredSoftwareStrategy(),
	)
	require.NoError(t, err)
	return barrier, func() { _ = store.Close() }
}
