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

package lifecycle_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

const (
	keyedStrategy   seal.StrategyID = "test-kms"
	keyedRef                        = "kms://owner-key"
	keyedPassphrase                 = "keyed-node-passphrase"
)

// keyedNode is a standalone node, with no cluster sealing, over stores that
// outlive its restarts: its data, its system barrier's and its tenants'
// volume.
type keyedNode struct {
	node     *lifecycle.Node
	registry *seal.BarrierRegistry
	provider *sealtest.KeyProvider

	data    storage.Storage
	system  seal.StorageBackend
	dir     string
	volumes []seal.Option
	stop    func()
}

func newKeyedNode(t *testing.T) *keyedNode {
	t.Helper()
	allocator, resolver, _ := sealtest.ShareableVolumeComponents(t)
	k := &keyedNode{
		provider: sealtest.NewKeyProvider(), data: memory.NewStorage(), system: seal.NewMemoryBackend(),
		dir: t.TempDir(), volumes: []seal.Option{seal.WithVolumeAllocator(allocator), seal.WithVolumeResolver(resolver)},
	}
	k.boot(t)
	t.Cleanup(func() { k.stop() })
	return k
}

// boot starts the node: the system barrier is opened, every tenant barrier
// restored as the volumes hold it, and the services built over both.
func (k *keyedNode) boot(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte(keyedPassphrase))
	require.NoError(t, err)
	barrier, err := seal.NewStorageBarrier(slog.Default(), k.system, seal.BarrierConfig{RootKeyPath: "root-key"}, strategy)
	require.NoError(t, err)
	creds := seal.MustCredentials(ctx, []byte(keyedPassphrase))
	if !barrier.Status().InitializedAt.IsZero() {
		require.NoError(t, barrier.Unseal(ctx, creds))
	} else {
		require.NoError(t, barrier.Initialize(ctx, creds))
	}

	stores := pebblestore.NewPerTenantRegistry()
	k.registry, err = seal.NewBarrierRegistry(slog.Default(), barrier,
		append([]seal.Option{seal.WithPerTenantRegistry(stores)}, k.volumes...)...)
	require.NoError(t, err)
	require.NoError(t, k.registry.RestoreVolumeTenants(ctx))
	credSvc, err := credentials.NewCredentialService(&credentials.Config{Strategy: "barrier"}, barrier, slog.Default())
	require.NoError(t, err)

	hub := watch.NewHub()
	k.node, err = lifecycle.BuildServices(ctx, lifecycle.Infra{
		Host:               backend.NewLocalBackend(engine.NewKVEngine(k.data)),
		WatchHub:           hub,
		DataDir:            k.dir,
		SealBarrier:        barrier,
		BarrierRegistry:    k.registry,
		BarrierKeyProvider: k.provider,
		CredentialCoreSvc:  credSvc,
		KeyWrapRegistry:    fakeSoftwareKeyWrapRegistry(),
	})
	require.NoError(t, err)
	node := k.node
	k.stop = func() {
		require.NoError(t, node.Stop(ctx))
		hub.Close()
		require.NoError(t, stores.CloseAll(ctx))
	}
}

func (k *keyedNode) restart(t *testing.T) {
	t.Helper()
	k.stop()
	k.boot(t)
}

// keyTenant creates id and initializes its barrier under its owner's key
// reference, from a statement the owner signed, and stores a value in it.
func (k *keyedNode) keyTenant(t *testing.T, id string) {
	t.Helper()
	ctx := context.Background()
	_, err := k.node.Tenant.CreateTenant(ctx, id, id, tenant.IsolationBarrier, tenanttest.FirstAdmin())
	require.NoError(t, err)
	_, err = k.node.Tenant.UpdateEntitlements(ctx, id, &quota.Entitlements{AllowedBarrierModes: []string{string(keyedStrategy)}})
	require.NoError(t, err)

	owner, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	thumbprint, err := user.PublicKeySPKIThumbprint(owner.Public())
	require.NoError(t, err)
	require.NoError(t, k.node.BarrierInit.Anchors.PinFirstAdmin(ctx, clusterseal.TenantBarrier(id), thumbprint))
	signed, err := barrierinit.Sign(owner, barrierinit.InitStatement{
		Barrier: clusterseal.TenantBarrier(id), Epoch: 1, IssuedAt: time.Now().Unix(),
		StrategyID: keyedStrategy, KeyRef: keyedRef,
	})
	require.NoError(t, err)
	statement, err := signed.Marshal()
	require.NoError(t, err)
	_, err = k.node.Tenant.TenantBarrierInitWithStrategy(barrierOwner(id), id, nil, 0, 0, keyedStrategy, nil,
		tenant.WithInitStatement(statement), tenant.WithBarrierKeyRef(keyedRef))
	require.NoError(t, err)
	tb, err := k.registry.GetTenant(id)
	require.NoError(t, err)
	require.NoError(t, tb.Barrier().Put(ctx, "k", []byte("v")))
}

// barrierOwner is a call by id's own admin.
func barrierOwner(id string) context.Context {
	return auth.WithIdentity(tenant.WithTenantID(context.Background(), id), &auth.Identity{Subject: "admin", TenantID: id})
}

// open reports whether id's barrier serves what was stored in it.
func (k *keyedNode) open(id string) bool {
	tb, err := k.registry.GetTenant(id)
	if err != nil || tb.IsSealed() {
		return false
	}
	got, err := tb.Barrier().Get(context.Background(), "k")
	return err == nil && string(got) == "v"
}

func (k *keyedNode) opensUnattended(t *testing.T, id string) {
	t.Helper()
	require.Eventually(t, func() bool { return k.open(id) }, 30*time.Second, 20*time.Millisecond,
		"the barrier of %s was not unsealed with no call from anyone", id)
}

// The node barrier's seal takes every tenant barrier with it, and its unseal
// brings back, with no call from the tenant, the one with a key reference.
func TestProviderUnseal_WithTheNodeBarrier(t *testing.T) {
	ctx := context.Background()
	k := newKeyedNode(t)
	k.keyTenant(t, "acme")
	// The restarted node opens the barrier from the statement's first
	// delivery. That one is spent: what opens the barrier below is the
	// statement handled again.
	k.restart(t)
	k.opensUnattended(t, "acme")

	require.NoError(t, k.registry.SealAll())
	system := k.registry.SystemBarrier()
	require.True(t, system.IsSealed())
	asked := len(k.provider.Requests())
	// Two polls pass over a sealed node barrier: nobody is asked.
	require.Never(t, func() bool { return len(k.provider.Requests()) != asked || k.open("acme") },
		2*barrierinit.DefaultPollInterval+barrierinit.DefaultPollInterval/2, 50*time.Millisecond)

	require.NoError(t, system.Unseal(ctx, seal.MustCredentials(ctx, []byte(keyedPassphrase))))
	k.opensUnattended(t, "acme")
}

// Without cluster sealing, what the owner sealed on this node stays sealed
// across its restarts, while the tenant beside it is served again; the
// owner's unseal, which takes no key, ends it.
func TestProviderUnseal_OwnerSealedSurvivesNodeRestart(t *testing.T) {
	k := newKeyedNode(t)
	k.keyTenant(t, "acme")
	k.keyTenant(t, "globex")
	require.NoError(t, k.node.Tenant.TenantBarrierSeal(barrierOwner("acme"), "acme"))

	for range 2 {
		k.restart(t)
		k.opensUnattended(t, "globex")
		require.Never(t, func() bool { return k.open("acme") }, 2*barrierinit.DefaultPollInterval, 50*time.Millisecond,
			"a barrier its owner sealed was opened by a restart")
	}

	require.Error(t, k.node.Tenant.TenantBarrierUnseal(barrierOwner("acme"), "acme", []byte("a key")))
	require.False(t, k.open("acme"))
	require.NoError(t, k.node.Tenant.TenantBarrierUnseal(barrierOwner("acme"), "acme", nil))
	require.True(t, k.open("acme"))
	k.restart(t)
	k.opensUnattended(t, "acme")
}
