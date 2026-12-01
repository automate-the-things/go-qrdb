package node

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestStandaloneNode_BackupRestoreUnits: an embedded standalone node backs
// up its units -- the system store and every tenant home -- not the empty
// LocalBackend shard set; a tenant and database selection captures only that
// tenant, which a fresh node restores (creating the tenant); and the units
// follow the system-scope recycle onto the rebuilt store (go-qrdb#1777).
func TestStandaloneNode_BackupRestoreUnits(t *testing.T) {
	ctx := context.Background()
	destination := filepath.Join(t.TempDir(), "repo")
	// A standalone backup is always encrypted: the software key-wrap
	// provider's key file, shared by both nodes.
	keyDir := t.TempDir()
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 7)
	}
	require.NoError(t, os.WriteFile(filepath.Join(keyDir, "backup.key"), key, 0o600))
	serverOpts := []server.ServerOption{server.WithKeyDir(keyDir)}

	cfg := newTenantIsolationConfig(t)
	cfg.Backup.Destination = localDestination(destination)
	src, err := NewStandaloneNode(ctx, cfg, serverOpts,
		WithTenantIsolation(), WithDefaultTenantEntitlements(volumeEntitlements()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = src.Close() })

	createDefaultPool(t, src)
	_, err = src.Services().Tenant.CreateTenant(ctx, "acme", "Acme Corp",
		tenant.IsolationVolume, tenant.WithBarrierAutoUnseal(true))
	require.NoError(t, err)
	acme, err := src.tenantHosts.Services(ctx, "acme")
	require.NoError(t, err)
	// One key in the tenant's default database, one outside every database:
	// a database selection carries the first and not the second.
	inDB := string(server.TenantDatabasePrefix("acme")(tenant.DefaultDatabase)[0]) + "k"
	require.NoError(t, acme.KV.Put(ctx, inDB, []byte("v")))
	require.NoError(t, acme.KV.Put(ctx, "outside", []byte("x")))
	require.NoError(t, src.Services().KV.Put(ctx, "sys", []byte("1")))

	opts := service.BackupOptions{
		Destination: "standalone-units",
		Compression: service.CompressionNone,
		KeyRef:      "backup.key",
	}
	all, err := src.Services().Backup.CreateBackup(ctx, opts)
	require.NoError(t, err, "unfiltered backup")
	require.Equal(t, 2, all.ShardCount, "an unfiltered backup captures the system unit and the tenant unit")

	selected := opts
	selected.Tenants = []string{"acme"}
	selected.Databases = []string{tenant.DefaultDatabase}
	one, err := src.Services().Backup.CreateBackup(ctx, selected)
	require.NoError(t, err, "tenant and database selection")
	require.Equal(t, 1, one.ShardCount, "the selection captures the tenant unit alone")

	// A system-scope recycle rebuilds the system store; the units follow it.
	require.NoError(t, src.EnableEncryption(ctx, service.BarrierScope{Kind: service.ScopeSystem}, seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(context.Background(), []byte("system-pass")),
	}))
	recycled, err := src.Services().Backup.CreateBackup(ctx, opts)
	require.NoError(t, err, "unfiltered backup after the recycle")
	require.Equal(t, 2, recycled.ShardCount)
	require.NoError(t, src.Close())

	cfg2 := newTenantIsolationConfig(t)
	cfg2.Backup.Destination = localDestination(destination)
	dst, err := NewStandaloneNode(ctx, cfg2, serverOpts,
		WithTenantIsolation(), WithDefaultTenantEntitlements(volumeEntitlements()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = dst.Close() })
	createDefaultPool(t, dst)

	res, err := dst.Services().Backup.RestoreBackup(ctx, service.RestoreOptions{
		BackupID:  one.ID,
		Tenants:   []string{"acme"},
		Databases: []string{tenant.DefaultDatabase},
	})
	require.NoError(t, err, "selective restore onto a fresh node")
	require.Empty(t, res.Errors)

	restored, err := dst.tenantHosts.Services(ctx, "acme")
	require.NoError(t, err)
	awaitReadIndexReady(ctx, t, restored.KV, inDB)
	got, err := restored.KV.Get(ctx, inDB)
	require.NoError(t, err)
	require.Equal(t, "v", string(got))
	_, err = restored.KV.Get(ctx, "outside")
	require.Error(t, err, "a key outside the selected database was restored")

	// The unit carried acme's catalog record: the fresh node's tenant
	// catalog -- what a public request for acme resolves against -- holds
	// the tenant, served here, and not only its home store.
	info, err := dst.Services().Tenant.GetTenant(ctx, "acme")
	require.NoError(t, err, "the restored tenant is unknown to the target's catalog")
	require.Equal(t, "Acme Corp", info.Name)
	require.Equal(t, tenant.IsolationVolume, info.IsolationType)
	require.Nil(t, info.Refusal, "the restored tenant is refused on the target")
}
