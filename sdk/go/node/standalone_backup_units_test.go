//go:build !integration

package node

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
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
		tenant.IsolationVolume, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin())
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

// A tenant restored whole onto a fresh node has its accounts: the unit
// carries the tenant's home records, not only its databases.
func TestStandaloneNode_TenantRestoreBringsItsUsers(t *testing.T) {
	ctx := context.Background()
	destination := filepath.Join(t.TempDir(), "repo")
	keyDir := t.TempDir()
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 3)
	}
	require.NoError(t, os.WriteFile(filepath.Join(keyDir, "backup.key"), key, 0o600))
	boot := func() *Node {
		cfg := newTenantIsolationConfig(t)
		cfg.Backup.Destination = localDestination(destination)
		n, err := NewStandaloneNode(ctx, cfg, []server.ServerOption{server.WithKeyDir(keyDir)},
			WithTenantIsolation(), WithDefaultTenantEntitlements(volumeEntitlements()))
		require.NoError(t, err)
		t.Cleanup(func() { _ = n.Close() })
		createDefaultPool(t, n)
		return n
	}

	src := boot()
	accounts := map[string]uint64{}
	for _, id := range []string{"acme", "globex"} {
		_, err := src.Services().Tenant.CreateTenant(ctx, id, id,
			tenant.IsolationVolume, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin())
		require.NoError(t, err)
		u, err := src.Services().User.CreateUser(tenant.WithTenantID(ctx, id), &user.CreateUserRequest{
			Username: "alice", Email: "alice@" + id + ".test", Name: "Alice",
			TenantID: id, AuthMethods: []string{"webauthn"},
		})
		require.NoError(t, err)
		accounts[id] = u.ID
	}
	backup, err := src.Services().Backup.CreateBackup(ctx, service.BackupOptions{
		Destination: "standalone-users",
		Compression: service.CompressionNone,
		KeyRef:      "backup.key",
		Tenants:     []string{"acme"},
	})
	require.NoError(t, err)
	require.NoError(t, src.Close())

	dst := boot()
	res, err := dst.Services().Backup.RestoreBackup(ctx, service.RestoreOptions{BackupID: backup.ID, Tenants: []string{"acme"}})
	require.NoError(t, err)
	require.Empty(t, res.Errors)
	alice, err := dst.Services().User.GetUserByUsername(tenant.WithTenantID(ctx, "acme"), "acme", "alice")
	require.NoError(t, err, "the restored tenant's user is unknown to the target")
	require.Equal(t, accounts["acme"], alice.ID)
	require.Equal(t, "alice@acme.test", alice.Email)
	_, err = dst.Services().Tenant.GetTenant(ctx, "globex")
	require.Error(t, err, "a tenant the backup did not name was restored")
}

// A database-selective restore of a named database onto a fresh node brings
// the database's catalog record with its data -- the system database's from
// the system store, an isolated tenant's from its home store -- and the
// target opens it, so the node serves the database rather than refusing it
// as unknown.
func TestStandaloneNode_DatabaseRestoreCarriesCatalogRecord(t *testing.T) {
	ctx := context.Background()
	destination := filepath.Join(t.TempDir(), "repo")
	keyDir := t.TempDir()
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 11)
	}
	require.NoError(t, os.WriteFile(filepath.Join(keyDir, "backup.key"), key, 0o600))
	serverOpts := []server.ServerOption{server.WithKeyDir(keyDir)}
	system := tenant.WithTenantID(ctx, tenantid.System)

	cfg := newTenantIsolationConfig(t)
	cfg.Backup.Destination = localDestination(destination)
	src, err := NewStandaloneNode(ctx, cfg, serverOpts,
		WithTenantIsolation(), WithDefaultTenantEntitlements(volumeEntitlements()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = src.Close() })
	createDefaultPool(t, src)

	_, err = src.Services().Database.CreateForTenant(system, database.DatabaseConfig{Name: "orders"})
	require.NoError(t, err)
	// orders1's catalog key extends orders': the selection carries the
	// one record it names and not its neighbour.
	_, err = src.Services().Database.CreateForTenant(system, database.DatabaseConfig{Name: "orders1"})
	require.NoError(t, err)
	sysKey := tenant.ComposeNamespace(tenantid.System, "orders") + "k"
	require.NoError(t, src.Services().KV.Put(ctx, sysKey, []byte("sv")))

	_, err = src.Services().Tenant.CreateTenant(ctx, "acme", "Acme Corp",
		tenant.IsolationVolume, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin())
	require.NoError(t, err)
	acmeCtx := tenant.WithTenantID(ctx, "acme")
	_, err = src.Services().Database.CreateForTenant(acmeCtx, database.DatabaseConfig{Name: "sales"})
	require.NoError(t, err)
	acme, err := src.tenantHosts.Services(ctx, "acme")
	require.NoError(t, err)
	tenantKey := string(server.TenantDatabasePrefix("acme")("sales")[0]) + "k"
	require.NoError(t, acme.KV.Put(ctx, tenantKey, []byte("tv")))

	opts := service.BackupOptions{
		Destination: "standalone-db-catalog",
		Compression: service.CompressionNone,
		KeyRef:      "backup.key",
	}
	sysSel := opts
	sysSel.Databases = []string{"orders"}
	sysBackup, err := src.Services().Backup.CreateBackup(ctx, sysSel)
	require.NoError(t, err, "system database selection")
	tenantSel := opts
	tenantSel.Tenants = []string{"acme"}
	tenantSel.Databases = []string{"sales"}
	tenantBackup, err := src.Services().Backup.CreateBackup(ctx, tenantSel)
	require.NoError(t, err, "tenant database selection")
	require.NoError(t, src.Close())

	cfg2 := newTenantIsolationConfig(t)
	cfg2.Backup.Destination = localDestination(destination)
	dst, err := NewStandaloneNode(ctx, cfg2, serverOpts,
		WithTenantIsolation(), WithDefaultTenantEntitlements(volumeEntitlements()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = dst.Close() })
	createDefaultPool(t, dst)

	res, err := dst.Services().Backup.RestoreBackup(ctx, service.RestoreOptions{
		BackupID:  sysBackup.ID,
		Databases: []string{"orders"},
	})
	require.NoError(t, err, "system database restore onto a fresh node")
	require.Empty(t, res.Errors)
	info, err := dst.Services().Database.GetForTenant(system, "orders")
	require.NoError(t, err, "the restored system database is unknown to the target")
	require.Equal(t, "orders", info.Name)
	_, err = dst.Services().Database.GetForTenant(system, "orders1")
	require.Error(t, err, "a database the selection did not name was restored")
	got, err := dst.Services().KV.Get(ctx, sysKey)
	require.NoError(t, err)
	require.Equal(t, "sv", string(got))

	res, err = dst.Services().Backup.RestoreBackup(ctx, service.RestoreOptions{
		BackupID:  tenantBackup.ID,
		Tenants:   []string{"acme"},
		Databases: []string{"sales"},
	})
	require.NoError(t, err, "tenant database restore onto a fresh node")
	require.Empty(t, res.Errors)
	tinfo, err := dst.Services().Database.GetForTenant(acmeCtx, "sales")
	require.NoError(t, err, "the restored tenant database is unknown to the target")
	require.Equal(t, "sales", tinfo.Name)
	restored, err := dst.tenantHosts.Services(ctx, "acme")
	require.NoError(t, err)
	awaitReadIndexReady(ctx, t, restored.KV, tenantKey)
	got, err = restored.KV.Get(ctx, tenantKey)
	require.NoError(t, err)
	require.Equal(t, "tv", string(got))
}
