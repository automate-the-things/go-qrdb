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

package main

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// provisionReclaimer is a keyspace reclaimer whose fence marker behaves the
// way the store's does: a drop leaves the tombstone, and only an unfence
// clears it.
type provisionReclaimer struct {
	marker map[string]string
}

const provisionTombstone = "\x00dropped"

func (r *provisionReclaimer) FenceDatabaseKeyspace(_ context.Context, tenantID, db, incarnation, _ string) error {
	key := tenantID + "/" + db
	if current := r.marker[key]; current != "" && current != incarnation && current != provisionTombstone {
		return &database.DropSupersededError{Name: db, TenantID: tenantID}
	}
	r.marker[key] = provisionTombstone
	return nil
}

func (r *provisionReclaimer) UnfenceDatabaseKeyspace(_ context.Context, tenantID, db, incarnation, _ string) error {
	key := tenantID + "/" + db
	if current := r.marker[key]; current != "" && current != provisionTombstone && current != incarnation {
		return &database.AlreadyExistsError{Name: db, Elsewhere: true}
	}
	r.marker[key] = incarnation
	return nil
}

func (r *provisionReclaimer) ReclaimDatabaseKeyspace(context.Context, string, string, string, string) error {
	return nil
}

var _ database.KeyspaceReclaimer = (*provisionReclaimer)(nil)

func provisionFlags(sqlDatabase string) *startFlags {
	return &startFlags{Config: qrdbconfig.Config{
		Databases: []qrdbconfig.DatabaseConfig{{Name: "orders", Backend: "memory"}},
		SQL:       qrdbconfig.SQLConfig{DefaultDatabase: sqlDatabase},
		Protocols: qrdbconfig.ProtocolsConfig{MySQL: sqlDatabase != ""},
		Raft:      qrdbconfig.RaftConfig{SMType: "memory"},
	}}
}

// memoryDefaults is a node's database_defaults naming the memory backend,
// which the --sql-default-database database, naming no backend of its own, records.
func memoryDefaults() database.ManagerOption {
	return database.WithDefaults(database.Defaults{RunMode: database.RunModeStandalone, Backend: database.BackendMemory})
}

// A configured database dropped on an earlier boot is re-provisioned once
// the reclaimer is attached -- which is why start runs provisioning after
// BuildServices -- and refused with a typed error before it, rather than
// created with its tombstone refusing every write.
func TestProvisionDatabases_DroppedConfiguredNameNeedsTheReclaimer(t *testing.T) {
	dir := t.TempDir()
	reclaimer := &provisionReclaimer{marker: map[string]string{}}
	mgr := databasetest.NewManager(nil, dir)
	mgr.SetKeyspaceReclaimer(reclaimer)
	require.NoError(t, provisionDatabases(context.Background(), provisionFlags(""), mgr, electedLeader{}))
	require.NoError(t, mgr.Drop(context.Background(), "orders"))
	require.NoError(t, mgr.Close())

	restarted := databasetest.NewManager(nil, dir)
	t.Cleanup(func() { _ = restarted.Close() })
	require.NoError(t, restarted.OpenAll(context.Background()))
	err := provisionDatabases(context.Background(), provisionFlags(""), restarted, electedLeader{})
	var required *database.ReclaimerRequiredError
	require.ErrorAs(t, err, &required)

	restarted.SetKeyspaceReclaimer(reclaimer)
	require.NoError(t, provisionDatabases(context.Background(), provisionFlags(""), restarted, electedLeader{}))
	_, err = restarted.Get("orders")
	require.NoError(t, err)
	assert.Empty(t, reclaimer.marker["/orders"], "provisioning must clear the tombstone")
}

// --sql-default-database is created with the enabled SQL protocols, and re-running
// provisioning (the in-process recycle) keeps it and its protocols.
func TestProvisionDatabases_CreatesAndKeepsTheSQLDatabase(t *testing.T) {
	mgr := databasetest.NewManager(nil, t.TempDir(),
		database.WithDefaults(database.Defaults{RunMode: database.RunModeStandalone, Backend: database.BackendMemory}))
	t.Cleanup(func() { _ = mgr.Close() })
	f := provisionFlags("shop")
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, electedLeader{}))
	db, err := mgr.Get("shop")
	require.NoError(t, err)
	assert.True(t, db.ProtocolConfig().MySQL)
	assert.Equal(t, database.BackendMemory, db.Config().Backend)

	f.Protocols.PostgreSQL = true
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, electedLeader{}))
	again, err := mgr.Get("shop")
	require.NoError(t, err)
	assert.Same(t, db, again)
	assert.True(t, again.ProtocolConfig().PostgreSQL, "an existing SQL database gains the enabled protocols")
}

// TestProvisionDatabases_SQLDatabaseRecordsTheNodeDefault proves the
// --sql-default-database database takes the node's database_defaults backend, never
// one derived from --raft-sm-type, and that the catalog records it.
func TestProvisionDatabases_SQLDatabaseRecordsTheNodeDefault(t *testing.T) {
	dir := t.TempDir()
	mgr := databasetest.NewManager(nil, dir,
		database.WithDefaults(database.Defaults{RunMode: database.RunModeStandalone, Backend: database.BackendFile}))
	f := provisionFlags("shop")
	f.Raft.SMType = "memory"
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, electedLeader{}))
	require.NoError(t, mgr.Close())

	// Reopened under another default, the database keeps what was recorded.
	reopened := databasetest.NewManager(nil, dir,
		database.WithDefaults(database.Defaults{RunMode: database.RunModeStandalone}))
	t.Cleanup(func() { _ = reopened.Close() })
	require.NoError(t, reopened.OpenAll(context.Background()))
	db, err := reopened.Get("shop")
	require.NoError(t, err)
	assert.Equal(t, database.BackendFile, db.Config().Backend, "the catalog records the node default, not the --raft-sm-type backend")
}

// The SQL database is the system tenant's: a tenant holding a database of the
// same name neither makes boot provisioning fail on an ambiguous name nor has
// its own database's protocols rewritten.
func TestProvisionDatabases_ATenantDatabaseOfTheSameNameIsLeftAlone(t *testing.T) {
	mgr := databasetest.NewManager(nil, t.TempDir(), memoryDefaults())
	t.Cleanup(func() { _ = mgr.Close() })
	f := provisionFlags("shop")
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, electedLeader{}))
	theirs, err := mgr.Create(database.DatabaseConfig{Name: "shop", TenantID: "acme", Backend: database.BackendMemory})
	require.NoError(t, err)

	f.Protocols.PostgreSQL = true
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, electedLeader{}))
	ours, err := mgr.GetOwned("shop", tenantid.System)
	require.NoError(t, err)
	assert.True(t, ours.ProtocolConfig().PostgreSQL, "the system tenant's SQL database gains the enabled protocols")
	assert.False(t, theirs.ProtocolConfig().PostgreSQL, "acme's database of the same name is not the SQL database")
}

// A configured database's SQL settings land on the system tenant's database,
// never on a tenant's database of the same name.
func TestProvisionDatabases_ConfiguredSQLSettingsSkipATenantDatabase(t *testing.T) {
	mgr := databasetest.NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	theirs, err := mgr.Create(database.DatabaseConfig{Name: "ledger", TenantID: "acme", Backend: database.BackendMemory})
	require.NoError(t, err)
	f := &startFlags{Config: qrdbconfig.Config{Databases: []qrdbconfig.DatabaseConfig{{
		Name: "ledger", Backend: string(database.BackendMemory),
		SQL: &qrdbconfig.DatabaseSQLConfig{Concurrency: string(database.ConcurrencyPessimistic)},
	}}}}
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, electedLeader{}))
	ours, err := mgr.GetOwned("ledger", tenantid.System)
	require.NoError(t, err)
	assert.Equal(t, database.ConcurrencyPessimistic, ours.SQLConfig().EffectiveConcurrency())
	assert.Equal(t, database.ConcurrencyOptimistic, theirs.SQLConfig().EffectiveConcurrency())
}

// No SQL protocol enabled means --sql-default-database is not provisioned.
func TestProvisionDatabases_SkipsTheSQLDatabaseWithoutASQLProtocol(t *testing.T) {
	mgr := databasetest.NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	f := provisionFlags("shop")
	f.Protocols.MySQL = false
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, electedLeader{}))
	var notFound *database.NotFoundError
	_, err := mgr.Get("shop")
	assert.ErrorAs(t, err, &notFound)
}

// A databases[] entry's own mysql/postgresql flags carry through to the
// provisioned database -- previously configuredDatabases built Name/
// Engine/Backend/SQL only, silently dropping them regardless of build
// tags, every boot.
func TestProvisionDatabases_ConfiguredEntryCarriesItsOwnProtocol(t *testing.T) {
	mgr := databasetest.NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	f := &startFlags{Config: qrdbconfig.Config{
		Databases: []qrdbconfig.DatabaseConfig{
			{Name: "orders", Backend: "memory", MySQL: true, PostgreSQL: true},
		},
		Raft: qrdbconfig.RaftConfig{SMType: "memory"},
	}}
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, electedLeader{}))
	db, err := mgr.Get("orders")
	require.NoError(t, err)
	assert.True(t, db.ProtocolConfig().MySQL, "configured mysql: true was dropped")
	assert.True(t, db.ProtocolConfig().PostgreSQL, "configured postgresql: true was dropped")
}

// sqlUpdateFailingManager is a real manager whose SQL-settings update fails.
type sqlUpdateFailingManager struct {
	*database.Manager
	err error
}

func (m sqlUpdateFailingManager) UpdateSQLForTenant(context.Context, string, *database.SQLConfig) error {
	return m.err
}

var _ databaseProvisioner = sqlUpdateFailingManager{}

// A databases[] entry's sql settings are applied on every boot, an existing
// database included, and a failure to apply them fails provisioning.
func TestProvisionDatabases_ConfiguredEntryAppliesItsSQLSettings(t *testing.T) {
	mgr := databasetest.NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	f := &startFlags{Config: qrdbconfig.Config{
		Databases: []qrdbconfig.DatabaseConfig{{
			Name: "orders", Backend: "memory",
			SQL: &qrdbconfig.DatabaseSQLConfig{Concurrency: string(database.ConcurrencyPessimistic)},
		}},
		Raft: qrdbconfig.RaftConfig{SMType: "memory"},
	}}
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, electedLeader{}))
	db, err := mgr.Get("orders")
	require.NoError(t, err)
	require.NotNil(t, db.SQLConfig())
	assert.Equal(t, database.ConcurrencyPessimistic, db.SQLConfig().Concurrency)

	boom := errors.New("sql settings refused")
	err = provisionDatabases(context.Background(), f, sqlUpdateFailingManager{Manager: mgr, err: boom}, electedLeader{})
	assert.ErrorIs(t, err, boom)
}

// A databases[] entry enabling etcd on a binary without qrdb_etcd is
// refused by validateConfiguredDatabases -- which start.go always calls
// before provisionDatabases, so this is where "every entry refuses before
// anything is provisioned" actually lives, not inside provisionDatabases'
// own per-entry loop. The valid entry is listed FIRST and the etcd one
// SECOND, so a check that only looked at the first entry would pass this
// test by accident.
func TestValidateConfiguredDatabases_RefusesEtcdNotCompiled(t *testing.T) {
	f := &startFlags{Config: qrdbconfig.Config{Databases: []qrdbconfig.DatabaseConfig{
		{Name: "orders", Backend: "memory"},
		{Name: "locks", Backend: "raft", Etcd: &qrdbconfig.DatabaseEtcdConfig{
			Enabled: true, ListenAddr: "127.0.0.1:2379",
		}},
	}}}
	err := validateConfiguredDatabases(f)

	if !capabilities.Has("etcd") {
		var capErr *service.CapabilityUnsupportedError
		require.ErrorAs(t, err, &capErr, "want *service.CapabilityUnsupportedError, got %T: %v", err, err)
		return
	}
	require.NoError(t, err)
}

// A databases[] entry enabling etcd on a non-raft backend is refused by
// validateConfiguredDatabases, through the same database.RefuseEtcdWithoutRaft
// Manager.create applies, so start.go refuses the list before
// provisionDatabases writes its first, valid entry. The etcd entry is listed
// second.
func TestValidateConfiguredDatabases_RefusesEtcdWithoutRaftBeforeProvisioning(t *testing.T) {
	mgr := databasetest.NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	f := &startFlags{Config: qrdbconfig.Config{
		Databases: []qrdbconfig.DatabaseConfig{
			{Name: "orders", Backend: "memory"},
			{Name: "locks", Backend: "memory", Etcd: &qrdbconfig.DatabaseEtcdConfig{
				Enabled: true, ListenAddr: "127.0.0.1:2379",
			}},
		},
		Raft: qrdbconfig.RaftConfig{SMType: "memory"},
	}}
	// start.go's order: validate every entry, then provision.
	err := validateConfiguredDatabases(f)
	if err == nil {
		err = provisionDatabases(context.Background(), f, mgr, electedLeader{})
	}
	require.Error(t, err)
	if capabilities.Has("etcd") {
		var raftErr *database.EtcdRequiresRaftBackendError
		require.ErrorAs(t, err, &raftErr, "want *database.EtcdRequiresRaftBackendError, got %T: %v", err, err)
		assert.Equal(t, "locks", raftErr.Name)
	} else {
		var capErr *service.CapabilityUnsupportedError
		require.ErrorAs(t, err, &capErr, "want *service.CapabilityUnsupportedError, got %T: %v", err, err)
	}
	_, getErr := mgr.Get("orders")
	require.Error(t, getErr, "the first entry was provisioned before the etcd entry was refused")
}

// A configured entry is never left to the node's default backend:
// DatabaseConfig.Validate refuses an entry that names none, so an etcd entry
// without a backend is refused with the rest of the list, before
// provisionDatabases writes the first, valid entry, on any node and whether
// or not the binary serves etcd. RefuseEtcdWithoutRaft therefore always sees
// the backend the entry will be created with.
func TestValidateConfiguredDatabases_RefusesDefaultBackendEtcdBeforeProvisioning(t *testing.T) {
	entries := []qrdbconfig.DatabaseConfig{
		{Name: "orders", Backend: "memory"},
		{Name: "locks", Etcd: &qrdbconfig.DatabaseEtcdConfig{
			Enabled: true, ListenAddr: "127.0.0.1:2379",
		}},
	}
	for name, defaults := range map[string]database.Defaults{
		"standalone node": {RunMode: database.RunModeStandalone, Backend: database.BackendMemory},
		"raft node":       {RunMode: database.RunModeRaft},
	} {
		t.Run(name, func(t *testing.T) {
			mgr := databasetest.NewManager(nil, t.TempDir(), database.WithDefaults(defaults))
			t.Cleanup(func() { _ = mgr.Close() })
			f := &startFlags{Config: qrdbconfig.Config{Databases: entries, Raft: qrdbconfig.RaftConfig{SMType: "memory"}}}
			// start.go's order: validate every entry, then provision.
			err := validateConfiguredDatabases(f)
			if err == nil {
				err = provisionDatabases(context.Background(), f, mgr, electedLeader{})
			}
			var invalid *database.InvalidBackendError
			require.ErrorAs(t, err, &invalid, "want *database.InvalidBackendError, got %T: %v", err, err)
			assert.Empty(t, invalid.Backend)
			_, getErr := mgr.Get("orders")
			require.Error(t, getErr, "the first entry was provisioned before the etcd entry was refused")
		})
	}
}

// A configured database's etcd block carries through to provisioning.
// provisionDatabases itself does not re-check the capability -- that is
// validateConfiguredDatabases's job (see above), and start.go always runs
// it first -- so this is exercised the same way on every build.
// The entry's backend is raft: the etcd protocol serves only a raft-backed
// database, and Manager.create refuses it on any other backend.
func TestProvisionDatabases_ConfiguredEntryCarriesEtcd(t *testing.T) {
	mgr := databasetest.NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	f := &startFlags{Config: qrdbconfig.Config{
		Databases: []qrdbconfig.DatabaseConfig{
			{Name: "locks", Backend: "raft", Etcd: &qrdbconfig.DatabaseEtcdConfig{
				Enabled: true, ListenAddr: "127.0.0.1:2379",
			}},
		},
		Raft: qrdbconfig.RaftConfig{SMType: "memory"},
	}}
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, electedLeader{}))
	db, err := mgr.Get("locks")
	require.NoError(t, err)
	require.NotNil(t, db.ProtocolConfig().Etcd)
	assert.True(t, db.ProtocolConfig().Etcd.Enabled)
}

// A --sql-default-database a drop is fencing does not fail boot; it stays fenced.
func TestProvisionDatabases_LeavesADroppingSQLDatabaseFenced(t *testing.T) {
	dir := t.TempDir()
	mgr := databasetest.NewManager(nil, dir, memoryDefaults())
	t.Cleanup(func() { _ = mgr.Close() })
	f := provisionFlags("shop")
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, electedLeader{}))
	db, err := mgr.Get("shop")
	require.NoError(t, err)
	// A drop fences the catalog record, which resolution reconciles the
	// open entry against, as well as the entry itself.
	require.NoError(t, databasetest.Catalog(dir).Update(context.Background(), db.TenantID(), db.Name(), db.Incarnation(),
		func(meta *database.DatabaseMeta) error {
			meta.Dropping = true
			meta.DropClaim = "in-flight-drop"
			return nil
		}))
	db.SetDropping(true)

	require.NoError(t, provisionDatabases(context.Background(), f, mgr, electedLeader{}))
	var dropping *database.DroppingError
	_, err = mgr.Get("shop")
	assert.ErrorAs(t, err, &dropping)
}

// A lookup failure other than not-found or dropping is returned.
func TestProvisionDatabases_ReturnsAnUnexpectedLookupFailure(t *testing.T) {
	boom := errors.New("catalog unavailable")
	err := provisionDatabases(context.Background(), &startFlags{Config: qrdbconfig.Config{SQL: qrdbconfig.SQLConfig{DefaultDatabase: "shop"}, Protocols: qrdbconfig.ProtocolsConfig{PostgreSQL: true}}}, failingProvisioner{err: boom}, electedLeader{})
	assert.ErrorIs(t, err, boom)
}

// failingProvisioner fails every lookup, standing in for a catalog read
// error no real manager produces on demand.
type failingProvisioner struct{ err error }

func (p failingProvisioner) GetOwned(string, string) (*database.Database, error) { return nil, p.err }

func (p failingProvisioner) Provision(context.Context, database.DatabaseConfig) (*database.Database, error) {
	return nil, p.err
}

func (p failingProvisioner) UpdateProtocolForTenant(context.Context, string, database.ProtocolConfig) error {
	return p.err
}

func (p failingProvisioner) UpdateSQLForTenant(context.Context, string, *database.SQLConfig) error {
	return p.err
}

// electedLeader reports the system shard's leader as known, as every node
// does once the shard has elected one.
type electedLeader struct{}

func (electedLeader) LeaderID(uint64) (uint64, bool, error) { return 1, true, nil }

// noLeader reports no known leader, as a node does before its shard's first
// election.
type noLeader struct{}

func (noLeader) LeaderID(uint64) (uint64, bool, error) { return 0, false, nil }

// Provisioning writes the drop-fence marker through Raft, so it waits for a
// leader first -- a proposal before any election is refused, not queued --
// and a wait cut short is reported before anything is created.
func TestProvisionDatabases_WaitsForALeaderBeforeWriting(t *testing.T) {
	mgr := databasetest.NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := provisionDatabases(ctx, provisionFlags(""), mgr, noLeader{})
	var provErr *DatabaseProvisionError
	require.ErrorAs(t, err, &provErr)
	assert.Equal(t, "wait for leader", provErr.Step)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Contains(t, provErr.Error(), "wait for leader")
	_, getErr := mgr.Get("orders")
	assert.Error(t, getErr, "nothing may be provisioned before a leader is known")
}

// flakyProvisioner answers *service.NotLeaderError (leader unknown) for
// the first notLeaderUntil-1 Provision/UpdateSQL/UpdateProtocol calls, then
// delegates to the wrapped provisioner -- standing in for the system
// shard's settling window immediately after server.AwaitShardLeader confirms a leader
// is locally known (go-qrdb hotfix/cakey-restart, cause 3's pattern
// reproduced at the database drop-fence write: TestDEK_Cluster_* and
// TestRaftSMOverFileStorage_ThreeNodeCluster both failed this way on a real
// multi-node cluster).
type flakyProvisioner struct {
	databaseProvisioner
	calls          int
	notLeaderUntil int
}

func (p *flakyProvisioner) transientRefusal() error {
	p.calls++
	if p.notLeaderUntil > 0 && p.calls < p.notLeaderUntil {
		return &service.NotLeaderError{ShardID: 1}
	}
	return nil
}

func (p *flakyProvisioner) Provision(ctx context.Context, cfg database.DatabaseConfig) (*database.Database, error) {
	if err := p.transientRefusal(); err != nil {
		return nil, err
	}
	return p.databaseProvisioner.Provision(ctx, cfg)
}

func (p *flakyProvisioner) UpdateSQLForTenant(ctx context.Context, name string, cfg *database.SQLConfig) error {
	if err := p.transientRefusal(); err != nil {
		return err
	}
	return p.databaseProvisioner.UpdateSQLForTenant(ctx, name, cfg)
}

func (p *flakyProvisioner) UpdateProtocolForTenant(ctx context.Context, name string, cfg database.ProtocolConfig) error {
	if err := p.transientRefusal(); err != nil {
		return err
	}
	return p.databaseProvisioner.UpdateProtocolForTenant(ctx, name, cfg)
}

// TestProvisionDatabases_RetriesTransientNotLeader proves provisionDatabases
// retries a settling-window *service.NotLeaderError on its own write calls
// rather than failing boot the moment server.AwaitShardLeader's local check is stale.
func TestProvisionDatabases_RetriesTransientNotLeader(t *testing.T) {
	mgr := databasetest.NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	flaky := &flakyProvisioner{databaseProvisioner: mgr, notLeaderUntil: 3}

	require.NoError(t, provisionDatabases(context.Background(), provisionFlags(""), flaky, electedLeader{}))
	assert.Equal(t, 3, flaky.calls)
	_, err := mgr.Get("orders")
	require.NoError(t, err)
}

// settlingLookup answers the --sql-default-database lookup with the catalog read
// error a node's GetOwned returns while the system shard settles -- a
// *service.NotLeaderError naming no leader -- for its first failLookups
// calls, then delegates. TestRollingUpgrade_RollForward_CLI's nodes failed
// boot this way: the lookup reads the catalog record through Raft.
type settlingLookup struct {
	databaseProvisioner
	lookups     int
	failLookups int
}

func (p *settlingLookup) GetOwned(name, tenantID string) (*database.Database, error) {
	p.lookups++
	if p.lookups <= p.failLookups {
		return nil, &database.CatalogReadError{Key: database.CatalogKey(tenantID, name), Err: &service.NotLeaderError{ShardID: 1}}
	}
	return p.databaseProvisioner.GetOwned(name, tenantID)
}

// TestProvisionDatabases_RetriesTheSQLDatabaseLookupWhileSettling proves the
// --sql-default-database lookup is retried through the settling window like the
// writes are, so boot provisions the database instead of failing on the
// first not-leader answer.
func TestProvisionDatabases_RetriesTheSQLDatabaseLookupWhileSettling(t *testing.T) {
	mgr := databasetest.NewManager(nil, t.TempDir(),
		database.WithDefaults(database.Defaults{RunMode: database.RunModeStandalone, Backend: database.BackendMemory}))
	t.Cleanup(func() { _ = mgr.Close() })
	lookup := &settlingLookup{databaseProvisioner: mgr, failLookups: 2}

	require.NoError(t, provisionDatabases(context.Background(), provisionFlags("shop"), lookup, electedLeader{}))
	assert.Equal(t, 3, lookup.lookups)
	db, err := mgr.Get("shop")
	require.NoError(t, err)
	assert.True(t, db.ProtocolConfig().MySQL)
}

// remoteOwned answers every configured database, and the --sql-default-database
// lookup, with the refusal of a record another member owns
// (*placement.NotAReplicaError), as Manager.Provision and GetOwned do for a
// database held on another node.
type remoteOwned struct {
	databaseProvisioner
	provisioned []string
	updates     int
}

func (p *remoteOwned) refusal(name string) error {
	return &placement.NotAReplicaError{TenantID: tenantid.System, Database: name, NodeID: "node-2",
		Replicas: []placement.Replica{{NodeID: "node-1", RaftAddr: "node-1"}}}
}

func (p *remoteOwned) Provision(_ context.Context, cfg database.DatabaseConfig) (*database.Database, error) {
	p.provisioned = append(p.provisioned, cfg.Name)
	return nil, p.refusal(cfg.Name)
}

func (p *remoteOwned) GetOwned(name, _ string) (*database.Database, error) {
	return nil, p.refusal(name)
}

func (p *remoteOwned) UpdateSQLForTenant(context.Context, string, *database.SQLConfig) error {
	p.updates++
	return nil
}

func (p *remoteOwned) UpdateProtocolForTenant(context.Context, string, database.ProtocolConfig) error {
	p.updates++
	return nil
}

// TestProvisionDatabases_RemotelyOwnedIsProvisioned proves a configured
// database, and the --sql-default-database one, that another member owns does not
// fail this node's boot: each is provisioned on its owner, every configured
// database is still attempted, and nothing is updated here.
func TestProvisionDatabases_RemotelyOwnedIsProvisioned(t *testing.T) {
	f := provisionFlags("shop")
	f.Databases = append(f.Databases, qrdbconfig.DatabaseConfig{Name: "ledger", Backend: "memory",
		SQL: &qrdbconfig.DatabaseSQLConfig{}})
	p := &remoteOwned{}

	require.NoError(t, provisionDatabases(context.Background(), f, p, electedLeader{}))
	assert.Equal(t, []string{"orders", "ledger"}, p.provisioned)
	assert.Zero(t, p.updates, "a database another member owns is updated through its owner, not here")
}

// TestProvisionDatabases_OtherErrorsStillFailBoot proves the remote-owner
// case is the only refusal boot passes over.
// sqlRaceLost finds the --sql-default-database absent, then loses its provision to
// another member: an objstore default makes that member its owner, so the
// create here is refused as remotely owned (*placement.NotAReplicaError).
type sqlRaceLost struct {
	remoteOwned
	sqlProvisioned int
}

func (p *sqlRaceLost) GetOwned(name, _ string) (*database.Database, error) {
	return nil, &database.NotFoundError{Name: name}
}

func (p *sqlRaceLost) Provision(ctx context.Context, cfg database.DatabaseConfig) (*database.Database, error) {
	if cfg.Name == "shop" {
		p.sqlProvisioned++
	}
	return p.remoteOwned.Provision(ctx, cfg)
}

// TestProvisionDatabases_SQLDatabaseProvisionedElsewhereMeanwhile proves the
// --sql-default-database another member provisions between this node's lookup and
// its create does not fail boot: the create's remote-owner refusal is passed
// over as the lookup's is.
func TestProvisionDatabases_SQLDatabaseProvisionedElsewhereMeanwhile(t *testing.T) {
	p := &sqlRaceLost{}
	require.NoError(t, provisionDatabases(context.Background(), provisionFlags("shop"), p, electedLeader{}))
	assert.Equal(t, 1, p.sqlProvisioned, "the SQL database is created once, and its refusal passed over")
	assert.Zero(t, p.updates)
}

// TestProvisionDatabases_SQLDatabaseProvisionFailureStillFailsBoot proves
// any other refusal of the --sql-default-database create still fails boot.
func TestProvisionDatabases_SQLDatabaseProvisionFailureStillFailsBoot(t *testing.T) {
	refused := errors.New("provision refused")
	p := &sqlCreateRefused{err: refused}
	err := provisionDatabases(context.Background(), provisionFlags("shop"), p, electedLeader{})
	require.ErrorIs(t, err, refused)
}

type sqlCreateRefused struct {
	sqlRaceLost
	err error
}

func (p *sqlCreateRefused) Provision(_ context.Context, cfg database.DatabaseConfig) (*database.Database, error) {
	if cfg.Name == "shop" {
		return nil, p.err
	}
	return nil, p.refusal(cfg.Name)
}

func TestProvisionDatabases_OtherErrorsStillFailBoot(t *testing.T) {
	refused := errors.New("provision refused")
	p := &failingProvision{err: refused}
	err := provisionDatabases(context.Background(), provisionFlags(""), p, electedLeader{})
	require.ErrorIs(t, err, refused)
}

type failingProvision struct {
	databaseProvisioner
	err error
}

func (p *failingProvision) Provision(context.Context, database.DatabaseConfig) (*database.Database, error) {
	return nil, p.err
}

// TestProvisionDatabases_NonLeaderErrorsDoNotRetry proves a non-transient
// failure (anything other than *service.NotLeaderError) is returned on the
// FIRST call, with no retry: waiting cannot fix it.
func TestProvisionDatabases_NonLeaderErrorsDoNotRetry(t *testing.T) {
	boom := errors.New("disk full")
	err := provisionDatabases(context.Background(), provisionFlags(""), failingProvisioner{err: boom}, electedLeader{})
	assert.ErrorIs(t, err, boom)
}

// An invalid configured database is rejected up front, with the typed
// error its validation reports, and a valid configuration passes.
func TestValidateConfiguredDatabases(t *testing.T) {
	require.NoError(t, validateConfiguredDatabases(provisionFlags("")))
	var invalid *database.InvalidBackendError
	err := validateConfiguredDatabases(&startFlags{Config: qrdbconfig.Config{Databases: []qrdbconfig.DatabaseConfig{{Name: "x", Backend: "bogus"}}}})
	assert.ErrorAs(t, err, &invalid)
}
