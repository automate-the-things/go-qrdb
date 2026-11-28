// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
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
	return &startFlags{
		databases:   []qrdbconfig.DatabaseConfig{{Name: "orders", Backend: "memory"}},
		sqlDatabase: sqlDatabase,
		enableMySQL: sqlDatabase != "",
		smType:      "memory",
	}
}

// memoryDefaults is a node's database_defaults naming the memory backend,
// which the --sql-database database, naming no backend of its own, records.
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
	require.NoError(t, provisionDatabases(context.Background(), provisionFlags(""), mgr, nil, electedLeader{}))
	require.NoError(t, mgr.Drop(context.Background(), "orders"))
	require.NoError(t, mgr.Close())

	restarted := databasetest.NewManager(nil, dir)
	t.Cleanup(func() { _ = restarted.Close() })
	require.NoError(t, restarted.OpenAll(context.Background()))
	err := provisionDatabases(context.Background(), provisionFlags(""), restarted, nil, electedLeader{})
	var required *database.ReclaimerRequiredError
	require.ErrorAs(t, err, &required)

	restarted.SetKeyspaceReclaimer(reclaimer)
	require.NoError(t, provisionDatabases(context.Background(), provisionFlags(""), restarted, nil, electedLeader{}))
	_, err = restarted.Get("orders")
	require.NoError(t, err)
	assert.Empty(t, reclaimer.marker["/orders"], "provisioning must clear the tombstone")
}

// --sql-database is created with the enabled SQL protocols, and re-running
// provisioning (the in-process recycle) keeps it and its protocols.
func TestProvisionDatabases_CreatesAndKeepsTheSQLDatabase(t *testing.T) {
	mgr := databasetest.NewManager(nil, t.TempDir(),
		database.WithDefaults(database.Defaults{RunMode: database.RunModeStandalone, Backend: database.BackendMemory}))
	t.Cleanup(func() { _ = mgr.Close() })
	f := provisionFlags("shop")
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, nil, electedLeader{}))
	db, err := mgr.Get("shop")
	require.NoError(t, err)
	assert.True(t, db.ProtocolConfig().MySQL)
	assert.Equal(t, database.BackendMemory, db.Config().Backend)

	f.enablePgSQL = true
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, nil, electedLeader{}))
	again, err := mgr.Get("shop")
	require.NoError(t, err)
	assert.Same(t, db, again)
	assert.True(t, again.ProtocolConfig().PostgreSQL, "an existing SQL database gains the enabled protocols")
}

// TestProvisionDatabases_SQLDatabaseRecordsTheNodeDefault proves the
// --sql-database database takes the node's database_defaults backend, never
// one derived from --sm, and that the catalog records it.
func TestProvisionDatabases_SQLDatabaseRecordsTheNodeDefault(t *testing.T) {
	dir := t.TempDir()
	mgr := databasetest.NewManager(nil, dir,
		database.WithDefaults(database.Defaults{RunMode: database.RunModeStandalone, Backend: database.BackendFile}))
	f := provisionFlags("shop")
	f.smType = "memory"
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, nil, electedLeader{}))
	require.NoError(t, mgr.Close())

	// Reopened under another default, the database keeps what was recorded.
	reopened := databasetest.NewManager(nil, dir,
		database.WithDefaults(database.Defaults{RunMode: database.RunModeStandalone}))
	t.Cleanup(func() { _ = reopened.Close() })
	require.NoError(t, reopened.OpenAll(context.Background()))
	db, err := reopened.Get("shop")
	require.NoError(t, err)
	assert.Equal(t, database.BackendFile, db.Config().Backend, "the catalog records the node default, not the --sm backend")
}

// The SQL database is the system tenant's: a tenant holding a database of the
// same name neither makes boot provisioning fail on an ambiguous name nor has
// its own database's protocols rewritten.
func TestProvisionDatabases_ATenantDatabaseOfTheSameNameIsLeftAlone(t *testing.T) {
	mgr := databasetest.NewManager(nil, t.TempDir(), memoryDefaults())
	t.Cleanup(func() { _ = mgr.Close() })
	f := provisionFlags("shop")
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, nil, electedLeader{}))
	theirs, err := mgr.Create(database.DatabaseConfig{Name: "shop", TenantID: "acme", Backend: database.BackendMemory})
	require.NoError(t, err)

	f.enablePgSQL = true
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, nil, electedLeader{}))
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
	f := &startFlags{databases: []qrdbconfig.DatabaseConfig{{
		Name: "ledger", Backend: string(database.BackendMemory),
		SQL: &qrdbconfig.DatabaseSQLConfig{Concurrency: string(database.ConcurrencyPessimistic)},
	}}}
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, nil, electedLeader{}))
	ours, err := mgr.GetOwned("ledger", tenantid.System)
	require.NoError(t, err)
	assert.Equal(t, database.ConcurrencyPessimistic, ours.SQLConfig().EffectiveConcurrency())
	assert.Equal(t, database.ConcurrencyOptimistic, theirs.SQLConfig().EffectiveConcurrency())
}

// No SQL protocol enabled means --sql-database is not provisioned.
func TestProvisionDatabases_SkipsTheSQLDatabaseWithoutASQLProtocol(t *testing.T) {
	mgr := databasetest.NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	f := provisionFlags("shop")
	f.enableMySQL = false
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, nil, electedLeader{}))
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
	f := &startFlags{
		databases: []qrdbconfig.DatabaseConfig{
			{Name: "orders", Backend: "memory", MySQL: true, PostgreSQL: true},
		},
		smType: "memory",
	}
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, nil, electedLeader{}))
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
	f := &startFlags{
		databases: []qrdbconfig.DatabaseConfig{{
			Name: "orders", Backend: "memory",
			SQL: &qrdbconfig.DatabaseSQLConfig{Concurrency: string(database.ConcurrencyPessimistic)},
		}},
		smType: "memory",
	}
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, nil, electedLeader{}))
	db, err := mgr.Get("orders")
	require.NoError(t, err)
	require.NotNil(t, db.SQLConfig())
	assert.Equal(t, database.ConcurrencyPessimistic, db.SQLConfig().Concurrency)

	boom := errors.New("sql settings refused")
	err = provisionDatabases(context.Background(), f, sqlUpdateFailingManager{Manager: mgr, err: boom}, nil, electedLeader{})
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
	f := &startFlags{
		databases: []qrdbconfig.DatabaseConfig{
			{Name: "orders", Backend: "memory"},
			{Name: "locks", Backend: "memory", Etcd: &qrdbconfig.DatabaseEtcdConfig{
				Enabled: true, ListenAddr: "127.0.0.1:2379",
			}},
		},
	}
	err := validateConfiguredDatabases(f)

	if !capabilities.Has("etcd") {
		var capErr *service.CapabilityUnsupportedError
		require.ErrorAs(t, err, &capErr, "want *service.CapabilityUnsupportedError, got %T: %v", err, err)
		return
	}
	require.NoError(t, err)
}

// A configured database's etcd block carries through to provisioning.
// provisionDatabases itself does not re-check the capability -- that is
// validateConfiguredDatabases's job (see above), and start.go always runs
// it first -- so this is exercised the same way on every build.
func TestProvisionDatabases_ConfiguredEntryCarriesEtcd(t *testing.T) {
	mgr := databasetest.NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	f := &startFlags{
		databases: []qrdbconfig.DatabaseConfig{
			{Name: "locks", Backend: "memory", Etcd: &qrdbconfig.DatabaseEtcdConfig{
				Enabled: true, ListenAddr: "127.0.0.1:2379",
			}},
		},
		smType: "memory",
	}
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, nil, electedLeader{}))
	db, err := mgr.Get("locks")
	require.NoError(t, err)
	require.NotNil(t, db.ProtocolConfig().Etcd)
	assert.True(t, db.ProtocolConfig().Etcd.Enabled)
}

// A --sql-database a drop is fencing does not fail boot; it stays fenced.
func TestProvisionDatabases_LeavesADroppingSQLDatabaseFenced(t *testing.T) {
	dir := t.TempDir()
	mgr := databasetest.NewManager(nil, dir, memoryDefaults())
	t.Cleanup(func() { _ = mgr.Close() })
	f := provisionFlags("shop")
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, nil, electedLeader{}))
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

	require.NoError(t, provisionDatabases(context.Background(), f, mgr, nil, electedLeader{}))
	var dropping *database.DroppingError
	_, err = mgr.Get("shop")
	assert.ErrorAs(t, err, &dropping)
}

// A lookup failure other than not-found or dropping is returned.
func TestProvisionDatabases_ReturnsAnUnexpectedLookupFailure(t *testing.T) {
	boom := errors.New("catalog unavailable")
	err := provisionDatabases(context.Background(), &startFlags{sqlDatabase: "shop", enablePgSQL: true}, failingProvisioner{err: boom}, nil, electedLeader{})
	assert.ErrorIs(t, err, boom)
}

// In raft mode the first node to provision a local database owns it; on
// every other node Provision and GetOwned refuse with NotAReplicaError.
// Boot skips such a database -- it neither fails nor applies its SQL or
// protocol settings, which the provisioner would refuse the same way.
func TestProvisionDatabases_SkipsADatabaseHeldByAnotherNode(t *testing.T) {
	held := &placement.NotAReplicaError{TenantID: "system", Database: "orders", NodeID: "node-b"}
	f := &startFlags{
		databases: []qrdbconfig.DatabaseConfig{{
			Name: "orders", Backend: "memory",
			SQL: &qrdbconfig.DatabaseSQLConfig{Concurrency: string(database.ConcurrencyPessimistic)},
		}},
		sqlDatabase: "shop",
		enablePgSQL: true,
		smType:      "memory",
	}
	require.NoError(t, provisionDatabases(context.Background(), f, failingProvisioner{err: held}, nil, electedLeader{}))
}

// recordingPlacer records each database handed to it for placement.
type recordingPlacer struct{ names []string }

func (p *recordingPlacer) PlaceProvisioned(_ context.Context, db *database.Database) error {
	p.names = append(p.names, db.Info().Name)
	return nil
}

// TestProvisionDatabases_PlacesEachProvisionedDatabase covers boot
// provisioning on Raft: every database it opens is handed to the placer, so a
// placement row exists and the reconciler starts its group.
func TestProvisionDatabases_PlacesEachProvisionedDatabase(t *testing.T) {
	mgr := databasetest.NewManager(nil, t.TempDir(),
		database.WithDefaults(database.Defaults{RunMode: database.RunModeStandalone, Backend: database.BackendMemory}))
	t.Cleanup(func() { _ = mgr.Close() })
	f := provisionFlags("shop")
	f.databases = []qrdbconfig.DatabaseConfig{{Name: "orders", Backend: "memory"}}
	placer := &recordingPlacer{}
	require.NoError(t, provisionDatabases(context.Background(), f, mgr, placer, electedLeader{}))
	assert.Equal(t, []string{"orders", "shop"}, placer.names)
}

// TestProvisionDatabases_DoesNotPlaceADatabaseHeldElsewhere covers a database
// another node holds: this node did not open it, so it places nothing.
func TestProvisionDatabases_DoesNotPlaceADatabaseHeldElsewhere(t *testing.T) {
	held := &placement.NotAReplicaError{TenantID: "system", Database: "orders", NodeID: "node-b"}
	f := &startFlags{
		databases:   []qrdbconfig.DatabaseConfig{{Name: "orders", Backend: "memory"}},
		sqlDatabase: "shop",
		enablePgSQL: true,
		smType:      "memory",
	}
	placer := &recordingPlacer{}
	require.NoError(t, provisionDatabases(context.Background(), f, failingProvisioner{err: held}, placer, electedLeader{}))
	assert.Empty(t, placer.names)
}

// A --sql-database this node has never seen, whose provision another node
// already holds, is skipped the same way: boot neither fails nor creates it.
func TestProvisionDatabases_SkipsASQLDatabaseHeldByAnotherNode(t *testing.T) {
	held := &placement.NotAReplicaError{TenantID: "system", Database: "shop", NodeID: "node-b"}
	f := &startFlags{sqlDatabase: "shop", enablePgSQL: true, smType: "memory"}
	dbs := heldOnProvision{held: held}
	require.NoError(t, provisionDatabases(context.Background(), f, dbs, nil, electedLeader{}))
}

// heldOnProvision has no database of any name, and refuses each provision
// as a database another node holds.
type heldOnProvision struct {
	failingProvisioner
	held error
}

func (p heldOnProvision) GetOwned(name, _ string) (*database.Database, error) {
	return nil, &database.NotFoundError{Name: name}
}

func (p heldOnProvision) Provision(context.Context, database.DatabaseConfig) (*database.Database, error) {
	return nil, p.held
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

	err := provisionDatabases(ctx, provisionFlags(""), mgr, nil, noLeader{})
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

	require.NoError(t, provisionDatabases(context.Background(), provisionFlags(""), flaky, nil, electedLeader{}))
	assert.Equal(t, 3, flaky.calls)
	_, err := mgr.Get("orders")
	require.NoError(t, err)
}

// TestProvisionDatabases_NonLeaderErrorsDoNotRetry proves a non-transient
// failure (anything other than *service.NotLeaderError) is returned on the
// FIRST call, with no retry: waiting cannot fix it.
func TestProvisionDatabases_NonLeaderErrorsDoNotRetry(t *testing.T) {
	boom := errors.New("disk full")
	err := provisionDatabases(context.Background(), provisionFlags(""), failingProvisioner{err: boom}, nil, electedLeader{})
	assert.ErrorIs(t, err, boom)
}

// A raft database's shard-ID claim is refused until cluster-shard-ids
// activates, which happens in the background after the feature gate starts.
// Boot retries that refusal, and only that one, within a bounded budget, and
// past it fails with a clear step rather than hanging.
func TestWhileShardIDsActivate(t *testing.T) {
	notActive := &feature.NotActiveError{Feature: featuregate.ClusterShardIDs}

	t.Run("retries until active", func(t *testing.T) {
		calls := 0
		err := whileShardIDsActivate(context.Background(), time.Minute, time.Millisecond, func() error {
			calls++
			if calls < 3 {
				return notActive
			}
			return nil
		})
		require.NoError(t, err)
		assert.Equal(t, 3, calls)
	})

	t.Run("other errors return at once", func(t *testing.T) {
		boom := errors.New("disk full")
		calls := 0
		err := whileShardIDsActivate(context.Background(), time.Minute, time.Millisecond, func() error {
			calls++
			return boom
		})
		assert.ErrorIs(t, err, boom)
		assert.Equal(t, 1, calls)
	})

	t.Run("bounded by the budget", func(t *testing.T) {
		err := whileShardIDsActivate(context.Background(), 0, time.Millisecond, func() error { return notActive })
		var provErr *DatabaseProvisionError
		require.ErrorAs(t, err, &provErr)
		assert.Equal(t, "wait for cluster-shard-ids to activate", provErr.Step)
		var got *feature.NotActiveError
		assert.ErrorAs(t, err, &got)
	})

	t.Run("cancelled context stops the wait", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := whileShardIDsActivate(ctx, time.Minute, time.Hour, func() error { return notActive })
		assert.ErrorIs(t, err, context.Canceled)
	})
}

// gateClosedProvisioner refuses the create of one database with the
// cluster-shard-ids refusal its shard-ID claim returns until the feature
// activates, then provisions it.
type gateClosedProvisioner struct {
	databaseProvisioner
	name    string
	refuse  int
	refused int
}

func (p *gateClosedProvisioner) Provision(ctx context.Context, cfg database.DatabaseConfig) (*database.Database, error) {
	if cfg.Name == p.name && p.refused < p.refuse {
		p.refused++
		return nil, &database.ShardIDClaimError{Err: &feature.NotActiveError{Feature: featuregate.ClusterShardIDs}}
	}
	return p.databaseProvisioner.Provision(ctx, cfg)
}

// The --sql-database create on a peer that boots before cluster-shard-ids
// activates waits for it, as a configured database does, instead of failing
// boot.
func TestProvisionDatabases_SQLDatabaseWaitsForShardIDs(t *testing.T) {
	mgr := databasetest.NewManager(nil, t.TempDir(),
		database.WithDefaults(database.Defaults{RunMode: database.RunModeStandalone, Backend: database.BackendMemory}))
	t.Cleanup(func() { _ = mgr.Close() })
	gated := &gateClosedProvisioner{databaseProvisioner: mgr, name: "shop", refuse: 2}

	require.NoError(t, provisionDatabases(context.Background(), provisionFlags("shop"), gated, nil, electedLeader{}))
	assert.Equal(t, 2, gated.refused)
	_, err := mgr.Get("shop")
	require.NoError(t, err)
}

// An invalid configured database is rejected up front, with the typed
// error its validation reports, and a valid configuration passes.
func TestValidateConfiguredDatabases(t *testing.T) {
	require.NoError(t, validateConfiguredDatabases(provisionFlags("")))
	var invalid *database.InvalidBackendError
	err := validateConfiguredDatabases(&startFlags{databases: []qrdbconfig.DatabaseConfig{{Name: "x", Backend: "bogus"}}})
	assert.ErrorAs(t, err, &invalid)
}
