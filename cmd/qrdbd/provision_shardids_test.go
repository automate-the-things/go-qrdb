package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// A --sql-database this node has never seen, whose provision another node
// already holds, is skipped: boot neither fails nor creates it.
func TestProvisionDatabases_SkipsASQLDatabaseHeldByAnotherNode(t *testing.T) {
	held := &placement.NotAReplicaError{TenantID: "system", Database: "shop", NodeID: "node-b"}
	f := &startFlags{sqlDatabase: "shop", enablePgSQL: true, smType: "memory"}
	require.NoError(t, provisionDatabases(context.Background(), f, heldOnProvision{held: held}, electedLeader{}))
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

// A raft database's shard-ID claim is refused until cluster-shard-ids
// activates, which happens after the feature gate starts. Boot retries that
// refusal, and only that one, within a bounded budget.
func TestWhileShardIDsActivate(t *testing.T) {
	notActive := &feature.NotActiveError{Feature: featuregate.ClusterShardIDs}

	t.Run("retries until active", func(t *testing.T) {
		calls := 0
		err := whileShardIDsActivate(context.Background(), time.Minute, time.Millisecond, func() error {
			calls++
			if calls < 3 {
				return &database.ShardIDClaimError{Err: notActive}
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
	})

	t.Run("cancelled context stops the wait", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := whileShardIDsActivate(ctx, time.Minute, time.Hour, func() error { return notActive })
		assert.ErrorIs(t, err, context.Canceled)
	})
}

// A configured database another node holds is left to it: boot neither
// fails nor applies its SQL settings here, and goes on to the next entry.
func TestProvisionDatabases_SkipsAConfiguredDatabaseHeldByAnotherNode(t *testing.T) {
	pessimistic := &qrdbconfig.DatabaseSQLConfig{Concurrency: string(database.ConcurrencyPessimistic)}

	t.Run("held entry alone", func(t *testing.T) {
		mgr := databasetest.NewManager(nil, t.TempDir())
		t.Cleanup(func() { _ = mgr.Close() })
		dbs := newHeldElsewhereProvisioner(mgr, "orders")
		f := &startFlags{databases: []qrdbconfig.DatabaseConfig{
			{Name: "orders", Backend: "memory", SQL: pessimistic},
		}, smType: "memory"}

		require.NoError(t, provisionDatabases(context.Background(), f, dbs, electedLeader{}))
		assert.Equal(t, []string{"orders"}, dbs.provisioned)
		assert.Empty(t, dbs.sqlUpdated)
		assert.Empty(t, dbs.protocolUpdated)
		var notFound *database.NotFoundError
		_, err := mgr.Get("orders")
		assert.ErrorAs(t, err, &notFound)
	})

	t.Run("loop goes on past the held entry", func(t *testing.T) {
		mgr := databasetest.NewManager(nil, t.TempDir())
		t.Cleanup(func() { _ = mgr.Close() })
		dbs := newHeldElsewhereProvisioner(mgr, "orders")
		f := &startFlags{databases: []qrdbconfig.DatabaseConfig{
			{Name: "orders", Backend: "memory", SQL: pessimistic},
			{Name: "ledger", Backend: "memory", SQL: pessimistic},
		}, smType: "memory"}

		require.NoError(t, provisionDatabases(context.Background(), f, dbs, electedLeader{}))
		assert.Equal(t, []string{"orders", "ledger"}, dbs.provisioned)
		assert.Equal(t, []string{"ledger"}, dbs.sqlUpdated)
		assert.Empty(t, dbs.protocolUpdated)
		ledger, err := mgr.Get("ledger")
		require.NoError(t, err)
		require.NotNil(t, ledger.SQLConfig())
		assert.Equal(t, database.ConcurrencyPessimistic, ledger.SQLConfig().Concurrency)
		var notFound *database.NotFoundError
		_, err = mgr.Get("orders")
		assert.ErrorAs(t, err, &notFound)
	})
}

// A --sql-database this node already knows of, but another node holds, is
// left to that node: boot neither fails nor reapplies its protocol here.
func TestProvisionDatabases_LeavesAKnownSQLDatabaseHeldByAnotherNode(t *testing.T) {
	mgr := databasetest.NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	dbs := newHeldElsewhereProvisioner(mgr, "shop")
	f := &startFlags{sqlDatabase: "shop", enablePgSQL: true, smType: "memory"}

	require.NoError(t, provisionDatabases(context.Background(), f, dbs, electedLeader{}))
	assert.Equal(t, []string{"shop"}, dbs.looked)
	assert.Empty(t, dbs.provisioned)
	assert.Empty(t, dbs.protocolUpdated)
	assert.Empty(t, dbs.sqlUpdated)
}

// heldElsewhereProvisioner is a real manager in which the named databases
// are held by another node: their lookups and provisions are refused with
// the NotAReplicaError a raft catalog returns for them. It records which
// databases each call reached.
type heldElsewhereProvisioner struct {
	databaseProvisioner
	held            map[string]bool
	looked          []string
	provisioned     []string
	sqlUpdated      []string
	protocolUpdated []string
}

func newHeldElsewhereProvisioner(dbs databaseProvisioner, held ...string) *heldElsewhereProvisioner {
	p := &heldElsewhereProvisioner{databaseProvisioner: dbs, held: map[string]bool{}}
	for _, name := range held {
		p.held[name] = true
	}
	return p
}

func (p *heldElsewhereProvisioner) refusal(name string) error {
	if !p.held[name] {
		return nil
	}
	return &placement.NotAReplicaError{TenantID: tenantid.System, Database: name, NodeID: "node-b"}
}

func (p *heldElsewhereProvisioner) GetOwned(name, tenantID string) (*database.Database, error) {
	p.looked = append(p.looked, name)
	if err := p.refusal(name); err != nil {
		return nil, err
	}
	return p.databaseProvisioner.GetOwned(name, tenantID)
}

func (p *heldElsewhereProvisioner) Provision(ctx context.Context, cfg database.DatabaseConfig) (*database.Database, error) {
	p.provisioned = append(p.provisioned, cfg.Name)
	if err := p.refusal(cfg.Name); err != nil {
		return nil, err
	}
	return p.databaseProvisioner.Provision(ctx, cfg)
}

func (p *heldElsewhereProvisioner) UpdateSQLForTenant(ctx context.Context, name string, sqlCfg *database.SQLConfig) error {
	p.sqlUpdated = append(p.sqlUpdated, name)
	return p.databaseProvisioner.UpdateSQLForTenant(ctx, name, sqlCfg)
}

func (p *heldElsewhereProvisioner) UpdateProtocolForTenant(ctx context.Context, name string, protocol database.ProtocolConfig) error {
	p.protocolUpdated = append(p.protocolUpdated, name)
	return p.databaseProvisioner.UpdateProtocolForTenant(ctx, name, protocol)
}
