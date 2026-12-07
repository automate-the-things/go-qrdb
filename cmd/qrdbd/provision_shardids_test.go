package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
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
