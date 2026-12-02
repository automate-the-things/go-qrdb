package main

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
)

// failingPlacer refuses every placement.
type failingPlacer struct{ err error }

func (p failingPlacer) PlaceProvisioned(context.Context, *database.Database) error { return p.err }

// missingSQLProvisioner finds no SQL database and then fails to create it.
type missingSQLProvisioner struct{ failingProvisioner }

func (missingSQLProvisioner) GetOwned(name, _ string) (*database.Database, error) {
	return nil, &database.NotFoundError{Name: name}
}

func newStandaloneMemoryManager(t *testing.T) *database.Manager {
	t.Helper()
	mgr := databasetest.NewManager(nil, t.TempDir(),
		database.WithDefaults(database.Defaults{RunMode: database.RunModeStandalone, Backend: database.BackendMemory}))
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

func TestProvisionDatabases_ReturnsAConfiguredDatabasePlacementFailure(t *testing.T) {
	boom := errors.New("placement down")
	f := provisionFlags("")
	f.databases = []qrdbconfig.DatabaseConfig{{Name: "orders", Backend: "memory"}}
	err := provisionDatabases(context.Background(), f, newStandaloneMemoryManager(t), failingPlacer{err: boom}, electedLeader{})
	assert.ErrorIs(t, err, boom)
}

func TestProvisionDatabases_ReturnsTheSQLDatabasePlacementFailure(t *testing.T) {
	boom := errors.New("placement down")
	f := provisionFlags("shop")
	f.databases = nil
	mgr := newStandaloneMemoryManager(t)
	err := provisionDatabases(context.Background(), f, mgr, failingPlacer{err: boom}, electedLeader{})
	assert.ErrorIs(t, err, boom)
	_, gerr := mgr.Get("shop")
	assert.NoError(t, gerr, "the SQL database is created before its placement fails")
}

func TestProvisionDatabases_ReturnsTheSQLDatabaseCreateFailure(t *testing.T) {
	boom := errors.New("create down")
	f := &startFlags{sqlDatabase: "shop", enableMySQL: true}
	err := provisionDatabases(context.Background(), f, missingSQLProvisioner{failingProvisioner{err: boom}}, nil, electedLeader{})
	require.Error(t, err)
	assert.ErrorIs(t, err, boom)
}
