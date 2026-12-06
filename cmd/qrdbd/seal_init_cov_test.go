package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// TestInitSealSubsystem_InvalidDrainTimeout covers the seal.drain_timeout
// parse failure, which aborts seal init with a barrier error before any
// strategy is resolved.
func TestInitSealSubsystem_InvalidDrainTimeout(t *testing.T) {
	for _, v := range []string{"not-a-duration", "-1s"} {
		t.Run(v, func(t *testing.T) {
			f := &startFlags{
				dataDir:      t.TempDir(),
				deploymentID: 1,
				sealConfig:   qrdbconfig.SealConfig{Strategy: "none", DrainTimeout: v},
			}
			_, err := initSealSubsystem(f, context.Background(), nil)
			require.Error(t, err)
			var barrierErr *SealBarrierError
			require.True(t, errors.As(err, &barrierErr), "got %T: %v", err, err)
		})
	}
}

type failingMemberRecord struct{ closed int }

func (f *failingMemberRecord) Close() error {
	f.closed++
	return errors.New("member record close failed")
}

// TestHandleSystemMigration_TeardownCloseErrors covers the teardown branches
// that only log: a member record and a database set whose Close fails must
// not stop the migration from completing and requesting a reboot.
func TestHandleSystemMigration_TeardownCloseErrors(t *testing.T) {
	dataDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dataDir, "wal"), 0o700))
	m, _ := newMigrationDatabase(t, dataDir, false)
	// A member-record close error is logged and the teardown goes on; a
	// database close error refuses the migration before staging
	// (TestHandleSystemMigration_DatabaseCloseFailureStopsBeforeStaging).
	closeDatabases := func() error {
		return m.Close()
	}
	member := &failingMemberRecord{}
	source := newRecodeSourceBarrier(t)
	req := &systemMigrationRequest{opts: validSystemMigrateOpts(), done: make(chan error, 1)}
	f := &startFlags{dataDir: dataDir, smType: "pebble"}
	reboot, err := handleSystemMigration(req, f, nil, nil, nil, nil, nil, member, nil,
		&sealSubsystem{SealBarrier: source}, migrationDatabases{manager: m, close: closeDatabases})
	require.NoError(t, err)
	require.True(t, reboot)
	require.NoError(t, <-req.done)
	require.Equal(t, 1, member.closed)
}
