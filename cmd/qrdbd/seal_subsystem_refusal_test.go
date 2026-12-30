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

//go:build !integration

package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealretire"
)

// putSealRecord writes one raw record into the closed seal store of the data
// directory dir, as a damaged or newer node would leave it.
func putSealRecord(t *testing.T, dir, key string, value []byte) {
	t.Helper()
	store, _, err := sealretire.Open(filepath.Join(dir, "seal"), nil)
	require.NoError(t, err)
	require.NoError(t, seal.NewStorageAdapter(store).Put(context.Background(), key, value))
	require.NoError(t, store.Close())
}

// A seal store the node cannot read safely stops the boot with
// *SealBarrierError, and the refused boot leaves the store closed, so the
// operator's next start is not locked out.
func TestInitSealSubsystem_RefusesAnUnusableSealState(t *testing.T) {
	newer := make([]byte, 4)
	binary.LittleEndian.PutUint32(newer, seal.CurrentFormatVersion+1)
	tests := []struct {
		name    string
		drain   string
		prepare func(t *testing.T, dir string)
		check   func(t *testing.T, err error)
	}{
		{
			name:  "drain timeout that is no duration",
			drain: "soon",
			check: func(t *testing.T, err error) {
				var invalid *qrdbconfig.ValidationError
				require.ErrorAs(t, err, &invalid)
				require.Equal(t, "seal.drain_timeout", invalid.Field)
			},
		},
		{
			name: "migration journal that does not decode",
			prepare: func(t *testing.T, dir string) {
				putSealRecord(t, dir, "seal-root.migration", []byte("{"))
			},
			check: func(t *testing.T, err error) {
				var syntax *json.SyntaxError
				require.ErrorAs(t, err, &syntax)
			},
		},
		{
			name: "seal store of a newer format",
			prepare: func(t *testing.T, dir string) {
				putSealRecord(t, dir, seal.SentinelKey, newer)
			},
			check: func(t *testing.T, err error) {
				var unsupported *seal.UnsupportedFormatVersionError
				require.ErrorAs(t, err, &unsupported)
				require.Equal(t, seal.CurrentFormatVersion+1, unsupported.OnDisk)
			},
		},
		{
			name: "none barrier whose root key is damaged",
			prepare: func(t *testing.T, dir string) {
				sub := bootSealSubsystem(t, dir, string(seal.StrategyNone))
				require.NoError(t, sub.SealBarrier.Initialize(context.Background(), seal.Credentials{}))
				require.NoError(t, sub.Close())
				putSealRecord(t, dir, "seal-root", []byte(`{"strategy":"none"}`))
			},
			check: func(*testing.T, error) {},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			if tt.prepare != nil {
				tt.prepare(t, dir)
			}
			sub, err := initSealSubsystem(&startFlags{
				dataDir:      dir,
				deploymentID: 1,
				sealConfig: qrdbconfig.SealConfig{
					Strategy:     string(seal.StrategyNone),
					RootKeyPath:  "seal-root",
					DrainTimeout: tt.drain,
				},
			}, context.Background(), nil)
			require.Nil(t, sub)
			var refused *SealBarrierError
			require.ErrorAs(t, err, &refused)
			tt.check(t, err)

			store, _, err := sealretire.Open(filepath.Join(dir, "seal"), nil)
			require.NoError(t, err, "the refused boot left the seal store open")
			require.NoError(t, store.Close())
		})
	}
}

// A retirement marker that cannot be written stops the boot before the
// roll-forward: the committed journal stays for the next boot.
func TestSealSubsystemRecoverInterrupted_MarkerWriteFailureStopsBoot(t *testing.T) {
	ctx := context.Background()
	store, retirer, err := sealretire.Open(filepath.Join(t.TempDir(), "seal"), nil)
	require.NoError(t, err)
	require.NoError(t, store.Close())
	backend := seal.NewMemoryBackend()
	raw, err := json.Marshal(seal.MigrationJournal{Phase: seal.PhaseCommitting, StagedRecords: sealretire.StagedRecords()})
	require.NoError(t, err)
	require.NoError(t, backend.Put(ctx, "system/root-key.migration", raw))

	err = recoverSystemMigration(ctx, backend, retirer, "system/root-key", nil)
	require.ErrorContains(t, err, "write the plaintext-retirement marker")
	j, err := seal.LoadMigrationJournalFrom(ctx, backend, "system/root-key")
	require.NoError(t, err)
	require.NotNil(t, j, "the journal was cleared by a boot that recorded no retirement")
	require.True(t, j.Committed())
}

// The sealed window refuses to serve without a bind host or with a rotation
// period that is no duration, rather than fall back to a default the
// operator did not choose.
func TestAwaitUnseal_RefusesAnInvalidConfiguration(t *testing.T) {
	bundle, err := generateCATLS()
	require.NoError(t, err)
	sub := bootSealSubsystem(t, t.TempDir(), string(seal.StrategyPassphrase))

	_, err = awaitUnseal(context.Background(), &startFlags{deploymentID: 1}, bundle, sub, nil, nil, nil)
	var noHost *MissingBindHostError
	require.ErrorAs(t, err, &noHost)

	_, err = awaitUnseal(context.Background(), &startFlags{
		deploymentID: 1,
		host:         testBindHost,
		sealConfig:   qrdbconfig.SealConfig{CredentialRotationCheckPeriod: "often"},
	}, bundle, sub, nil, nil, nil)
	var invalid *qrdbconfig.ValidationError
	require.ErrorAs(t, err, &invalid)
	require.Equal(t, "seal.credential_rotation_check_period", invalid.Field)
}
