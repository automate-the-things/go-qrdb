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
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealretire"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// errRecodePhaseFault is the injected journal-write failure.
var errRecodePhaseFault = errors.New("injected journal write fault")

// phaseFaultBackend runs onPhase before it stores a migration journal that
// enters phase, so a test can damage the staged copies, or fail the write, at
// one exact point of a system migration.
type phaseFaultBackend struct {
	seal.StorageBackend
	phase   seal.MigrationPhase
	onPhase func() error
}

func (b *phaseFaultBackend) Put(ctx context.Context, key string, value []byte) error {
	if strings.HasSuffix(key, ".migration") {
		var j seal.MigrationJournal
		if err := json.Unmarshal(value, &j); err != nil {
			return err
		}
		if j.Phase == b.phase && b.onPhase != nil {
			hook := b.onPhase
			b.onPhase = nil
			if err := hook(); err != nil {
				return err
			}
		}
	}
	return b.StorageBackend.Put(ctx, key, value)
}

// phaseFaultMigration is a system with a Pebble store, a file store, a
// write-ahead log and one seal-store secret, ready to migrate.
type phaseFaultMigration struct {
	backend *phaseFaultBackend
	source  *seal.StorageBarrier
	stores  service.MigrationStores
	walDir  string
}

func newPhaseFaultMigration(t *testing.T, phase seal.MigrationPhase) *phaseFaultMigration {
	t.Helper()
	root := t.TempDir()
	backend := &phaseFaultBackend{StorageBackend: seal.NewMemoryBackend(), phase: phase}
	m := &phaseFaultMigration{
		backend: backend,
		source:  newRecodeSourceBarrierOn(t, backend),
		stores: service.MigrationStores{
			Pebble: []string{filepath.Join(root, "vector")},
			File:   []string{filepath.Join(root, "sm", "shard-1-replica-1")},
		},
		walDir: filepath.Join(root, "wal"),
	}
	if err := os.MkdirAll(m.walDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	enc := atrest.New(m.source)
	writeRecodePebbleStore(t, m.stores.Pebble[0], enc, map[string]string{"k": "pebble-v"})
	writeRecodeFileStore(t, m.stores.File[0], enc, map[string]string{"k": "file-v"})
	putRecodeSealStoreSecrets(t, m.source, map[string]string{"alpha": "alpha-phase-secret"})
	return m
}

func (m *phaseFaultMigration) run() error {
	return recodeSystemBarrier(context.Background(), m.source, m.stores, m.walDir, validSystemMigrateOpts(), nil)
}

// A staged copy that is lost or damaged between the copy and the
// verification stops the migration before its commit point: the source stays
// unencrypted and readable, nothing staged survives, and a retry succeeds.
func TestRecodeSystemBarrier_VerifyFailureRollsBack(t *testing.T) {
	tests := []struct {
		name   string
		want   string
		damage func(m *phaseFaultMigration) error
	}{
		{"pebble store", "verify re-encrypted store", func(m *phaseFaultMigration) error {
			return os.RemoveAll(m.stores.Pebble[0] + database.KeyedDirSuffix)
		}},
		{"file store", "verify re-encrypted file store", func(m *phaseFaultMigration) error {
			return os.RemoveAll(m.stores.File[0] + database.KeyedDirSuffix)
		}},
		{"seal-store record", "verify re-encrypted system records", func(m *phaseFaultMigration) error {
			ctx := context.Background()
			staged, err := m.backend.List(ctx, sealretire.StagingPrefix)
			if err != nil {
				return err
			}
			if len(staged) == 0 {
				return errors.New("no staged seal-store record to lose")
			}
			return m.backend.Delete(ctx, staged[0])
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			m := newPhaseFaultMigration(t, seal.PhaseVerifying)
			m.backend.onPhase = func() error { return tt.damage(m) }

			if err := m.run(); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("recodeSystemBarrier = %v, want an error naming %q", err, tt.want)
			}
			if got := m.source.ActiveStrategy(); got != seal.StrategyNone {
				t.Fatalf("active strategy after the failure = %q, want %q", got, seal.StrategyNone)
			}
			for _, dir := range append(m.stores.Dirs(), m.walDir) {
				if _, err := os.Stat(dir + database.KeyedDirSuffix); !os.IsNotExist(err) {
					t.Fatalf("staging dir for %s left behind: %v", dir, err)
				}
			}
			if staged, err := m.backend.List(ctx, sealretire.StagingPrefix); err != nil || len(staged) != 0 {
				t.Fatalf("staged records after the rollback = %v (err %v), want none", staged, err)
			}
			if got := readRecodePebbleStore(t, m.stores.Pebble[0], atrest.New(m.source), "k"); got != "pebble-v" {
				t.Fatalf("pebble value after the rollback = %q, want %q", got, "pebble-v")
			}
			if err := m.run(); err != nil {
				t.Fatalf("retry after the rollback: %v", err)
			}
		})
	}
}

// A commit record that cannot be written leaves the live stores as they were,
// and the next boot rolls the migration back.
func TestRecodeSystemBarrier_CommitRecordFailureKeepsTheSource(t *testing.T) {
	ctx := context.Background()
	m := newPhaseFaultMigration(t, seal.PhaseCommitting)
	m.backend.onPhase = func() error { return errRecodePhaseFault }

	if err := m.run(); !errors.Is(err, errRecodePhaseFault) {
		t.Fatalf("recodeSystemBarrier = %v, want %v", err, errRecodePhaseFault)
	}
	if err := recoverSystemMigration(ctx, m.backend, nil, "system/root-key", append(m.stores.Dirs(), m.walDir)); err != nil {
		t.Fatalf("boot after the failed commit record: %v", err)
	}
	if got := seal.PersistedStrategyFrom(ctx, m.backend, "system/root-key"); got != seal.StrategyNone {
		t.Fatalf("persisted strategy after the boot = %q, want %q", got, seal.StrategyNone)
	}
	if got := readRecodePebbleStore(t, m.stores.Pebble[0], atrest.New(m.source), "k"); got != "pebble-v" {
		t.Fatalf("pebble value after the boot = %q, want %q", got, "pebble-v")
	}
}

// A directory that cannot be swapped past the commit point keeps the
// committed journal, and the next boot, with the obstacle gone, rolls the
// migration forward.
func TestRecodeSystemBarrier_SwapFailureRollsForwardAtBoot(t *testing.T) {
	tests := []struct {
		name string
		want string
		dir  func(m *phaseFaultMigration) string
	}{
		{"store", "swap store", func(m *phaseFaultMigration) string { return m.stores.Pebble[0] }},
		{"write-ahead log", "swap write-ahead log", func(m *phaseFaultMigration) string { return m.walDir }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			m := newPhaseFaultMigration(t, seal.PhaseCommitting)
			// A dangling link where the original is moved aside refuses
			// the rename.
			obstacle := tt.dir(m) + database.BackupDirSuffix
			m.backend.onPhase = func() error { return os.Symlink(obstacle+".missing", obstacle) }

			if err := m.run(); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("recodeSystemBarrier = %v, want an error naming %q", err, tt.want)
			}
			j, err := seal.LoadMigrationJournalFrom(ctx, m.backend, "system/root-key")
			if err != nil || j == nil || !j.Committed() {
				t.Fatalf("journal after the failed swap = %+v (err %v), want it committed", j, err)
			}

			if err := os.Remove(obstacle); err != nil {
				t.Fatalf("remove the obstacle: %v", err)
			}
			if err := recoverSystemMigration(ctx, m.backend, nil, "system/root-key", append(m.stores.Dirs(), m.walDir)); err != nil {
				t.Fatalf("boot after the failed swap: %v", err)
			}
			if got := seal.PersistedStrategyFrom(ctx, m.backend, "system/root-key"); got != seal.StrategyPassphrase {
				t.Fatalf("persisted strategy after the boot = %q, want %q", got, seal.StrategyPassphrase)
			}
			for _, dir := range append(m.stores.Dirs(), m.walDir) {
				if _, err := os.Stat(dir + database.KeyedDirSuffix); !os.IsNotExist(err) {
					t.Fatalf("staging dir for %s left behind: %v", dir, err)
				}
			}
		})
	}
}
