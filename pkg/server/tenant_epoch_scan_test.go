// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/encfs"
)

// epochSet collects the epochs a source names.
type epochSet map[uint64]bool

func (s epochSet) add(epoch uint64) { s[epoch] = true }

// readEpochs runs one source and returns what it named.
func readEpochs(t *testing.T, source seal.EpochSource) epochSet {
	t.Helper()
	got := epochSet{}
	if err := source(context.Background(), got.add); err != nil {
		t.Fatalf("epoch source: %v", err)
	}
	return got
}

// wantEpochs fails unless got holds every epoch in want.
func wantEpochs(t *testing.T, place string, got epochSet, want ...uint64) {
	t.Helper()
	for _, epoch := range want {
		if !got[epoch] {
			t.Errorf("%s: epoch %d is in use and was not reported; reported %v", place, epoch, got)
		}
	}
}

// rotateEpoch rotates tb's barrier and returns the new epoch.
func rotateEpoch(t *testing.T, tb *seal.TenantBarrier) uint64 {
	t.Helper()
	epoch, err := tb.Barrier().EpochBarrier().Rotate(context.Background())
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	return epoch
}

// epochScanFixture is an isolated tenant with its own Host and one raft shard,
// "app", that has a dedicated write-ahead log.
type epochScanFixture struct {
	reg      *seal.BarrierRegistry
	hosts    *TenantHostRegistry
	factory  *RaftBackendFactory
	tb       *seal.TenantBarrier
	dataRoot string
}

const (
	epochScanTenant  = "es"
	epochScanShardID = uint64(2700)
)

func newEpochScanFixture(t *testing.T) *epochScanFixture {
	t.Helper()
	reg := newVolumePooledRegistry(t)
	dataRoot, tb := registerVolumeTenant(t, reg, epochScanTenant)
	hosts := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hosts.CloseAll() })
	if _, err := hosts.Services(context.Background(), epochScanTenant); err != nil {
		t.Fatalf("tenant host Services: %v", err)
	}
	f := migrateTestTenantShard(t, reg, hosts, epochScanTenant, dataRoot, "app", epochScanShardID)
	return &epochScanFixture{reg: reg, hosts: hosts, factory: f, tb: tb, dataRoot: dataRoot}
}

// appDatabase lists the fixture's one raft database.
func appDatabase(context.Context, string) ([]tenantDatabasePlace, error) {
	return []tenantDatabasePlace{{name: "app", backend: database.BackendRaft}}, nil
}

func (f *epochScanFixture) scan(t *testing.T) *tenantEpochScan {
	t.Helper()
	s, err := f.hosts.newTenantEpochScan(context.Background(), epochScanTenant, appDatabase)
	if err != nil {
		t.Fatalf("newTenantEpochScan: %v", err)
	}
	return s
}

// runAll runs every source in order and returns all they named.
func (f *epochScanFixture) runAll(databases tenantDatabaseLister) (epochSet, error) {
	ctx := context.Background()
	got := epochSet{}
	sources, err := f.hosts.tenantEpochSources(ctx, epochScanTenant, databases)
	for _, source := range sources {
		if err := source(ctx, got.add); err != nil {
			return got, err
		}
	}
	return got, err
}

// snapshotAt writes one value through put, takes a snapshot of the shard, and
// returns the epoch both were written under. The barrier is on a later epoch
// afterwards.
func snapshotAt(t *testing.T, tb *seal.TenantBarrier, host *quicraft.Host, shardID uint64, put func(context.Context, string, []byte) error) uint64 {
	t.Helper()
	ctx := context.Background()
	epoch := tb.Barrier().EpochBarrier().CurrentEpoch()
	if err := put(ctx, fmt.Sprintf("k%d", epoch), []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, err := host.SyncRequestSnapshot(ctx, shardID, quicraft.SnapshotOption{}); err != nil {
		t.Fatalf("SyncRequestSnapshot(shard %d): %v", shardID, err)
	}
	rotateEpoch(t, tb)
	return epoch
}

// TestTenantEpochScan_RunningStores proves that, over a running tenant Host and
// a running dedicated raft shard, every source reports the epochs its place
// holds, and that the scan recognizes every file those stores really write.
func TestTenantEpochScan_RunningStores(t *testing.T) {
	ctx := context.Background()
	f := newEpochScanFixture(t)
	hostSvcs, err := f.hosts.Services(ctx, epochScanTenant)
	if err != nil {
		t.Fatalf("tenant host Services: %v", err)
	}
	shardSvcs, err := f.factory.Services(ctx, epochScanTenant, "app")
	if err != nil {
		t.Fatalf("raft shard Services: %v", err)
	}
	th := f.hosts.startedTenantHost(epochScanTenant)

	first := f.tb.Barrier().EpochBarrier().CurrentEpoch()
	hostSnap := snapshotAt(t, f.tb, th.host, tenantHostShardID, hostSvcs.KV.Put)
	shardSnap := snapshotAt(t, f.tb, f.factory.host, epochScanShardID, shardSvcs.KV.Put)

	// Records in both logs under two more epochs, which no snapshot holds.
	var logged []uint64
	for range 2 {
		logged = append(logged, f.tb.Barrier().EpochBarrier().CurrentEpoch())
		if err := hostSvcs.KV.Put(ctx, "log", []byte("v")); err != nil {
			t.Fatalf("host Put: %v", err)
		}
		if err := shardSvcs.KV.Put(ctx, "log", []byte("v")); err != nil {
			t.Fatalf("shard Put: %v", err)
		}
		rotateEpoch(t, f.tb)
	}

	s := f.scan(t)
	wantEpochs(t, "tenant host log", readEpochs(t, s.hostWAL), logged...)
	wantEpochs(t, "raft shard log", readEpochs(t, s.raftWALs), logged...)
	wantEpochs(t, "raft shard snapshot", readEpochs(t, s.raftSnapshots), shardSnap)
	wantEpochs(t, "files", readEpochs(t, s.files), first, hostSnap)

	all, err := f.runAll(appDatabase)
	if err != nil {
		t.Fatalf("scan of running stores: %v", err)
	}
	wantEpochs(t, "whole scan", all, append(logged, first, hostSnap, shardSnap)...)
}

// writeEncrypted writes a file at path under the barrier's current epoch.
func writeEncrypted(t *testing.T, b *seal.StorageBarrier, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	file, err := encfs.New(filesys.Default, b).Create(path)
	if err != nil {
		t.Fatalf("Create(%s): %v", path, err)
	}
	if _, err := file.Write([]byte("payload")); err != nil {
		t.Fatalf("Write(%s): %v", path, err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("Close(%s): %v", path, err)
	}
}

// snapshotFrame encrypts one snapshot frame under the current epoch.
func snapshotFrame(t *testing.T, b *seal.StorageBarrier) []byte {
	t.Helper()
	ct, err := b.Encrypt([]byte("frame"))
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	return append(binary.LittleEndian.AppendUint32(nil, uint32(len(ct))), ct...)
}

// TestTenantEpochScan_FilesEveryEpoch proves the file source names exactly the
// epochs present: one for each encrypted file, every one of a snapshot whose
// frames span rotations, and none for an empty file.
func TestTenantEpochScan_FilesEveryEpoch(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	_, tb := registerVolumeTenant(t, reg, "fe")
	dir := t.TempDir()
	var want []uint64

	for i := range 3 {
		want = append(want, tb.Barrier().EpochBarrier().CurrentEpoch())
		writeEncrypted(t, tb.Barrier(), filepath.Join(dir, "db", fmt.Sprintf("%06d.sst", i)))
		rotateEpoch(t, tb)
	}
	rotateEpoch(t, tb) // an epoch nothing is written under
	var frames []byte
	for range 3 {
		want = append(want, tb.Barrier().EpochBarrier().CurrentEpoch())
		frames = append(frames, snapshotFrame(t, tb.Barrier())...)
		rotateEpoch(t, tb)
	}
	snap := filepath.Join(dir, "replica-1", fmt.Sprintf("snapshot-%020d", 7))
	writePlain(t, filepath.Join(snap, database.SnapshotDataFile), frames)
	writePlain(t, filepath.Join(snap, snapshotMetaFile), []byte("meta"))
	writePlain(t, filepath.Join(dir, "db", "000009.log"), nil)

	s := &tenantEpochScan{tenantID: "fe", barrier: tb.Barrier(), roots: []string{dir}}
	got := readEpochs(t, s.files)
	wantEpochs(t, "files", got, want...)
	if len(got) != len(want) {
		t.Errorf("files reported %v; want exactly %v", got, want)
	}
}

func writePlain(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
}

// TestTenantEpochScan_UnattributableFile proves the file source fails on each
// thing it cannot tie to a key, and says where it is.
func TestTenantEpochScan_UnattributableFile(t *testing.T) {
	snap := filepath.Join("replica-1", fmt.Sprintf("snapshot-%020d", 7))
	short := binary.LittleEndian.AppendUint32(nil, 3)
	cut := append(binary.LittleEndian.AppendUint32(nil, 64), bytes.Repeat([]byte{0}, 20)...)
	for _, tc := range []struct {
		name string
		path string
		data []byte
		want error
	}{
		{"plaintext file", "notes.txt", []byte("not encrypted by the file layer"), errEpochScanUnknown},
		{"truncated header", "000001.sst", []byte("QENC"), errEpochScanUnknown},
		{"short snapshot frame", filepath.Join(snap, database.SnapshotDataFile), append(short, 1, 2, 3), errEpochScanUnknown},
		{"cut snapshot frame", filepath.Join(snap, database.SnapshotDataFile), cut, errEpochScanUnknown},
		{"snapshot metadata outside a snapshot", snapshotMetaFile, []byte("meta"), errEpochScanUnknown},
		{"host identity file outside the tenant host", "host.id", []byte("0123456789abcdef"), errEpochScanUnknown},
		{"snapshot being received", filepath.Join("replica-1", ".import-1", database.SnapshotDataFile), nil, errEpochScanUnknown},
		{"store being re-encrypted", filepath.Join("db"+database.KeyedDirSuffix, "000001.sst"), nil, errEpochScanUnknown},
		{"staging copy of a migration", filepath.Join("db"+database.KeyedDirSuffix+"-1f", "000001.sst"), nil, errEpochScanUnknown},
		{"store kept from a migration", filepath.Join("db"+database.BackupDirSuffix, "000001.sst"), nil, errEpochScanUnknown},
		{"shard that is not running", filepath.Join("databases", "app", "shard-9", "000001.sst"), nil, errEpochScanUnstarted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writePlain(t, filepath.Join(dir, tc.path), tc.data)
			s := &tenantEpochScan{roots: []string{dir}}
			err := s.files(context.Background(), func(uint64) {})
			if !errors.Is(err, tc.want) {
				t.Fatalf("files = %v; want %v", err, tc.want)
			}
		})
	}

	t.Run("symbolic link", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.Symlink(t.TempDir(), filepath.Join(dir, "link")); err != nil {
			t.Fatalf("Symlink: %v", err)
		}
		s := &tenantEpochScan{roots: []string{dir}}
		if err := s.files(context.Background(), func(uint64) {}); !errors.Is(err, errEpochScanUnknown) {
			t.Fatalf("files = %v; want %v", err, errEpochScanUnknown)
		}
	})

	t.Run("recorded directory is missing", func(t *testing.T) {
		s := &tenantEpochScan{roots: []string{filepath.Join(t.TempDir(), "gone")}}
		if err := s.files(context.Background(), func(uint64) {}); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("files = %v; want %v", err, os.ErrNotExist)
		}
	})
}

// TestTenantEpochScan_FilesMoveDuringScan proves a file renamed into a
// directory the walk has already left is still read, and that a tree which
// never settles is an error.
func TestTenantEpochScan_FilesMoveDuringScan(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	_, tb := registerVolumeTenant(t, reg, "mv")
	dir := t.TempDir()
	writeEncrypted(t, tb.Barrier(), filepath.Join(dir, "a", "1.sst"))
	rotateEpoch(t, tb)
	moved := tb.Barrier().EpochBarrier().CurrentEpoch()
	writeEncrypted(t, tb.Barrier(), filepath.Join(dir, "z", "2.sst"))

	s := &tenantEpochScan{roots: []string{dir}}
	got := epochSet{}
	renamed := false
	err := s.files(context.Background(), func(epoch uint64) {
		got.add(epoch)
		if !renamed {
			renamed = true
			if err := os.Rename(filepath.Join(dir, "z", "2.sst"), filepath.Join(dir, "a", "0.sst")); err != nil {
				t.Errorf("Rename: %v", err)
			}
		}
	})
	if err != nil {
		t.Fatalf("files: %v", err)
	}
	wantEpochs(t, "renamed file", got, moved)

	n := 0
	err = s.files(context.Background(), func(uint64) {
		n++
		writeEncrypted(t, tb.Barrier(), filepath.Join(dir, "a", fmt.Sprintf("0-%d.sst", n)))
	})
	if !errors.Is(err, errEpochScanUnsettled) {
		t.Fatalf("files over a tree that never settles = %v; want %v", err, errEpochScanUnsettled)
	}
}

// fakeEpochHomes is a standalone node's home stores.
type fakeEpochHomes struct {
	dir     string
	records []byte
	remote  bool
}

func (fakeEpochHomes) HoldHome(string) (string, func(), error) { return "", func() {}, nil }

func (h fakeEpochHomes) HomeEpochPlace(string) (string, []byte, bool, error) {
	return h.dir, h.records, h.remote, nil
}

// silentHomes cannot say where a home is.
type silentHomes struct{}

func (silentHomes) HoldHome(string) (string, func(), error) { return "", func() {}, nil }

// TestTenantEpochScan_Home proves a standalone home is covered on disk and in
// memory.
func TestTenantEpochScan_Home(t *testing.T) {
	f := newEpochScanFixture(t)
	dir := filepath.Join(t.TempDir(), "home")
	onDisk := f.tb.Barrier().EpochBarrier().CurrentEpoch()
	writeEncrypted(t, f.tb.Barrier(), filepath.Join(dir, "pebble", "000001.sst"))
	inMemory := rotateEpoch(t, f.tb)
	records, err := f.tb.Barrier().Encrypt([]byte("records"))
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}

	f.hosts.SetLocalHomeHolder(fakeEpochHomes{dir: dir, records: records})
	s := f.scan(t)
	if !slices.Contains(s.roots, dir) {
		t.Fatalf("the scan does not read the home directory %s: %v", dir, s.roots)
	}
	wantEpochs(t, "home files", readEpochs(t, (&tenantEpochScan{roots: []string{dir}}).files), onDisk)
	wantEpochs(t, "memory home", readEpochs(t, s.homeRecords), inMemory)

	s.records = records[:4]
	if err := s.homeRecords(context.Background(), func(uint64) {}); !errors.Is(err, errEpochScanUnknown) {
		t.Fatalf("homeRecords of cut records = %v; want %v", err, errEpochScanUnknown)
	}
}

// TestTenantEpochScan_LocalDatabases proves a local database outside the data
// root is read.
func TestTenantEpochScan_LocalDatabases(t *testing.T) {
	f := newEpochScanFixture(t)
	dir := filepath.Join(t.TempDir(), "local")
	want := f.tb.Barrier().EpochBarrier().CurrentEpoch()
	writeEncrypted(t, f.tb.Barrier(), filepath.Join(dir, "000001.sst"))

	places := []tenantDatabasePlace{
		{name: "app", backend: database.BackendRaft},
		{name: "local", backend: database.BackendPebble, dataDir: dir},
		{name: "scratch", backend: database.BackendMemory},
	}
	s, err := f.hosts.newTenantEpochScan(context.Background(), epochScanTenant,
		func(context.Context, string) ([]tenantDatabasePlace, error) { return places, nil })
	if err != nil {
		t.Fatalf("newTenantEpochScan: %v", err)
	}
	if !slices.Contains(s.roots, dir) {
		t.Fatalf("the scan does not read the database directory %s: %v", dir, s.roots)
	}
	wantEpochs(t, "local database", readEpochs(t, (&tenantEpochScan{roots: []string{dir}}).files), want)
}

// holdAll holds every tenant as mid-move.
type holdAll struct{ MoveHold }

func (holdAll) HoldsTenant(string) bool { return true }

// TestTenantEpochScan_Holds proves the scan refuses, so every epoch is kept,
// in each state where some ciphertext is out of its sight.
func TestTenantEpochScan_Holds(t *testing.T) {
	f := newEpochScanFixture(t)
	ctx := context.Background()
	if _, err := f.runAll(appDatabase); err != nil {
		t.Fatalf("scan before any hold: %v", err)
	}
	key := raftShardKey{tenantID: epochScanTenant, database: "late"}
	one := func(p tenantDatabasePlace) tenantDatabaseLister {
		return func(context.Context, string) ([]tenantDatabasePlace, error) { return []tenantDatabasePlace{p}, nil }
	}
	errList := errors.New("list")

	for _, tc := range []struct {
		name      string
		databases tenantDatabaseLister
		hold      func()
		release   func()
		want      error
	}{
		{name: "object-store database", databases: one(tenantDatabasePlace{name: "far", backend: database.BackendObjstore}), want: errEpochScanRemote},
		{name: "raft database not running", databases: one(tenantDatabasePlace{name: "late", backend: database.BackendRaft}), want: errEpochScanUnstarted},
		{name: "local database with no directory", databases: one(tenantDatabasePlace{name: "x", backend: database.BackendPebble}), want: errEpochScanUnwired},
		{name: "unknown backend", databases: one(tenantDatabasePlace{name: "x", backend: "other"}), want: errEpochScanUnknown},
		{name: "database list fails", databases: func(context.Context, string) ([]tenantDatabasePlace, error) { return nil, errList }, want: errList},
		{
			name: "volume move", databases: appDatabase, want: errEpochScanMoving,
			hold:    func() { f.hosts.SetMoveHold(holdAll{}) },
			release: func() { f.hosts.SetMoveHold(nil) },
		},
		{
			name: "tenant migration", databases: appDatabase, want: errEpochScanMigrating,
			hold:    func() { f.hosts.migrating.Store(epochScanTenant, struct{}{}) },
			release: func() { f.hosts.migrating.Delete(epochScanTenant) },
		},
		{
			name: "shard migration", databases: appDatabase, want: errEpochScanMigrating,
			hold:    func() { f.factory.migrating.Store(epochScanTenant, struct{}{}) },
			release: func() { f.factory.migrating.Delete(epochScanTenant) },
		},
		{
			name: "home kept closed by a failed migration", databases: appDatabase, want: errEpochScanMigrating,
			hold:    func() { f.hosts.retainedHomes.Store(epochScanTenant, &retainedHome{}) },
			release: func() { f.hosts.retainedHomes.Delete(epochScanTenant) },
		},
		{
			name: "shard starting", databases: appDatabase, want: errEpochScanChanged,
			hold: func() {
				f.factory.mu.Lock()
				defer f.factory.mu.Unlock()
				f.factory.starting[key] = &startingShard{}
			},
			release: func() {
				f.factory.mu.Lock()
				defer f.factory.mu.Unlock()
				delete(f.factory.starting, key)
			},
		},
		{
			name: "object-store home", databases: appDatabase, want: errEpochScanRemote,
			hold:    func() { f.hosts.SetLocalHomeHolder(fakeEpochHomes{remote: true}) },
			release: func() { f.hosts.SetLocalHomeHolder(nil) },
		},
		{
			name: "homes that cannot be located", databases: appDatabase, want: errEpochScanUnwired,
			hold:    func() { f.hosts.SetLocalHomeHolder(silentHomes{}) },
			release: func() { f.hosts.SetLocalHomeHolder(nil) },
		},
		{name: "no database list", want: errEpochScanUnwired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.hold != nil {
				tc.hold()
				defer tc.release()
			}
			if _, err := f.runAll(tc.databases); !errors.Is(err, tc.want) {
				t.Fatalf("scan = %v; want %v", err, tc.want)
			}
		})
	}

	// A hold that begins after the sources are built is seen by the last one.
	s := f.scan(t)
	f.hosts.SetMoveHold(holdAll{})
	if err := s.unchanged(ctx, nil); !errors.Is(err, errEpochScanMoving) {
		t.Fatalf("unchanged during a move = %v; want %v", err, errEpochScanMoving)
	}
	f.hosts.SetMoveHold(nil)

	// A shard that stops leaves files and snapshots the scan no longer places.
	if err := f.factory.Close(epochScanTenant, "app"); err != nil {
		t.Fatalf("Close shard: %v", err)
	}
	if err := s.unchanged(ctx, nil); !errors.Is(err, errEpochScanChanged) {
		t.Fatalf("unchanged after a shard stopped = %v; want %v", err, errEpochScanChanged)
	}
	none := func(context.Context, string) ([]tenantDatabasePlace, error) { return nil, nil }
	if _, err := f.runAll(none); err == nil {
		t.Fatal("the scan passed over the files of a stopped shard")
	}

	if err := f.reg.SealTenant(epochScanTenant); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if _, err := f.runAll(none); !errors.Is(err, errEpochScanBarrier) {
		t.Fatalf("scan of a sealed tenant = %v; want %v", err, errEpochScanBarrier)
	}
}

// delegatingStrategy encrypts through an encryptor of its own, as a barrier in
// hardware mode does.
type delegatingStrategy struct{ seal.SealingStrategy }

func (d delegatingStrategy) BarrierEncryptor(ctx context.Context, rootKey []byte) (seal.SymmetricEncrypter, error) {
	enc, err := d.SealingStrategy.BarrierEncryptor(ctx, rootKey)
	return struct{ seal.SymmetricEncrypter }{enc}, err
}

// TestTenantEpochScan_BarrierHolds proves the scan refuses a barrier whose
// ciphertext names no epoch of its own, and one with a migration on record
// that is unfinished or left a staging copy behind.
func TestTenantEpochScan_BarrierHolds(t *testing.T) {
	ctx := context.Background()
	software, err := seal.NewSoftwareStrategy(ctx, []byte("epoch-scan-test"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	outstanding := &seal.MigrationJournal{Phase: seal.PhaseFailed, StagingOwned: true, Stores: map[string]bool{"db": true}}
	for _, tc := range []struct {
		name     string
		strategy seal.SealingStrategy
		journal  *seal.MigrationJournal
		want     error
	}{
		{name: "software key", strategy: software},
		{name: "no encryption", strategy: seal.NewNoneStrategy(), want: errEpochScanBarrier},
		{name: "hardware mode", strategy: delegatingStrategy{seal.NewNoneStrategy()}, want: errEpochScanBarrier},
		{name: "migration pending", strategy: software, journal: &seal.MigrationJournal{Phase: seal.PhasePending}, want: errEpochScanMigrating},
		{name: "failed migration's staging copy", strategy: software, journal: outstanding, want: errEpochScanMigrating},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := seal.NewMemoryBackend()
			b, err := seal.NewStorageBarrier(volTestLogger(), backend, seal.BarrierConfig{RootKeyPath: "t/root-key"}, tc.strategy)
			if err != nil {
				t.Fatalf("NewStorageBarrier: %v", err)
			}
			if err := b.Initialize(ctx, seal.Credentials{}); err != nil {
				t.Fatalf("Initialize: %v", err)
			}
			if tc.journal != nil {
				blob, err := json.Marshal(tc.journal)
				if err != nil {
					t.Fatalf("Marshal: %v", err)
				}
				if err := backend.Put(ctx, "t/root-key.migration", blob); err != nil {
					t.Fatalf("Put journal: %v", err)
				}
			}
			s := &tenantEpochScan{registry: &TenantHostRegistry{}, tenantID: "bh", barrier: b}
			if err := s.held(ctx); !errors.Is(err, tc.want) {
				t.Fatalf("held = %v; want %v", err, tc.want)
			}
		})
	}
}

// TestTenantEpochScan_StoppedHost proves the log of a tenant Host that is not
// running is refused rather than skipped.
func TestTenantEpochScan_StoppedHost(t *testing.T) {
	f := newEpochScanFixture(t)
	if err := f.hosts.CloseAll(); err != nil {
		t.Fatalf("CloseAll: %v", err)
	}
	if _, err := f.runAll(appDatabase); err == nil {
		t.Fatal("the scan passed over the stores of a stopped tenant host")
	}
}
