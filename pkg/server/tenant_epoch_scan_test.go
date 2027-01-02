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
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/encfs"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync/powerloss"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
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
	return []tenantDatabasePlace{{name: "app", backend: database.BackendRaft, raftHost: database.RaftHostSystem}}, nil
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
		{"cut snapshot frame length", filepath.Join(snap, database.SnapshotDataFile), cut[:2], errEpochScanUnknown},
		{"cut snapshot frame epoch", filepath.Join(snap, database.SnapshotDataFile), cut[:frameLengthSize+3], errEpochScanUnknown},
		{"snapshot metadata outside a snapshot", snapshotMetaFile, []byte("meta"), errEpochScanUnknown},
		{"host identity file outside the tenant host", "host.id", []byte("0123456789abcdef"), errEpochScanUnknown},
		{"snapshot being received", filepath.Join("replica-1", ".import-1", database.SnapshotDataFile), nil, errEpochScanUnknown},
		{"store being re-encrypted", filepath.Join("db"+database.KeyedDirSuffix, "000001.sst"), nil, errEpochScanUnknown},
		{"staging copy of a migration", filepath.Join("db"+database.KeyedDirSuffix+"-1f", "000001.sst"), nil, errEpochScanUnknown},
		{"store kept from a migration", filepath.Join("db"+database.BackupDirSuffix, "000001.sst"), nil, errEpochScanUnknown},
		{"empty snapshot data", filepath.Join(snap, database.SnapshotDataFile), nil, database.ErrEmptySnapshotData},
		{"file store marker outside a file store", fileStoreMarker, []byte(fileStoreEncrypted), errEpochScanUnknown},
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

	t.Run("file that cannot be opened", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "000001.sst")
		writePlain(t, path, []byte("not encrypted by the file layer"))
		if err := os.Chmod(path, 0); err != nil {
			t.Fatalf("Chmod: %v", err)
		}
		want := os.ErrPermission
		if os.Geteuid() == 0 {
			want = errEpochScanUnknown // root opens it, and finds no header
		}
		wantRefused(t, (&tenantEpochScan{roots: []string{dir}}).files, want)
		wantRefused(t, func(_ context.Context, needed func(uint64)) error {
			_, err := scanOpened(hostPlace{}, filepath.Join(dir, "gone.sst"), filepath.Join(dir, "gone.sst"), scanFile, needed)
			return err
		}, os.ErrNotExist)
	})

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

// entryHook is a context that runs change when the walk has asked it for its
// state at times: the walk asks once for each file and directory it meets.
type entryHook struct {
	context.Context
	at     int
	change func()
}

func (h *entryHook) Err() error {
	if h.at--; h.at == 0 {
		h.change()
	}
	return h.Context.Err()
}

// TestTenantEpochScan_FileMovesBehindWalk proves a file renamed from a
// directory not listed yet into one already listed is found although the pass
// met nothing new and missed nothing, also when the file system's clock is too
// coarse for the directories' times to show the rename.
func TestTenantEpochScan_FileMovesBehindWalk(t *testing.T) {
	b := openScanBarrier(t, seal.NewMemoryBackend(), false)
	for _, coarse := range []bool{false, true} {
		t.Run(fmt.Sprintf("coarse clock %v", coarse), func(t *testing.T) {
			dir := t.TempDir()
			a, z := filepath.Join(dir, "a"), filepath.Join(dir, "z")
			if err := os.Mkdir(a, 0o700); err != nil {
				t.Fatalf("Mkdir: %v", err)
			}
			writeEncrypted(t, b, filepath.Join(z, "1.sst"))
			epoch := b.EpochBarrier().CurrentEpoch()
			move := func() {
				info, err := os.Lstat(a)
				if err != nil {
					t.Errorf("Lstat: %v", err)
					return
				}
				if err := os.Rename(filepath.Join(z, "1.sst"), filepath.Join(a, "1.sst")); err != nil {
					t.Errorf("Rename: %v", err)
				}
				if coarse {
					for _, d := range []string{a, z} {
						if err := os.Chtimes(d, info.ModTime(), info.ModTime()); err != nil {
							t.Errorf("Chtimes: %v", err)
						}
					}
				}
			}
			// The walk meets dir, a and z; the file moves before z is listed.
			ctx := &entryHook{Context: context.Background(), at: 3, change: move}
			got := epochSet{}
			if err := (&tenantEpochScan{roots: []string{dir}}).files(ctx, got.add); err != nil {
				t.Fatalf("files: %v", err)
			}
			wantEpochs(t, "moved file", got, epoch)
		})
	}
}

// TestTenantEpochScan_FileSwappedBeforeOpen proves a file that is away from its
// path only while the walk opens it is read on the next pass: reading the file
// that stood in for it does not count as reading it.
func TestTenantEpochScan_FileSwappedBeforeOpen(t *testing.T) {
	b := openScanBarrier(t, seal.NewMemoryBackend(), false)
	dir, away := t.TempDir(), t.TempDir()
	path, aside, other := filepath.Join(dir, "1.sst"), filepath.Join(away, "a"), filepath.Join(away, "b")
	first := b.EpochBarrier().CurrentEpoch()
	writeEncrypted(t, b, path)
	second, err := b.EpochBarrier().Rotate(context.Background())
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	writeEncrypted(t, b, other)

	swapped, restored := false, false
	s := &tenantEpochScan{roots: []string{dir}, beforeOpen: func(string) {
		if !swapped {
			swapped = true
			if err := errors.Join(os.Rename(path, aside), os.Rename(other, path)); err != nil {
				t.Errorf("swap: %v", err)
			}
		}
	}}
	got := epochSet{}
	err = s.files(context.Background(), func(epoch uint64) {
		got.add(epoch)
		if !restored {
			restored = true
			if err := os.Rename(aside, path); err != nil {
				t.Errorf("restore: %v", err)
			}
		}
	})
	if err != nil {
		t.Fatalf("files: %v", err)
	}
	wantEpochs(t, "swapped file", got, first, second)
}

// fakeEpochHomes is a standalone node's home stores.
type fakeEpochHomes struct {
	dir     string
	records []byte
	remote  bool
	err     error
}

func (fakeEpochHomes) HoldHome(string) (string, func(), error) { return "", func() {}, nil }

func (h fakeEpochHomes) HomeEpochPlace(string) (string, []byte, bool, error) {
	return h.dir, h.records, h.remote, h.err
}

// silentHomes cannot say where a home is.
type silentHomes struct{}

func (silentHomes) HoldHome(string) (string, func(), error) { return "", func() {}, nil }

// TestTenantEpochScan_Home proves a standalone home is covered on disk and in
// memory.
// TestTenantEpochScan_DirectorySwappedDuringListing moves a directory aside
// once it is recorded, puts an empty one in its place while it is listed, and
// moves it back before the scan compares it: its time and identity are then the
// recorded ones. The files in it must be found all the same.
func TestTenantEpochScan_DirectorySwappedDuringListing(t *testing.T) {
	b := openScanBarrier(t, seal.NewMemoryBackend(), false)
	for _, swapped := range []string{"", "sub"} {
		t.Run("directory "+strconv.Quote(swapped), func(t *testing.T) {
			base := t.TempDir()
			first, second := filepath.Join(base, "1"), filepath.Join(base, "2")
			target, aside := filepath.Join(first, swapped), filepath.Join(base, "aside")
			epoch := b.EpochBarrier().CurrentEpoch()
			writeEncrypted(t, b, filepath.Join(target, "1.sst"))
			if err := os.Mkdir(second, 0o700); err != nil {
				t.Fatalf("Mkdir: %v", err)
			}
			// Old enough that the times alone settle the first pass.
			old := time.Now().Add(-time.Hour)
			for _, dir := range []string{target, first, second} {
				if err := os.Chtimes(dir, old, old); err != nil {
					t.Fatalf("Chtimes: %v", err)
				}
			}

			swaps, restores := 0, 0
			s := &tenantEpochScan{roots: []string{first, second}, beforeList: func(path string) {
				switch {
				case path == target && swaps == 0:
					swaps++
					if err := errors.Join(os.Rename(target, aside), os.Mkdir(target, 0o700)); err != nil {
						t.Errorf("swap: %v", err)
					}
				case path == second && restores == 0:
					restores++
					if err := errors.Join(os.Remove(target), os.Rename(aside, target), os.Chtimes(first, old, old)); err != nil {
						t.Errorf("restore: %v", err)
					}
				}
			}}
			got := readEpochs(t, s.files)
			if swaps != 1 || restores != 1 {
				t.Fatalf("swaps = %d, restores = %d; want 1 and 1", swaps, restores)
			}
			wantEpochs(t, "swapped directory", got, epoch)
		})
	}
}

// TestTenantEpochScan_ChangeNotYetDurable retires while a file store has
// removed or replaced a record and has not synced the directory, and then loses
// power. What comes back must not need the key that was retired.
func TestTenantEpochScan_ChangeNotYetDurable(t *testing.T) {
	key := []byte("k")
	for _, tc := range []struct {
		name   string
		change func(store *file.Engine) error
		want   []byte
	}{
		{"removed", func(store *file.Engine) error { return store.Delete(key) }, nil},
		{"replaced", func(store *file.Engine) error { return store.Set(key, []byte("new")) }, []byte("new")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			root, image := t.TempDir(), t.TempDir()
			powerloss.New(t, root, image)
			backend := seal.NewMemoryBackend()
			open := func(b *seal.StorageBarrier, root string) *file.Engine {
				store, err := file.New(filepath.Join(root, "file"), file.WithEncryptor(atrest.New(b)))
				if err != nil {
					t.Fatalf("file.New: %v", err)
				}
				t.Cleanup(func() { _ = store.Close() })
				return store
			}

			// The store's own files stay under the first epoch. The record is
			// written again under the second, which only it uses.
			for _, restart := range []bool{false, true} {
				b := openScanBarrier(t, backend, restart)
				store := open(b, root)
				if err := errors.Join(store.Set(key, []byte("old")), store.Close(), b.Seal()); err != nil {
					t.Fatalf("write the record: %v", err)
				}
			}
			b := openScanBarrier(t, backend, true)
			store := open(b, root)
			path, record := onlyRecord(t, root)

			// The first directory sync after the change waits.
			paused, resume, changed := make(chan struct{}), make(chan struct{}), make(chan error, 1)
			var first atomic.Bool
			restoreSync := fsync.SetForTest(func(string) error {
				if now, err := os.Lstat(path); err != nil || !os.SameFile(now, record) {
					if first.CompareAndSwap(false, true) {
						close(paused)
						<-resume
					}
				}
				return nil
			})
			go func() { changed <- tc.change(store) }()
			defer func() {
				close(resume)
				if err := <-changed; err != nil {
					t.Errorf("change: %v", err)
				}
				restoreSync()
			}()
			select {
			case <-paused:
			case <-time.After(30 * time.Second):
				t.Fatal("the store never synced the directory of the record")
			}

			s := &tenantEpochScan{roots: []string{root}, fileStores: []string{filepath.Join(root, "file")}}
			if n, err := b.RetireUnreferencedEpochs(ctx, s.files); n != 1 || err != nil {
				t.Fatalf("retire = (%d, %v); want (1, nil)", n, err)
			}
			after := t.TempDir()
			powerloss.Restore(t, after, image)
			got, err := open(b, after).Get(key)
			if err != nil || !bytes.Equal(got, tc.want) {
				t.Fatalf("record after a power loss = (%q, %v); want %q", got, err, tc.want)
			}
		})
	}
}

// onlyRecord returns the one file under root that is not one of a file store's
// own files.
func onlyRecord(t *testing.T, root string) (path string, info os.FileInfo) {
	t.Helper()
	err := filepath.WalkDir(root, func(p string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() || strings.HasPrefix(entry.Name(), ".qrdb-file-") {
			return err
		}
		if path != "" {
			return fmt.Errorf("both %s and %s", path, p)
		}
		path = p
		info, err = entry.Info()
		return err
	})
	if err != nil || path == "" {
		t.Fatalf("find the record: %q, %v", path, err)
	}
	return path, info
}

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
		{name: "app", backend: database.BackendRaft, raftHost: database.RaftHostSystem},
		{name: "local", backend: database.BackendPebble, dataDir: dir, walDir: dir},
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

// placesOf lists fixed databases.
func placesOf(places ...tenantDatabasePlace) tenantDatabaseLister {
	return func(context.Context, string) ([]tenantDatabasePlace, error) { return places, nil }
}

// TestTenantEpochScan_ExternalWALDir proves the log a Pebble database keeps
// outside its data directory is read, and that one that is missing is an error.
func TestTenantEpochScan_ExternalWALDir(t *testing.T) {
	f := newEpochScanFixture(t)
	dir, walDir := filepath.Join(t.TempDir(), "local"), filepath.Join(t.TempDir(), "wal", "local")
	inStore := f.tb.Barrier().EpochBarrier().CurrentEpoch()
	writeEncrypted(t, f.tb.Barrier(), filepath.Join(dir, "pebble", "000001.sst"))
	inLog := rotateEpoch(t, f.tb)
	writeEncrypted(t, f.tb.Barrier(), filepath.Join(walDir, "000002.log"))
	rotateEpoch(t, f.tb)

	databases := placesOf(tenantDatabasePlace{name: "local", backend: database.BackendPebble, dataDir: dir, walDir: walDir})
	s, err := f.hosts.newTenantEpochScan(context.Background(), epochScanTenant, databases)
	if err != nil {
		t.Fatalf("newTenantEpochScan: %v", err)
	}
	wantEpochs(t, "database with its log elsewhere", readEpochs(t, s.files), inStore, inLog)

	if err := os.RemoveAll(walDir); err != nil {
		t.Fatalf("RemoveAll: %v", err)
	}
	if _, err := f.runAll(databases); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("scan with the log directory gone = %v; want %v", err, os.ErrNotExist)
	}
}

// TestTenantEpochScan_NestedWALDirMissing proves a log directory inside another
// directory the scan reads must exist too.
func TestTenantEpochScan_NestedWALDirMissing(t *testing.T) {
	f := newEpochScanFixture(t)
	dir, walDir := filepath.Join(f.dataRoot, "local"), filepath.Join(f.dataRoot, "wal", "local")
	writeEncrypted(t, f.tb.Barrier(), filepath.Join(dir, "pebble", "000001.sst"))
	rotateEpoch(t, f.tb)
	inLog := f.tb.Barrier().EpochBarrier().CurrentEpoch()
	writeEncrypted(t, f.tb.Barrier(), filepath.Join(walDir, "000002.log"))
	rotateEpoch(t, f.tb)

	databases := placesOf(tenantDatabasePlace{name: "local", backend: database.BackendPebble, dataDir: dir, walDir: walDir})
	got, err := f.runAll(databases)
	if err != nil {
		t.Fatalf("scan with the log directory present: %v", err)
	}
	wantEpochs(t, "log inside the data root", got, inLog)

	if err := os.RemoveAll(walDir); err != nil {
		t.Fatalf("RemoveAll: %v", err)
	}
	if _, err := f.runAll(databases); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("scan with the log directory gone = %v; want %v", err, os.ErrNotExist)
	}
	writePlain(t, walDir, nil)
	if _, err := f.runAll(databases); !errors.Is(err, errEpochScanUnknown) {
		t.Fatalf("scan with a file in place of the log directory = %v; want %v", err, errEpochScanUnknown)
	}
}

// TestTenantEpochScan_TenantHostDatabase proves a raft database hosted on the
// tenant's own Host is covered while that Host runs, and refused otherwise.
// TestTenantEpochScan_StoreDirMissing proves a database or home directory whose
// store directory is gone, or is a link, is refused like a missing log directory.
func TestTenantEpochScan_StoreDirMissing(t *testing.T) {
	f := newEpochScanFixture(t)
	for _, tc := range []struct {
		name, store string
		place       func(dir string) tenantDatabaseLister
	}{
		{"pebble database", "pebble", func(dir string) tenantDatabaseLister {
			return placesOf(tenantDatabasePlace{name: "local", backend: database.BackendPebble, dataDir: dir, walDir: dir})
		}},
		{"file database", "file", func(dir string) tenantDatabaseLister {
			return placesOf(tenantDatabasePlace{name: "docs", backend: database.BackendFile, dataDir: dir})
		}},
		{"home", "pebble", func(dir string) tenantDatabaseLister {
			f.hosts.SetLocalHomeHolder(fakeEpochHomes{dir: dir})
			return placesOf()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, aside := filepath.Join(t.TempDir(), "local"), filepath.Join(t.TempDir(), "aside")
			store := filepath.Join(dir, tc.store)
			inStore := f.tb.Barrier().EpochBarrier().CurrentEpoch()
			writeEncrypted(t, f.tb.Barrier(), filepath.Join(store, "000001.sst"))
			rotateEpoch(t, f.tb)

			databases := tc.place(dir)
			got, err := f.runAll(databases)
			if err != nil {
				t.Fatalf("scan with the store directory present: %v", err)
			}
			wantEpochs(t, "store", got, inStore)

			if err := os.Rename(store, aside); err != nil {
				t.Fatalf("Rename: %v", err)
			}
			if _, err := f.runAll(databases); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("scan with the store directory gone = %v; want %v", err, os.ErrNotExist)
			}
			if err := os.Symlink(aside, store); err != nil {
				t.Fatalf("Symlink: %v", err)
			}
			if _, err := f.runAll(databases); !errors.Is(err, errEpochScanUnknown) {
				t.Errorf("scan with a link in place of the store directory = %v; want %v", err, errEpochScanUnknown)
			}
		})
	}
}

func TestTenantEpochScan_TenantHostDatabase(t *testing.T) {
	f := newEpochScanFixture(t)
	hosted := placesOf(
		tenantDatabasePlace{name: "app", backend: database.BackendRaft, raftHost: database.RaftHostSystem},
		tenantDatabasePlace{name: "orders", backend: database.BackendRaft, raftHost: database.RaftHostTenant},
	)
	got, err := f.runAll(hosted)
	if err != nil {
		t.Fatalf("scan of a database on the tenant's running Host: %v", err)
	}
	wantEpochs(t, "tenant Host", got, f.tb.Barrier().EpochBarrier().CurrentEpoch())

	if err := f.hosts.CloseAll(); err != nil {
		t.Fatalf("CloseAll: %v", err)
	}
	if _, err := f.runAll(hosted); !errors.Is(err, errEpochScanUnstarted) {
		t.Fatalf("scan with the tenant's Host stopped = %v; want %v", err, errEpochScanUnstarted)
	}
}

// TestTenantEpochScan_FileStore proves every file the file backend writes is
// recognized in a store it is using, that the store's epochs are named, and
// that its plaintext marker is accepted only as the backend writes it.
func TestTenantEpochScan_FileStore(t *testing.T) {
	f := newEpochScanFixture(t)
	dir := t.TempDir()
	root := filepath.Join(dir, "file")
	store, err := file.New(root, file.WithEncryptor(atrest.New(f.tb.Barrier())))
	if err != nil {
		t.Fatalf("file.New: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	var want []uint64
	for i := range 3 {
		want = append(want, rotateEpoch(t, f.tb))
		if err := store.Set(fmt.Appendf(nil, "k%d", i), []byte("v")); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}
	batched := rotateEpoch(t, f.tb)
	batch := store.Batch()
	if err := errors.Join(batch.Set([]byte("b1"), []byte("v")), batch.Set([]byte("b2"), []byte("v")), batch.Commit()); err != nil {
		t.Fatalf("batch: %v", err)
	}
	rotateEpoch(t, f.tb)

	databases := placesOf(tenantDatabasePlace{name: "docs", backend: database.BackendFile, dataDir: dir})
	s, err := f.hosts.newTenantEpochScan(context.Background(), epochScanTenant, databases)
	if err != nil {
		t.Fatalf("newTenantEpochScan: %v", err)
	}
	wantEpochs(t, "file store", readEpochs(t, s.files), append(want, batched)...)

	marker := filepath.Join(root, fileStoreMarker)
	for _, content := range []string{"", "4/plaintext", "3/encrypted", fileStoreEncrypted + "\n", "4"} {
		writePlain(t, marker, []byte(content))
		if _, err := f.runAll(databases); !errors.Is(err, errEpochScanUnknown) {
			t.Errorf("scan with marker %q = %v; want %v", content, err, errEpochScanUnknown)
		}
	}
	writePlain(t, marker, []byte(fileStoreEncrypted))
	writePlain(t, filepath.Join(root, "sub", fileStoreMarker), []byte(fileStoreEncrypted))
	if _, err := f.runAll(databases); !errors.Is(err, errEpochScanUnknown) {
		t.Errorf("scan with a marker below the store's root = %v; want %v", err, errEpochScanUnknown)
	}
}

// TestTenantEpochScan_SharedLogSnapshots proves the snapshots of a raft shard
// that logs to the node's shared log are not counted for the tenant: the system
// barrier's key encrypts them, so their epochs are its own.
func TestTenantEpochScan_SharedLogSnapshots(t *testing.T) {
	ctx := context.Background()
	reg := newVolumePooledRegistry(t)
	dataRoot, tb := registerVolumeTenant(t, reg, epochScanTenant)
	for range 4 {
		rotateEpoch(t, tb) // past every epoch the system barrier has
	}
	system := newTestSystemBarrier(t)
	host, mux := newSharedTestHostAt(t, t.TempDir(), system)
	src := newFakeRaftInfoSource()
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src, volTestLogger(), WithMultiplexLogDB(mux))
	t.Cleanup(func() { _ = f.CloseAll() })
	src.add(epochScanTenant, "app", epochScanShardID, dataRoot)
	svcs, err := f.Services(ctx, epochScanTenant, "app")
	if err != nil {
		t.Fatalf("Services: %v", err)
	}
	inState := snapshotAt(t, tb, host, epochScanShardID, svcs.KV.Put)

	shards, err := f.settledShards(epochScanTenant)
	if err != nil || len(shards) != 1 {
		t.Fatalf("settledShards = %d shards, %v; want 1", len(shards), err)
	}
	snap, err := mux.GetSnapshot(epochScanShardID, shards[0].replicaID)
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	if _, under := pathUnder(snap.Filepath, shards[0].dataDir); !under {
		t.Fatalf("snapshot %s is outside the shard's directory %s", snap.Filepath, shards[0].dataDir)
	}
	s := &tenantEpochScan{tenantID: epochScanTenant, barrier: tb.Barrier(), factory: f, shards: shards, roots: []string{shards[0].dataDir}}
	if got := readEpochs(t, s.raftSnapshots); len(got) != 0 {
		t.Errorf("the snapshots of a shard on the shared log named epochs %v of the tenant", got)
	}
	got := readEpochs(t, s.files)
	wantEpochs(t, "state machine", got, inState)
	if epoch := system.EpochBarrier().CurrentEpoch(); got[epoch] {
		t.Errorf("the files named epoch %d, which is the system barrier's: %v", epoch, got)
	}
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
		{name: "raft database not running", databases: one(tenantDatabasePlace{name: "late", backend: database.BackendRaft, raftHost: database.RaftHostSystem}), want: errEpochScanUnstarted},
		{name: "raft database with no host named", databases: one(tenantDatabasePlace{name: "app", backend: database.BackendRaft}), want: errEpochScanUnwired},
		{name: "raft database on an unknown host", databases: one(tenantDatabasePlace{name: "app", backend: database.BackendRaft, raftHost: "other"}), want: errEpochScanUnknown},
		{name: "Pebble database whose log is not located", databases: one(tenantDatabasePlace{name: "x", backend: database.BackendPebble, dataDir: t.TempDir()}), want: errEpochScanUnwired},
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

// openScanBarrier opens the software-keyed barrier kept in backend: a new one
// is initialized, an existing one is unsealed as a restart does.
func openScanBarrier(t *testing.T, backend seal.StorageBackend, restart bool) *seal.StorageBarrier {
	t.Helper()
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("epoch-scan-test"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	b, err := seal.NewStorageBarrier(volTestLogger(), backend, seal.BarrierConfig{RootKeyPath: "t/root-key"}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	open := b.Initialize
	if restart {
		open = b.Unseal
	}
	if err := open(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("open barrier (restart %v): %v", restart, err)
	}
	return b
}

// wantRefused fails unless source returns want and so keeps every key: it is
// given to a barrier with one old epoch that nothing names, which the barrier
// retires as soon as the source is left out.
func wantRefused(t *testing.T, source seal.EpochSource, want error) {
	t.Helper()
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	b := openScanBarrier(t, backend, false)
	old, err := b.Encrypt([]byte("record"))
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	b = openScanBarrier(t, backend, true)

	if retired, err := b.RetireUnreferencedEpochs(ctx, source); retired != 0 || !errors.Is(err, want) {
		t.Errorf("retire = (%d, %v); want (0, %v)", retired, err, want)
	}
	if _, err := b.Decrypt(old); err != nil {
		t.Errorf("a refused scan lost an epoch: %v", err)
	}
	if retired, err := b.RetireUnreferencedEpochs(ctx); retired != 1 || err != nil {
		t.Errorf("retire without the source = (%d, %v); want (1, nil)", retired, err)
	}
}

// fixedDataRoot is a tenant directory that gives one answer for every tenant.
type fixedDataRoot struct {
	root string
	err  error
}

func (d fixedDataRoot) dataRootOf(context.Context, string) (string, error) { return d.root, d.err }

func (fixedDataRoot) isVolumeTenant(context.Context, string) (bool, error) { return true, nil }

// TestTenantEpochScan_StandaloneNode proves the scan of a node with standalone
// homes and no raft shards: it names what the home and the data root hold, and
// refuses a tenant whose stores it cannot locate.
func TestTenantEpochScan_StandaloneNode(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	_, tb := registerVolumeTenant(t, reg, epochScanTenant)
	root, home := t.TempDir(), t.TempDir()
	inRoot := tb.Barrier().EpochBarrier().CurrentEpoch()
	writeEncrypted(t, tb.Barrier(), filepath.Join(root, "000001.sst"))
	inHome := rotateEpoch(t, tb)
	writeEncrypted(t, tb.Barrier(), filepath.Join(home, "pebble", "000001.sst"))

	none := func(context.Context, string) ([]tenantDatabasePlace, error) { return nil, nil }
	errLookup := errors.New("lookup")
	for _, tc := range []struct {
		name    string
		tenant  string
		tenants fixedDataRoot
		homeErr error
		epochs  []uint64
		want    error
	}{
		{name: "placed", tenant: epochScanTenant, tenants: fixedDataRoot{root: root}, epochs: []uint64{inRoot, inHome}},
		{name: "not on a volume pool", tenant: epochScanTenant, tenants: fixedDataRoot{err: &volume.AssignmentNotFoundError{TenantID: epochScanTenant}}, epochs: []uint64{inHome}},
		{name: "unknown tenant", tenant: "nobody", tenants: fixedDataRoot{root: root}, want: seal.ErrTenantNotFound},
		{name: "data root lookup fails", tenant: epochScanTenant, tenants: fixedDataRoot{err: errLookup}, want: errLookup},
		{name: "data root unset", tenant: epochScanTenant, want: ErrTenantDataRootUnset},
		{name: "home lookup fails", tenant: epochScanTenant, tenants: fixedDataRoot{root: root}, homeErr: errLookup, want: errLookup},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hosts := NewTenantHostRegistry(reg, tc.tenants, volTestLogger())
			hosts.SetLocalHomeHolder(fakeEpochHomes{dir: home, err: tc.homeErr})
			sources, err := hosts.tenantEpochSources(context.Background(), tc.tenant, none)
			if !errors.Is(err, tc.want) {
				t.Fatalf("tenantEpochSources = %v; want %v", err, tc.want)
			}
			if tc.want != nil && sources != nil {
				t.Fatalf("a refused scan returned %d sources", len(sources))
			}
			got := epochSet{}
			for _, source := range sources {
				for epoch := range readEpochs(t, source) {
					got.add(epoch)
				}
			}
			wantEpochs(t, tc.name, got, tc.epochs...)
		})
	}
}

// fakeWAL is a write-ahead log that gives fixed answers.
type fakeWAL struct {
	logdb.LogDB
	floor  uint64
	snap   string // path of the latest snapshot
	err    error
	onRead func()
}

func (w fakeWAL) MinLiveEpoch() (uint64, error) {
	if w.onRead != nil {
		w.onRead()
	}
	return w.floor, w.err
}

func (w fakeWAL) GetSnapshot(uint64, uint64) (logdb.Snapshot, error) {
	return logdb.Snapshot{Filepath: w.snap}, w.err
}

// fakeShardScan returns a scan of one running raft shard whose dedicated log
// is wal, and the factory that runs it. A nil wal is not registered.
func fakeShardScan(t *testing.T, b *seal.StorageBarrier, wal logdb.LogDB) (*tenantEpochScan, *RaftBackendFactory) {
	t.Helper()
	mux, err := database.NewMultiplexLogDB(fakeWAL{}, nil)
	if err != nil {
		t.Fatalf("NewMultiplexLogDB: %v", err)
	}
	if wal != nil {
		if err := mux.Register(epochScanShardID, wal, b.EpochBarrier()); err != nil {
			t.Fatalf("Register: %v", err)
		}
	}
	rs := &raftShard{tenantID: epochScanTenant, database: "app", shardID: epochScanShardID, replicaID: 1, dedicatedWAL: fakeWAL{}}
	f := &RaftBackendFactory{walMux: mux, shards: map[raftShardKey]*raftShard{{tenantID: epochScanTenant, database: "app"}: rs}}
	return &tenantEpochScan{tenantID: epochScanTenant, barrier: b, factory: f, shards: []*raftShard{rs}}, f
}

// TestTenantEpochScan_LogRefusals proves a write-ahead log that cannot answer
// for its epochs or its snapshot is an error, and that an empty log is not.
func TestTenantEpochScan_LogRefusals(t *testing.T) {
	b := openScanBarrier(t, seal.NewMemoryBackend(), false)
	errRead := errors.New("log read")
	failing := fakeWAL{err: errRead}

	t.Run("host log", func(t *testing.T) {
		for _, tc := range []struct {
			wal  logdb.LogDB
			want error
		}{
			{struct{ logdb.LogDB }{fakeWAL{}}, errEpochScanUnknown},
			{failing, errRead},
		} {
			wantRefused(t, (&tenantEpochScan{barrier: b, host: &tenantHost{logDB: tc.wal}}).hostWAL, tc.want)
		}
		empty := &tenantEpochScan{barrier: b, host: &tenantHost{logDB: fakeWAL{}}}
		if got := readEpochs(t, empty.hostWAL); len(got) != 0 {
			t.Errorf("an empty log named epochs %v", got)
		}
	})

	t.Run("raft log", func(t *testing.T) {
		s, _ := fakeShardScan(t, b, failing)
		wantRefused(t, s.raftWALs, errRead)
		s, _ = fakeShardScan(t, b, nil)
		wantRefused(t, s.raftWALs, errEpochScanUnknown)
		s, f := fakeShardScan(t, b, fakeWAL{})
		f.walMux = nil
		wantRefused(t, s.raftWALs, errEpochScanUnwired)
	})

	t.Run("raft snapshot", func(t *testing.T) {
		s, _ := fakeShardScan(t, b, failing)
		wantRefused(t, s.raftSnapshots, errRead)
		s, _ = fakeShardScan(t, b, fakeWAL{snap: filepath.Join(t.TempDir(), "elsewhere")})
		wantRefused(t, s.raftSnapshots, errEpochScanUnknown)
		s, f := fakeShardScan(t, b, fakeWAL{})
		f.walMux = nil
		wantRefused(t, s.raftSnapshots, errEpochScanUnwired)
	})

	t.Run("shard stops while its log is read", func(t *testing.T) {
		var f *RaftBackendFactory
		s, f := fakeShardScan(t, b, fakeWAL{onRead: func() {
			f.mu.Lock()
			defer f.mu.Unlock()
			clear(f.shards)
		}})
		wantRefused(t, s.raftWALs, errEpochScanChanged)
	})

	t.Run("shard starts while the log is read", func(t *testing.T) {
		var f *RaftBackendFactory
		s, f := fakeShardScan(t, b, fakeWAL{onRead: func() {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.starting = map[raftShardKey]*startingShard{{tenantID: epochScanTenant, database: "late"}: {}}
		}})
		wantRefused(t, s.raftWALs, errEpochScanChanged)
	})
}

// TestTenantEpochScan_SettledShards proves the tenant's shards come in one
// order, without another tenant's, and not while a restore has one stopped.
func TestTenantEpochScan_SettledShards(t *testing.T) {
	f := &RaftBackendFactory{shards: map[raftShardKey]*raftShard{}}
	for _, key := range []raftShardKey{{epochScanTenant, "c"}, {epochScanTenant, "a"}, {"other", "b"}, {epochScanTenant, "d"}} {
		f.shards[key] = &raftShard{tenantID: key.tenantID, database: key.database}
	}
	f.pendingRestore = map[uint64]raftShardKey{1: {"other", "z"}}
	shards, err := f.settledShards(epochScanTenant)
	if err != nil {
		t.Fatalf("settledShards: %v", err)
	}
	var names []string
	for _, rs := range shards {
		names = append(names, rs.database)
	}
	if want := []string{"a", "c", "d"}; !slices.Equal(names, want) {
		t.Fatalf("settledShards = %v; want %v", names, want)
	}

	f.pendingRestore[2] = raftShardKey{epochScanTenant, "z"}
	s := &tenantEpochScan{tenantID: epochScanTenant, factory: f, shards: shards}
	wantRefused(t, func(context.Context, func(uint64)) error { return s.sameShards() }, errEpochScanChanged)
}

// unreadableJournal is a barrier backend that cannot read a migration journal.
type unreadableJournal struct {
	seal.StorageBackend
	err error
}

func (u unreadableJournal) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.HasSuffix(key, ".migration") {
		return nil, u.err
	}
	return u.StorageBackend.Get(ctx, key)
}

// TestTenantEpochScan_Changed proves the closing check refuses a tenant that
// was removed, given another barrier or stopped since the scan began, and one
// whose migration journal cannot be read.
func TestTenantEpochScan_Changed(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	_, tb := registerVolumeTenant(t, reg, epochScanTenant)
	scanOf := func(reg *seal.BarrierRegistry) *tenantEpochScan {
		return &tenantEpochScan{registry: &TenantHostRegistry{barrierReg: reg}, tenantID: epochScanTenant, barrier: tb.Barrier()}
	}
	if got := readEpochs(t, scanOf(reg).unchanged); len(got) != 0 {
		t.Fatalf("the check named epochs %v", got)
	}

	other := newVolumePooledRegistry(t)
	wantRefused(t, scanOf(other).unchanged, seal.ErrTenantNotFound)
	registerVolumeTenant(t, other, epochScanTenant)
	wantRefused(t, scanOf(other).unchanged, errEpochScanChanged)

	stopped := scanOf(reg)
	stopped.host = &tenantHost{}
	wantRefused(t, stopped.unchanged, errEpochScanChanged)

	errJournal := errors.New("journal read")
	unreadable := scanOf(reg)
	unreadable.barrier = openScanBarrier(t, unreadableJournal{seal.NewMemoryBackend(), errJournal}, false)
	wantRefused(t, unreadable.unchanged, errJournal)
}

// TestTenantEpochScan_TreeChanges proves what the file source does when the
// tree changes under it: what is deleted is passed over and the rest is still
// named, and a directory that is no longer one is an error, as is a context
// that ends.
func TestTenantEpochScan_TreeChanges(t *testing.T) {
	b := openScanBarrier(t, seal.NewMemoryBackend(), false)
	// tree holds a/1.sst, which is read first, then a/2.sst and b/3.sst.
	tree := func(t *testing.T) string {
		dir := t.TempDir()
		for _, name := range []string{"a/1.sst", "a/2.sst", "b/3.sst"} {
			writeEncrypted(t, b, filepath.Join(dir, name))
		}
		return dir
	}
	remove := func(t *testing.T, path string) {
		if err := os.RemoveAll(path); err != nil {
			t.Errorf("RemoveAll: %v", err)
		}
	}
	replace := func(t *testing.T, path string) {
		remove(t, path)
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Errorf("WriteFile: %v", err)
		}
	}
	// filesWith runs change once, when the first file has been read.
	filesWith := func(dir string, change func()) seal.EpochSource {
		return func(ctx context.Context, needed func(uint64)) error {
			changed := false
			return (&tenantEpochScan{roots: []string{dir}}).files(ctx, func(epoch uint64) {
				needed(epoch)
				if !changed {
					changed = true
					change()
				}
			})
		}
	}

	for _, gone := range []string{"a/2.sst", "b"} {
		t.Run("deleted "+gone, func(t *testing.T) {
			dir := tree(t)
			late, err := b.EpochBarrier().Rotate(context.Background())
			if err != nil {
				t.Fatalf("Rotate: %v", err)
			}
			got := readEpochs(t, filesWith(dir, func() {
				remove(t, filepath.Join(dir, gone))
				writeEncrypted(t, b, filepath.Join(dir, "a", "0.sst"))
			}))
			wantEpochs(t, "file written behind the walk", got, late)
		})
	}
	for _, path := range []string{"a", "b"} {
		t.Run("directory replaced by a file "+path, func(t *testing.T) {
			dir := tree(t)
			wantRefused(t, filesWith(dir, func() { replace(t, filepath.Join(dir, path)) }), syscall.ENOTDIR)
		})
	}
	t.Run("context ends", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		source := filesWith(tree(t), cancel)
		wantRefused(t, func(_ context.Context, needed func(uint64)) error { return source(ctx, needed) }, context.Canceled)
	})
}

// TestTenantEpochScan_ShardDirectories proves the files of every running shard
// are read when several share a directory, and that one more shard's are
// refused.
func TestTenantEpochScan_ShardDirectories(t *testing.T) {
	b := openScanBarrier(t, seal.NewMemoryBackend(), false)
	dir := t.TempDir()
	var want []uint64
	for _, path := range []string{"shard-7/1.sst", "shard-9/1.sst", "shard-9/shard-9/1.sst"} {
		want = append(want, b.EpochBarrier().CurrentEpoch())
		writeEncrypted(t, b, filepath.Join(dir, path))
		if _, err := b.EpochBarrier().Rotate(context.Background()); err != nil {
			t.Fatalf("Rotate: %v", err)
		}
	}
	s := &tenantEpochScan{roots: []string{dir}, shards: []*raftShard{{shardID: 7, dataDir: dir}, {shardID: 9, dataDir: dir}}}
	wantEpochs(t, "shard directories", readEpochs(t, s.files), want...)

	writeEncrypted(t, b, filepath.Join(dir, "shard-11", "1.sst"))
	wantRefused(t, s.files, errEpochScanUnstarted)
}
