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

package seal

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

const volumeKeyRecordTestRoot = "test/root-key"

// errHolderOffline is the error the tests make a share distribution fail with.
var errHolderOffline = errors.New("the holder is offline")

// newVolumeKeyRecordBarrier returns a barrier over backend. Over the storage
// of an earlier barrier it is that barrier after a restart, still sealed.
func newVolumeKeyRecordBarrier(t *testing.T, backend StorageBackend) *StorageBarrier {
	t.Helper()
	b, err := NewStorageBarrier(testLogger(), backend,
		BarrierConfig{RootKeyPath: volumeKeyRecordTestRoot}, testSoftwareStrategy(t))
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	return b
}

// volumeKeyRecords returns the paths of the records backend holds.
func volumeKeyRecords(t *testing.T, backend StorageBackend) []string {
	t.Helper()
	paths, err := backend.List(context.Background(), volumeKeyRecordTestRoot+volumeKeyRecordSuffix)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	return paths
}

// mustVolumeKey returns the key the default provider gives for a pool.
func mustVolumeKey(t *testing.T, b *StorageBarrier, nodeID, pool string) volume.VolumeKey {
	t.Helper()
	key, err := (&softwareVolumeKeyProvider{system: b}).VolumeKey(context.Background(), nodeID, pool, pool)
	if err != nil {
		t.Fatalf("VolumeKey(%q, %q): %v", nodeID, pool, err)
	}
	return key
}

// refusedVolumeKey requires the default provider to refuse a pool with a
// volumeKeyRecordError naming it, and returns the error.
func refusedVolumeKey(t *testing.T, b *StorageBarrier, nodeID, pool string) error {
	t.Helper()
	key, err := (&softwareVolumeKeyProvider{system: b}).VolumeKey(context.Background(), nodeID, pool, pool)
	var target *volumeKeyRecordError
	if !errors.As(err, &target) {
		t.Fatalf("VolumeKey(%q, %q) = %v, want *volumeKeyRecordError", nodeID, pool, err)
	}
	if target.Pool != pool || !strings.Contains(err.Error(), pool) {
		t.Fatalf("error %q does not name pool %q", err, pool)
	}
	if key != (volume.VolumeKey{}) {
		t.Fatal("a refused record still gave a key")
	}
	return err
}

// TestVolumeKeyRecord_ReadBackAfterReopen: the first unlock writes the pool's
// record beside the root key, sealed; after a restart the same record is read,
// not written again, and gives the same key.
func TestVolumeKeyRecord_ReadBackAfterReopen(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	backend := NewMemoryBackend()
	b := newVolumeKeyRecordBarrier(t, backend)
	creds := initBarrier(t, b)
	// A name with a path in it: pool names are free text.
	const pool = "fast/../bulk"

	if got := volumeKeyRecords(t, backend); len(got) != 0 {
		t.Fatalf("records before the first unlock: %v", got)
	}
	first := mustVolumeKey(t, b, "node-1", pool)
	paths := volumeKeyRecords(t, backend)
	if len(paths) != 1 {
		t.Fatalf("records after the first unlock: %v, want one", paths)
	}
	if name := strings.TrimPrefix(paths[0], volumeKeyRecordTestRoot); strings.Contains(name, "/") {
		t.Fatalf("record path %q is not a sibling of the root key", paths[0])
	}
	stored, err := backend.Get(ctx, paths[0])
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if bytes.Contains(stored, []byte(algparams.HKDFSHA256)) || bytes.Contains(stored, []byte(pool)) {
		t.Fatal("the record is stored in the clear")
	}
	plain, err := b.Get(ctx, paths[0])
	if err != nil {
		t.Fatalf("open the record: %v", err)
	}
	header, bound, err := algparams.Parse(plain)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if want := (algparams.Header{KDF: algparams.HKDFSHA256, KDFOutputLength: 32}); header != want {
		t.Fatalf("recorded header = %+v, want %+v", header, want)
	}
	if string(bound) != "\x00\x00\x00\x00\x00\x00\x00\x06node-1"+"\x00\x00\x00\x00\x00\x00\x00\x0c"+pool {
		t.Fatalf("record is bound to %q", bound)
	}

	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	reopened := newVolumeKeyRecordBarrier(t, backend)
	if err := reopened.Unseal(ctx, creds); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	if again := mustVolumeKey(t, reopened, "node-1", pool); again != first {
		t.Fatal("the reopened barrier derives another key for the same pool")
	}
	after, err := backend.Get(ctx, paths[0])
	if err != nil {
		t.Fatalf("Get after reopening: %v", err)
	}
	if !bytes.Equal(stored, after) {
		t.Fatal("reopening rewrote the record")
	}

	// Another pool and another node have records of their own.
	mustVolumeKey(t, reopened, "node-1", "other")
	mustVolumeKey(t, reopened, "node-2", pool)
	if got := volumeKeyRecords(t, backend); len(got) != 3 {
		t.Fatalf("records = %v, want three", got)
	}
}

// TestVolumeKeyRecord_TamperedRecordRefused changes the stored record between
// two unseals: that pool stays locked and its record stays as it is, and the
// other pool of the node opens.
func TestVolumeKeyRecord_TamperedRecordRefused(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	flip := func(at func(n int) int) func([]byte) []byte {
		return func(stored []byte) []byte {
			stored[at(len(stored))] ^= 0x01
			return stored
		}
	}
	for name, tamper := range map[string]func([]byte) []byte{
		"first byte":  flip(func(int) int { return 0 }),
		"middle byte": flip(func(n int) int { return n / 2 }),
		"last byte":   flip(func(n int) int { return n - 1 }),
		"cut short":   func(stored []byte) []byte { return stored[:len(stored)-1] },
		"emptied":     func([]byte) []byte { return []byte{} },
	} {
		t.Run(name, func(t *testing.T) {
			backend := NewMemoryBackend()
			b := newVolumeKeyRecordBarrier(t, backend)
			creds := initBarrier(t, b)
			mustVolumeKey(t, b, "node-1", "fast")
			path := volumeKeyRecords(t, backend)[0]
			if err := b.Seal(); err != nil {
				t.Fatalf("Seal: %v", err)
			}

			stored, err := backend.Get(ctx, path)
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			tampered := tamper(stored)
			if err := backend.Put(ctx, path, tampered); err != nil {
				t.Fatalf("Put: %v", err)
			}

			rec := &recorder{}
			vl := NewVolumeLifecycle(b, "node-1", testLogger())
			for _, pool := range []string{"fast", "bulk"} {
				if err := vl.Track(pool, &fakeLockable{name: pool, rec: rec}); err != nil {
					t.Fatalf("Track(%q): %v", pool, err)
				}
			}
			if err := b.Unseal(ctx, creds); err != nil {
				t.Fatalf("Unseal: %v", err)
			}
			if got := rec.all(); len(got) != 1 || got[0] != "unlock:bulk" {
				t.Fatalf("events = %v, want only the untouched pool unlocked", got)
			}
			refusedVolumeKey(t, b, "node-1", "fast")
			after, err := backend.Get(ctx, path)
			if err != nil {
				t.Fatalf("Get after the refusal: %v", err)
			}
			if !bytes.Equal(after, tampered) {
				t.Fatal("the refused record was replaced")
			}
		})
	}
}

// TestVolumeKeyRecord_ContentRefused: a record the barrier opens is still
// refused when its header does not describe a volume key, or when it was
// written for another node or pool. That the recorded output length is what
// refuses also shows the key is derived with the recorded header.
func TestVolumeKeyRecord_ContentRefused(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	record := func(t *testing.T, h algparams.Header, identity string) []byte {
		t.Helper()
		out, err := h.MarshalBinary()
		if err != nil {
			t.Fatalf("MarshalBinary: %v", err)
		}
		return append(out, identity...)
	}
	short := defaultVolumeKeyHeader()
	short.KDFOutputLength--
	const identity = "\x00\x00\x00\x00\x00\x00\x00\x06node-1" + "\x00\x00\x00\x00\x00\x00\x00\x04fast"

	b := newVolumeKeyRecordBarrier(t, NewMemoryBackend())
	initBarrier(t, b)
	put := func(t *testing.T, content []byte) {
		t.Helper()
		if err := b.Put(ctx, b.volumeKeyRecordPath(identity), content); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}

	t.Run("no header", func(t *testing.T) {
		put(t, []byte(identity))
		var target *algparams.MissingHeaderError
		if err := refusedVolumeKey(t, b, "node-1", "fast"); !errors.As(err, &target) {
			t.Fatalf("error = %v, want *algparams.MissingHeaderError", err)
		}
	})
	for name, other := range map[string]string{
		"another pool":       "\x00\x00\x00\x00\x00\x00\x00\x06node-1" + "\x00\x00\x00\x00\x00\x00\x00\x04bulk",
		"another node":       "\x00\x00\x00\x00\x00\x00\x00\x06node-2" + "\x00\x00\x00\x00\x00\x00\x00\x04fast",
		"names with no size": "node-1\x00fast",
		"no identity":        "",
	} {
		t.Run(name, func(t *testing.T) {
			put(t, record(t, defaultVolumeKeyHeader(), other))
			if err := refusedVolumeKey(t, b, "node-1", "fast"); !errors.Is(err, errVolumeKeyRecordIdentity) {
				t.Fatalf("error = %v, want errVolumeKeyRecordIdentity", err)
			}
		})
	}
	t.Run("another key length", func(t *testing.T) {
		put(t, record(t, short, identity))
		_, err := (&softwareVolumeKeyProvider{system: b}).VolumeKey(ctx, "node-1", "fast", "fast")
		var target *volume.VolumeKeyDerivationError
		var malformed *algparams.MalformedHeaderError
		if !errors.As(err, &target) || !errors.As(err, &malformed) {
			t.Fatalf("error = %v, want *volume.VolumeKeyDerivationError wrapping *algparams.MalformedHeaderError", err)
		}
	})
}

// TestVolumeKeyRecord_LostRecordKeepsThePoolLocked deletes the record of a pool
// that has been unlocked: after a restart that pool stays locked and gets no
// new record, and the other pool of the node opens. With the record back from
// a backup the pool has the key it had.
func TestVolumeKeyRecord_LostRecordKeepsThePoolLocked(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	backend := NewMemoryBackend()
	b := newVolumeKeyRecordBarrier(t, backend)
	creds := initBarrier(t, b)
	want := mustVolumeKey(t, b, "node-1", "fast")
	path := volumeKeyRecords(t, backend)[0]
	backup, err := backend.Get(ctx, path)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := backend.Delete(ctx, path); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	restarted := newVolumeKeyRecordBarrier(t, backend)
	rec := &recorder{}
	vl := NewVolumeLifecycle(restarted, "node-1", testLogger())
	for _, pool := range []string{"fast", "bulk"} {
		if err := vl.Track(pool, &fakeLockable{name: pool, rec: rec}); err != nil {
			t.Fatalf("Track(%q): %v", pool, err)
		}
	}
	if err := restarted.Unseal(ctx, creds); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	if got := rec.all(); !slices.Equal(got, []string{"unlock:bulk"}) {
		t.Fatalf("events = %v, want only the pool that lost no record unlocked", got)
	}
	if err := refusedVolumeKey(t, restarted, "node-1", "fast"); !errors.Is(err, errVolumeKeyRecordMissing) {
		t.Fatalf("error = %v, want errVolumeKeyRecordMissing", err)
	}
	if exists, err := backend.Exists(ctx, path); err != nil || exists {
		t.Fatalf("the lost record: exists = %v, %v, want it not written anew", exists, err)
	}

	if err := backend.Put(ctx, path, backup); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if mustVolumeKey(t, restarted, "node-1", "fast") != want {
		t.Fatal("the restored record gives another key")
	}
}

// markerFailingBackend fails the write of every marker while err is set.
type markerFailingBackend struct {
	StorageBackend
	err error
}

func (m *markerFailingBackend) PutIfAbsent(ctx context.Context, key string, data []byte) (bool, error) {
	if m.err != nil && strings.HasPrefix(key, volumeKeyRecordTestRoot+volumeKeyRecordMarkerSuffix) {
		return false, m.err
	}
	return m.StorageBackend.PutIfAbsent(ctx, key, data)
}

// TestVolumeKeyRecord_NoKeyWithoutTheMarker: a first unlock that stored the
// record and not its marker gives no key. The next one keeps the record and
// stores the marker, and from then on a lost record is noticed.
func TestVolumeKeyRecord_NoKeyWithoutTheMarker(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	backend := &markerFailingBackend{StorageBackend: NewMemoryBackend(), err: errStorageInject}
	b := newVolumeKeyRecordBarrier(t, backend)
	initBarrier(t, b)
	if err := refusedVolumeKey(t, b, "node-1", "fast"); !errors.Is(err, errStorageInject) {
		t.Fatalf("error = %v, want the storage fault", err)
	}
	paths := volumeKeyRecords(t, backend)
	if len(paths) != 1 {
		t.Fatalf("records after the fault: %v, want one", paths)
	}
	stored, err := backend.Get(ctx, paths[0])
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	backend.err = nil
	mustVolumeKey(t, b, "node-1", "fast")
	after, err := backend.Get(ctx, paths[0])
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !bytes.Equal(stored, after) {
		t.Fatal("the record was written again")
	}
	if err := backend.Delete(ctx, paths[0]); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := refusedVolumeKey(t, b, "node-1", "fast"); !errors.Is(err, errVolumeKeyRecordMissing) {
		t.Fatalf("error = %v, want errVolumeKeyRecordMissing", err)
	}
}

// TestVolumeKeyRecord_NamesWithSeparatorsStayApart: a node ID and a pool name
// may hold a zero byte. Two pairs that read the same when a zero byte joins
// them have records, identities and keys of their own.
func TestVolumeKeyRecord_NamesWithSeparatorsStayApart(t *testing.T) {
	parallelUnderFIPS(t)
	backend := NewMemoryBackend()
	b := newVolumeKeyRecordBarrier(t, backend)
	initBarrier(t, b)
	type pair struct{ nodeID, pool string }
	first, second := pair{"node\x00a", "b"}, pair{"node", "a\x00b"}
	if first.nodeID+"\x00"+first.pool != second.nodeID+"\x00"+second.pool {
		t.Fatal("the pairs do not join to the same bytes")
	}

	firstID := volumeKeyRecordIdentity(first.nodeID, first.pool)
	secondID := volumeKeyRecordIdentity(second.nodeID, second.pool)
	if firstID == secondID {
		t.Errorf("both pairs have the identity %q", firstID)
	}
	if path := b.volumeKeyRecordPath(firstID); path == b.volumeKeyRecordPath(secondID) {
		t.Errorf("both pairs have their record at %q", path)
	}
	if mustVolumeKey(t, b, first.nodeID, first.pool) == mustVolumeKey(t, b, second.nodeID, second.pool) {
		t.Error("both pairs have the same key")
	}
	if got := volumeKeyRecords(t, backend); len(got) != 2 {
		t.Errorf("records = %v, want one for each pair", got)
	}
}

// TestVolumeKeyRecord_StorageFault: a store that cannot say whether the record
// exists, or cannot keep a new one, gives no key.
func TestVolumeKeyRecord_StorageFault(t *testing.T) {
	parallelUnderFIPS(t)
	backend := newFailingBackend()
	b := newVolumeKeyRecordBarrier(t, backend)
	initBarrier(t, b)

	backend.existErr = errStorageInject
	if err := refusedVolumeKey(t, b, "node-1", "fast"); !errors.Is(err, errStorageInject) {
		t.Fatalf("error = %v, want the storage fault", err)
	}
	backend.existErr, backend.putErr = nil, errStorageInject
	if err := refusedVolumeKey(t, b, "node-1", "fast"); !errors.Is(err, errStorageInject) {
		t.Fatalf("error = %v, want the storage fault", err)
	}
	backend.putErr = nil
	if got := volumeKeyRecords(t, backend); len(got) != 0 {
		t.Fatalf("records after the faults: %v", got)
	}
}

// TestVolumeKeyRecord_RolledBackInitialization: an initialization whose share
// distribution fails has unlocked the pools already, so it has written their
// records under a root key that the rollback then discards. The records go
// too, and the initialization after the restart unlocks the pool.
func TestVolumeKeyRecord_RolledBackInitialization(t *testing.T) {
	ctx := context.Background()
	b, backend, dist := newUninitializedShamirBarrier(t, 2, 3)
	rec := &recorder{}
	track := func(b *StorageBarrier) {
		t.Helper()
		if err := NewVolumeLifecycle(b, "node-1", testLogger()).Track("fast", &fakeLockable{name: "fast", rec: rec}); err != nil {
			t.Fatalf("Track: %v", err)
		}
	}
	unlocks := func() int {
		n := 0
		for _, event := range rec.all() {
			if event == "unlock:fast" {
				n++
			}
		}
		return n
	}
	track(b)
	dist.mu.Lock()
	dist.failNext = errStorageInject
	dist.mu.Unlock()
	if _, err := b.InitializeShamir(ctx, ""); !errors.Is(err, errStorageInject) {
		t.Fatalf("InitializeShamir with a failing distributor = %v, want %v", err, errStorageInject)
	}
	if got := unlocks(); got != 1 {
		t.Fatalf("the failed initialization unlocked the pool %d times, want once", got)
	}
	left, err := backend.List(ctx, b.config.RootKeyPath+volumeKeyRecordSuffix)
	if err != nil || len(left) != 0 {
		t.Fatalf("records after the rollback: %v, %v", left, err)
	}

	shamirStrategy, err := NewShamirStrategy(2, 3)
	if err != nil {
		t.Fatal(err)
	}
	restarted, err := NewStorageBarrier(testLogger(), backend, b.config, shamirStrategy)
	if err != nil {
		t.Fatal(err)
	}
	restarted.SetCeremonyDistributor(dist)
	restarted.SetHolderVerifier(newTestVerifier())
	track(restarted)
	if _, err := restarted.InitializeShamir(ctx, ""); err != nil {
		t.Fatalf("InitializeShamir after the restart: %v", err)
	}
	if got := unlocks(); got != 2 {
		t.Fatalf("the pool was unlocked %d times in all, want twice", got)
	}
}

// stoppingBackend is a store whose process dies: once the root key has been
// deleted it serves left more calls that list or change something, and after
// them it fails every call. With left < 0 it never dies.
type stoppingBackend struct {
	StorageBackend
	rootKey string
	left    int
	armed   bool
	stopped bool
}

// step counts one call and reports the failure of a store that has stopped.
func (s *stoppingBackend) step() error {
	if s.armed && s.left == 0 {
		s.stopped = true
	}
	if s.stopped {
		return errStorageInject
	}
	if s.armed {
		s.left--
	}
	return nil
}

func (s *stoppingBackend) Put(ctx context.Context, key string, data []byte) error {
	if err := s.step(); err != nil {
		return err
	}
	return s.StorageBackend.Put(ctx, key, data)
}

func (s *stoppingBackend) PutIfAbsent(ctx context.Context, key string, data []byte) (bool, error) {
	if err := s.step(); err != nil {
		return false, err
	}
	return s.StorageBackend.PutIfAbsent(ctx, key, data)
}

func (s *stoppingBackend) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if err := s.step(); err != nil {
		return false, err
	}
	return s.StorageBackend.CompareAndDelete(ctx, key, expected)
}

func (s *stoppingBackend) Delete(ctx context.Context, key string) error {
	if err := s.step(); err != nil {
		return err
	}
	if key == s.rootKey {
		s.armed = true
	}
	return s.StorageBackend.Delete(ctx, key)
}

func (s *stoppingBackend) List(ctx context.Context, prefix string) ([]string, error) {
	if err := s.step(); err != nil {
		return nil, err
	}
	return s.StorageBackend.List(ctx, prefix)
}

// TestVolumeKeyRecord_RollbackStoppedAtAnyStep stops the rollback of a failed
// initialization after each of its steps from the deletion of the root key on,
// and the initialization after the restart after each of its first steps too.
// The next start initializes the barrier and unlocks every pool.
func TestVolumeKeyRecord_RollbackStoppedAtAnyStep(t *testing.T) {
	ctx := context.Background()
	pools := []string{"bulk", "fast"}
	// start returns the node's barrier over backend after a start, and what its
	// pools record.
	start := func(t *testing.T, backend StorageBackend, cfg BarrierConfig, dist *captureDistributor) (*StorageBarrier, *recorder) {
		t.Helper()
		strategy, err := NewShamirStrategy(2, 3)
		if err != nil {
			t.Fatal(err)
		}
		b, err := NewStorageBarrier(testLogger(), backend, cfg, strategy)
		if err != nil {
			t.Fatal(err)
		}
		b.SetCeremonyDistributor(dist)
		b.SetHolderVerifier(newTestVerifier())
		rec := &recorder{}
		vl := NewVolumeLifecycle(b, "node-1", testLogger())
		for _, pool := range pools {
			if err := vl.Track(pool, &fakeLockable{name: pool, rec: rec}); err != nil {
				t.Fatalf("Track(%q): %v", pool, err)
			}
		}
		return b, rec
	}
	// rollBack runs the failed initialization over store and reports whether
	// the rollback came to its end, and the records it left.
	rollBack := func(t *testing.T, store StorageBackend, cfg BarrierConfig, dist *captureDistributor, left int) (ended bool, records int) {
		t.Helper()
		dying := &stoppingBackend{StorageBackend: store, rootKey: cfg.RootKeyPath, left: left}
		b, rec := start(t, dying, cfg, dist)
		dist.mu.Lock()
		dist.failNext = errHolderOffline
		dist.mu.Unlock()
		if _, err := b.InitializeShamir(ctx, ""); !errors.Is(err, errHolderOffline) {
			t.Fatalf("InitializeShamir with a failing distributor = %v, want %v", err, errHolderOffline)
		}
		if got := rec.all(); !slices.Contains(got, "unlock:bulk") || !slices.Contains(got, "unlock:fast") {
			t.Fatalf("events of the failed initialization = %v, want both pools unlocked", got)
		}
		if !dying.armed {
			t.Fatal("the rollback did not delete the root key")
		}
		paths, err := store.List(ctx, cfg.RootKeyPath+volumeKeyRecordSuffix)
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		return !dying.stopped, len(paths)
	}
	// requireUsable starts the node over store once more: it initializes and
	// unlocks both pools.
	requireUsable := func(t *testing.T, store StorageBackend, cfg BarrierConfig, dist *captureDistributor) {
		t.Helper()
		b, rec := start(t, store, cfg, dist)
		if _, err := b.InitializeShamir(ctx, ""); err != nil {
			t.Fatalf("InitializeShamir after the restart: %v", err)
		}
		if got := rec.all(); !slices.Equal(got, []string{"unlock:bulk", "unlock:fast"}) {
			t.Fatalf("events after the restart = %v, want both pools unlocked", got)
		}
	}

	left, most := 0, 0
	for ended := false; !ended; left++ {
		t.Run("rollback stops after step "+strconv.Itoa(left), func(t *testing.T) {
			b, store, dist := newUninitializedShamirBarrier(t, 2, 3)
			var records int
			ended, records = rollBack(t, store, b.config, dist, left)
			most = max(most, records)
			requireUsable(t, store, b.config, dist)
		})
		if t.Failed() {
			return
		}
	}
	if most != len(pools) {
		t.Fatalf("no stop left every record behind: most = %d, want %d", most, len(pools))
	}

	// The two lists, and the deletion of one record or marker after the other.
	for left := range 2 + 2*len(pools) {
		t.Run("next initialization stops after step "+strconv.Itoa(left), func(t *testing.T) {
			b, store, dist := newUninitializedShamirBarrier(t, 2, 3)
			if _, records := rollBack(t, store, b.config, dist, 0); records != len(pools) {
				t.Fatalf("records left behind: %d, want %d", records, len(pools))
			}
			dying := &stoppingBackend{StorageBackend: store, left: left, armed: true}
			again, _ := start(t, dying, b.config, dist)
			if _, err := again.InitializeShamir(ctx, ""); !errors.Is(err, errStorageInject) {
				t.Fatalf("InitializeShamir over a store that stops = %v, want %v", err, errStorageInject)
			}
			requireUsable(t, store, b.config, dist)
		})
	}
}

// TestVolumeKeyRecord_LostInitializationRaceKeepsTheRecords: an initializer
// that finds another one's root key only once it is about to clear leftover
// records deletes none of them.
func TestVolumeKeyRecord_LostInitializationRaceKeepsTheRecords(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	backend := NewMemoryBackend()
	winner := newVolumeKeyRecordBarrier(t, backend)
	initBarrier(t, winner)
	want := mustVolumeKey(t, winner, "node-1", "fast")
	before := volumeKeyRecords(t, backend)

	loser := newVolumeKeyRecordBarrier(t, backend)
	// Past the look for a root key that Initialize starts with.
	strategy, err := loser.bestStrategy()
	if err != nil {
		t.Fatalf("bestStrategy: %v", err)
	}
	if err := loser.initializeWithStrategy(ctx, strategy, Credentials{}); !errors.Is(err, ErrAlreadyInitialized) {
		t.Fatalf("initializeWithStrategy = %v, want ErrAlreadyInitialized", err)
	}
	if after := volumeKeyRecords(t, backend); len(before) != 1 || !slices.Equal(after, before) {
		t.Fatalf("records = %v, want %v", after, before)
	}
	if mustVolumeKey(t, winner, "node-1", "fast") != want {
		t.Fatal("the volume key changed")
	}
}

// TestVolumeKeyRecord_DeletedWithTheRootKey: deleting the root key deletes the
// records sealed under it, so that the next root key at the same path starts
// with none, and leaves the records of a root key beside it alone.
func TestVolumeKeyRecord_DeletedWithTheRootKey(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	backend := newFailingBackend()
	b := newVolumeKeyRecordBarrier(t, backend)
	initBarrier(t, b)
	mustVolumeKey(t, b, "node-1", "fast")
	mustVolumeKey(t, b, "node-1", "bulk")
	const neighbour = volumeKeyRecordTestRoot + ".staging" + volumeKeyRecordSuffix + "0"
	if err := backend.Put(ctx, neighbour, []byte("x")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	backend.listErr = errStorageInject
	if err := b.DeleteRootKey(ctx); !errors.Is(err, errStorageInject) {
		t.Fatalf("DeleteRootKey with a failing list = %v, want the storage fault", err)
	}
	backend.listErr = nil
	if err := b.DeleteRootKey(ctx); err != nil {
		t.Fatalf("DeleteRootKey: %v", err)
	}
	if got := volumeKeyRecords(t, backend); len(got) != 0 {
		t.Fatalf("records after DeleteRootKey: %v", got)
	}
	if kept, err := backend.Exists(ctx, neighbour); err != nil || !kept {
		t.Fatalf("the neighbour's record: exists = %v, %v", kept, err)
	}

	// A new root key at the same path: its first unlock writes a new record.
	next := newVolumeKeyRecordBarrier(t, backend)
	if err := backend.Delete(ctx, next.metadataPath()); err != nil {
		t.Fatalf("Delete metadata: %v", err)
	}
	initBarrier(t, next)
	mustVolumeKey(t, next, "node-1", "fast")
}

// TestVolumeKeyRecord_DeleteRootKeyOnDisk: over the storage a node keeps its
// root key in, a Pebble store on disk behind the StorageAdapter, DeleteRootKey
// finds and removes the records beside its own root key and leaves the record
// of a neighbouring root key, which still gives the same volume key.
func TestVolumeKeyRecord_DeleteRootKeyOnDisk(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	store, err := pebble.New(&pebble.Config{DataDir: t.TempDir(), SyncWrites: true})
	if err != nil {
		t.Fatalf("pebble.New: %v", err)
	}
	backend := NewStorageAdapter(store)
	t.Cleanup(func() { _ = store.Close() })

	b := newVolumeKeyRecordBarrier(t, backend)
	initBarrier(t, b)
	// The neighbour's path starts with the whole path of the other root key.
	neighbour, err := NewStorageBarrier(testLogger(), backend,
		BarrierConfig{RootKeyPath: volumeKeyRecordTestRoot + ".staging"}, testSoftwareStrategy(t))
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	initBarrier(t, neighbour)

	mustVolumeKey(t, b, "node-1", "fast")
	mustVolumeKey(t, b, "node-1", "bulk")
	kept := mustVolumeKey(t, neighbour, "node-1", "fast")
	neighbourRecords := func() []string {
		t.Helper()
		paths, err := backend.List(ctx, neighbour.config.RootKeyPath+volumeKeyRecordSuffix)
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		return paths
	}
	if own, other := volumeKeyRecords(t, backend), neighbourRecords(); len(own) != 2 || len(other) != 1 {
		t.Fatalf("records before the deletion: own %v, neighbour %v, want two and one", own, other)
	}

	if err := b.DeleteRootKey(ctx); err != nil {
		t.Fatalf("DeleteRootKey: %v", err)
	}
	if own, other := volumeKeyRecords(t, backend), neighbourRecords(); len(own) != 0 || len(other) != 1 {
		t.Fatalf("records after the deletion: own %v, neighbour %v, want none and one", own, other)
	}
	if mustVolumeKey(t, neighbour, "node-1", "fast") != kept {
		t.Fatal("the neighbour's volume key changed")
	}
}

// TestVolumeKeyRecord_DeleteRootKeyKeepsARootKeyUnderThePrefix: another barrier
// of the same store may have its root key at a path that starts like a record
// of this one. DeleteRootKey keeps all it stored: after a restart it unseals
// and derives the same volume key.
func TestVolumeKeyRecord_DeleteRootKeyKeepsARootKeyUnderThePrefix(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	for name, tail := range map[string]string{
		"a word":               volumeKeyRecordSuffix + "archive",
		"a digest cut short":   volumeKeyRecordSuffix + strings.Repeat("0a", 31),
		"more than a digest":   volumeKeyRecordSuffix + strings.Repeat("0a", 33),
		"upper case hex":       volumeKeyRecordSuffix + strings.Repeat("0A", 32),
		"a digest and a child": volumeKeyRecordSuffix + strings.Repeat("0a", 32) + "/root",
		"a word like a marker": volumeKeyRecordMarkerSuffix + "archive",
	} {
		t.Run(name, func(t *testing.T) {
			backend := NewMemoryBackend()
			b := newVolumeKeyRecordBarrier(t, backend)
			initBarrier(t, b)
			mustVolumeKey(t, b, "node-1", "fast")

			cfg := BarrierConfig{RootKeyPath: volumeKeyRecordTestRoot + tail}
			neighbour, err := NewStorageBarrier(testLogger(), backend, cfg, testSoftwareStrategy(t))
			if err != nil {
				t.Fatalf("NewStorageBarrier: %v", err)
			}
			creds := initBarrier(t, neighbour)
			want := mustVolumeKey(t, neighbour, "node-1", "fast")
			before, err := backend.List(ctx, cfg.RootKeyPath)
			if err != nil {
				t.Fatalf("List: %v", err)
			}

			if err := b.DeleteRootKey(ctx); err != nil {
				t.Fatalf("DeleteRootKey: %v", err)
			}
			left, err := backend.List(ctx, volumeKeyRecordTestRoot+".volume-key")
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			slices.Sort(before)
			slices.Sort(left)
			if !slices.Equal(left, before) {
				t.Fatalf("keys after the deletion: %v, want those of the neighbour: %v", left, before)
			}

			restarted, err := NewStorageBarrier(testLogger(), backend, cfg, testSoftwareStrategy(t))
			if err != nil {
				t.Fatalf("NewStorageBarrier: %v", err)
			}
			if err := restarted.Unseal(ctx, creds); err != nil {
				t.Fatalf("Unseal the neighbour: %v", err)
			}
			if mustVolumeKey(t, restarted, "node-1", "fast") != want {
				t.Fatal("the neighbour's volume key changed")
			}
		})
	}
}
