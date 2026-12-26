// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package file_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/encfs"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
)

// errReadFault is the fault a test injects into a file open.
var errReadFault = errors.New("injected read fault")

const (
	presentKey   = "customer/0001/ssn"
	presentValue = "plaintext-value-ssn-078-05-1120"
	absentKey    = "customer/9999/absent"
)

// openHook runs its function on the first file open after it is armed, once
// the encrypting file system has already let the open through. armAfter's
// function runs once that open has succeeded instead.
type openHook struct {
	fn    atomic.Pointer[func() error]
	after atomic.Pointer[func() error]
}

func (h *openHook) arm(fn func() error) { h.fn.Store(&fn) }

func (h *openHook) armAfter(fn func() error) { h.after.Store(&fn) }

func (h *openHook) fired() bool { return h.fn.Load() == nil && h.after.Load() == nil }

// hookedFS is the base file system under encfs; its opens pass through an
// openHook.
type hookedFS struct {
	filesys.FS
	hook *openHook
}

func (fs hookedFS) Open(name string) (filesys.File, error) {
	if fn := fs.hook.fn.Swap(nil); fn != nil {
		if err := (*fn)(); err != nil {
			return nil, err
		}
	}
	f, err := fs.FS.Open(name)
	if err != nil {
		return nil, err
	}
	if fn := fs.hook.after.Swap(nil); fn != nil {
		if err := (*fn)(); err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	return f, nil
}

// hookedEncryptor encrypts through the barrier over a hooked base.
type hookedEncryptor struct {
	barrier *seal.StorageBarrier
	hook    *openHook
}

func (h hookedEncryptor) Enabled() bool { return true }

func (h hookedEncryptor) Wrap(base filesys.FS) filesys.FS {
	return encfs.New(hookedFS{FS: base, hook: h.hook}, h.barrier)
}

// newHookedStore writes the test records to a new encrypted store, then opens
// it again through a hook, so that its record-name key is not read yet.
func newHookedStore(t *testing.T) (*file.Engine, *seal.StorageBarrier, *openHook, string) {
	t.Helper()
	b, _ := newUnsealedBarrier(t)
	dir := filepath.Join(t.TempDir(), "store")
	w := openEncrypted(t, dir, b)
	writeEncRecords(t, w)
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	hook := &openHook{}
	e, err := file.New(dir, file.WithEncryptor(hookedEncryptor{barrier: b, hook: hook}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = e.Close() })
	return e, b, hook, dir
}

// storeRead is one way to read a store; it returns only the read's error.
type storeRead struct {
	name string
	run  func(e *file.Engine) error
}

func storeReads() []storeRead {
	get := func(key string) func(*file.Engine) error {
		return func(e *file.Engine) error {
			v, err := e.Get([]byte(key))
			if err != nil && v != nil {
				return errors.New("a failed Get returned a value")
			}
			return err
		}
	}
	exists := func(key string) func(*file.Engine) error {
		return func(e *file.Engine) error {
			ok, err := e.Exists([]byte(key))
			if err != nil && ok {
				return errors.New("a failed Exists reported the key present")
			}
			return err
		}
	}
	return []storeRead{
		{"Get", get(presentKey)},
		{"Get absent", get(absentKey)},
		{"Exists", exists(presentKey)},
		{"Exists absent", exists(absentKey)},
		{"List", func(e *file.Engine) error {
			keys, err := e.List([]byte("customer/"))
			if err != nil && keys != nil {
				return errors.New("a failed List returned keys")
			}
			return err
		}},
		{"NewIterator", func(e *file.Engine) error {
			it := e.NewIterator(nil)
			defer func() { _ = it.Close() }()
			it.SeekToFirst()
			if it.Error() != nil && it.Valid() {
				return errors.New("a failed iterator stands on a record")
			}
			return it.Error()
		}},
		{"Snapshot", func(e *file.Engine) error {
			snap, err := e.Snapshot()
			if err != nil {
				return err
			}
			return snap.Close()
		}},
	}
}

// assertSealed checks that err is the store's *SealedError wrapping cause.
func assertSealed(t *testing.T, op string, err, cause error) {
	t.Helper()
	var sealed *file.SealedError
	if !errors.As(err, &sealed) {
		t.Errorf("%s = %v; want a *file.SealedError", op, err)
		return
	}
	if !errors.Is(sealed, cause) {
		t.Errorf("%s = %v; want it to wrap %v", op, err, cause)
	}
	if msg := err.Error(); !strings.Contains(msg, "at-rest barrier sealed") || !strings.Contains(msg, cause.Error()) {
		t.Errorf("%s message = %q; want it to name the sealed barrier and %q", op, msg, cause)
	}
}

// assertSnapshotRefuses checks that snap answers nothing and reports cause.
func assertSnapshotRefuses(t *testing.T, snap storage.Snapshot, cause error) {
	t.Helper()
	for _, key := range []string{presentKey, absentKey} {
		v, err := snap.Get([]byte(key))
		assertSealed(t, "snapshot Get "+key, err, cause)
		var se *storage.SnapshotError
		if !errors.As(err, &se) || se.Op != "get" {
			t.Errorf("snapshot Get %s = %v; want a *storage.SnapshotError of op get", key, err)
		}
		if v != nil {
			t.Errorf("snapshot Get %s returned %q under a seal", key, v)
		}
	}
	it := snap.NewIterator(nil)
	defer func() { _ = it.Close() }()
	it.SeekToFirst()
	if it.Valid() {
		t.Errorf("snapshot iterator stands on %q under a seal", it.Key())
	}
	assertSealed(t, "snapshot NewIterator", it.Error(), cause)
}

// assertAnswers checks that e and snap serve the test records.
func assertAnswers(t *testing.T, e *file.Engine, snap storage.Snapshot) {
	t.Helper()
	for _, r := range storeReads() {
		if err := r.run(e); err != nil {
			t.Errorf("%s = %v; want no error", r.name, err)
		}
	}
	assertValue(t, e, presentKey, presentValue)
	if v, err := e.Get([]byte(absentKey)); err != nil || v != nil {
		t.Errorf("Get absent = %q, %v; want nil, nil", v, err)
	}
	for key, want := range map[string]bool{presentKey: true, absentKey: false} {
		if ok, err := e.Exists([]byte(key)); err != nil || ok != want {
			t.Errorf("Exists %s = %v, %v; want %v", key, ok, err, want)
		}
	}
	want := len(encRecords) + 1 // and the batched record
	if keys, err := e.List([]byte("customer/")); err != nil || len(keys) != want {
		t.Errorf("List = %d keys, %v; want %d", len(keys), err, want)
	}
	if v, err := snap.Get([]byte(presentKey)); err != nil || string(v) != presentValue {
		t.Errorf("snapshot Get = %q, %v; want %q", v, err, presentValue)
	}
	if v, err := snap.Get([]byte(absentKey)); err != nil || v != nil {
		t.Errorf("snapshot Get absent = %q, %v; want nil, nil", v, err)
	}
	it := snap.NewIterator(nil)
	defer func() { _ = it.Close() }()
	n := 0
	for it.SeekToFirst(); it.Valid(); it.Next() {
		n++
	}
	if err := it.Error(); err != nil || n != want {
		t.Errorf("snapshot iterator = %d records, %v; want %d", n, err, want)
	}
}

func takeSnapshot(t *testing.T, e *file.Engine) storage.Snapshot {
	t.Helper()
	snap, err := e.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	t.Cleanup(func() { _ = snap.Close() })
	return snap
}

func TestSealedReads_EveryReadRefusesAfterASeal(t *testing.T) {
	e, b, _, _ := newHookedStore(t)
	snap := takeSnapshot(t, e)
	assertAnswers(t, e, snap)
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	for _, r := range storeReads() {
		assertSealed(t, r.name, r.run(e), seal.ErrSealed)
	}
	assertSnapshotRefuses(t, snap, seal.ErrSealed)
}

func TestSealedReads_EveryReadRefusesWhileTheGateIsClosed(t *testing.T) {
	e, b, _, _ := newHookedStore(t)
	snap := takeSnapshot(t, e)

	b.Quiesce().Close()
	if b.IsSealed() {
		t.Fatal("closing the quiesce gate sealed the barrier")
	}
	for _, r := range storeReads() {
		assertSealed(t, r.name, r.run(e), quiesce.ErrSealing)
	}
	assertSnapshotRefuses(t, snap, quiesce.ErrSealing)

	b.Quiesce().Reopen()
	assertAnswers(t, e, snap)
}

// A seal can fall after a read's first check and before it decrypts. Get and
// Exists meet it at the record-name key, which a fresh store has not read;
// the scans meet it at their first record.
func TestSealedReads_ASealDuringTheReadIsTyped(t *testing.T) {
	for _, r := range storeReads() {
		t.Run(r.name, func(t *testing.T) {
			e, b, hook, _ := newHookedStore(t)
			hook.arm(b.Seal)
			err := r.run(e)
			if !hook.fired() {
				t.Fatal("the read opened no file")
			}
			assertSealed(t, r.name, err, seal.ErrSealed)
		})
	}
}

func TestSealedReads_ASealDuringTheRecordReadOfGetIsTyped(t *testing.T) {
	e, b, hook, _ := newHookedStore(t)
	assertValue(t, e, presentKey, presentValue) // reads the record-name key
	hook.arm(b.Seal)
	_, err := e.Get([]byte(presentKey))
	if !hook.fired() {
		t.Fatal("Get opened no file")
	}
	assertSealed(t, "Get", err, seal.ErrSealed)
}

func TestSealedReads_AFaultUnderAnUnsealedBarrierIsUnchanged(t *testing.T) {
	for _, r := range storeReads() {
		t.Run(r.name, func(t *testing.T) {
			e, _, hook, _ := newHookedStore(t)
			hook.arm(func() error { return errReadFault })
			err := r.run(e)
			var sealed *file.SealedError
			if !errors.Is(err, errReadFault) || errors.As(err, &sealed) {
				t.Fatalf("%s = %v; want the injected fault, not a *file.SealedError", r.name, err)
			}
			if err := r.run(e); err != nil {
				t.Fatalf("%s after the fault = %v; want no error", r.name, err)
			}
		})
	}
}

// A regular file takes the place of the store's directory once the read has
// opened its first file, so every shard the read still has to reach fails with
// ENOTDIR, a fault no permission bit grants, so it holds as root. The scans
// have listed the shards by then and meet it in their walk.
func TestSealedReads_AnUnreadableShardIsNotASeal(t *testing.T) {
	for _, r := range storeReads() {
		t.Run(r.name, func(t *testing.T) {
			e, _, hook, dir := newHookedStore(t)
			hook.armAfter(func() error {
				if err := os.Rename(dir, dir+".moved"); err != nil {
					return err
				}
				return os.WriteFile(dir, nil, 0o600)
			})
			run := r.run
			if r.name == "NewIterator" {
				// The iterator keeps the record it read before the fault, so
				// only its error is checked here.
				run = func(e *file.Engine) error {
					it := e.NewIterator(nil)
					defer func() { _ = it.Close() }()
					return it.Error()
				}
			}
			err := run(e)
			if !hook.fired() {
				t.Fatal("the read opened no file")
			}
			var sealed *file.SealedError
			if !errors.Is(err, syscall.ENOTDIR) || errors.As(err, &sealed) {
				t.Fatalf("%s = %v; want ENOTDIR, not a *file.SealedError", r.name, err)
			}
			var pe *os.PathError
			if !errors.As(err, &pe) || !strings.HasPrefix(pe.Path, dir+string(filepath.Separator)) {
				t.Fatalf("%s = %v; want the fault of a path in a shard of %s", r.name, err, dir)
			}
		})
	}
}

func TestSealedReads_APlaintextStoreIgnoresASeal(t *testing.T) {
	b, _ := newUnsealedBarrier(t)
	e, err := file.New(filepath.Join(t.TempDir(), "store"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = e.Close() })
	writeEncRecords(t, e)
	snap := takeSnapshot(t, e)
	assertAnswers(t, e, snap)
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	assertAnswers(t, e, snap)
}
