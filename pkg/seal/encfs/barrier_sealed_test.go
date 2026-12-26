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

package encfs_test

import (
	"errors"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/encfs"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

var errKEKSealed = errors.New("sealableKEK: sealed")

// sealableKEK is a KEK that reports its state the way go-qrdb's
// StorageBarrier and go-quicraft's EpochBarrier do, and refuses to wrap or
// unwrap a DEK while sealed, as they do.
type sealableKEK struct {
	fakeKEK
	sealedState atomic.Bool
}

func (k *sealableKEK) IsSealed() bool { return k.sealedState.Load() }

func (k *sealableKEK) Encrypt(plaintext []byte) ([]byte, error) {
	if k.IsSealed() {
		return nil, errKEKSealed
	}
	return k.fakeKEK.Encrypt(plaintext)
}

func (k *sealableKEK) Decrypt(ciphertext []byte) ([]byte, error) {
	if k.IsSealed() {
		return nil, errKEKSealed
	}
	return k.fakeKEK.Decrypt(ciphertext)
}

func TestFS_BarrierSealedReportsTheBarrierState(t *testing.T) {
	kek := &sealableKEK{}
	fs := encfs.New(pebblestore.FromVFS(vfs.NewMem()), kek).(interface{ BarrierSealed() bool })
	if fs.BarrierSealed() {
		t.Fatal("BarrierSealed() = true under an unsealed barrier")
	}
	kek.sealedState.Store(true)
	if !fs.BarrierSealed() {
		t.Fatal("BarrierSealed() = false under a sealed barrier")
	}
}

func TestFS_BarrierSealedIsTrueWhenTheBarrierCannotSay(t *testing.T) {
	fs := encfs.New(pebblestore.FromVFS(vfs.NewMem()), fakeKEK{}).(interface{ BarrierSealed() bool })
	if !fs.BarrierSealed() {
		t.Fatal("BarrierSealed() = false for a barrier with no IsSealed; an unreadable state must fail closed")
	}
}

// TestFS_SealedBarrierRefusesCreate pins the mechanism behind the store-level
// refusal below: every new file, a WAL included, needs the barrier to wrap
// its DEK.
func TestFS_SealedBarrierRefusesCreate(t *testing.T) {
	kek := &sealableKEK{}
	kek.sealedState.Store(true)
	fs := encfs.New(pebblestore.FromVFS(vfs.NewMem()), kek)
	var sealed *encfs.SealedError
	if _, err := fs.Create("000002.log"); !errors.As(err, &sealed) {
		t.Fatalf("Create under a sealed barrier = %v; want *encfs.SealedError", err)
	}
}

// TestPebbleStorage_SealedBarrierRefusesInsteadOfPanicking drives a store on
// encfs across a seal. Every flush rotates the WAL, and Pebble panics when it
// cannot create the next one, so without the refusal each call below that
// reaches Pebble while sealed ends the test binary.
func TestPebbleStorage_SealedBarrierRefusesInsteadOfPanicking(t *testing.T) {
	kek := &sealableKEK{}
	cfg := pebblestore.TestConfig("db")
	cfg.FS = pebblestore.WrapVFS(vfs.NewMem(), func(base filesys.FS) filesys.FS { return encfs.New(base, kek) })
	store, err := pebblestore.New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()
	if err := store.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}

	kek.sealedState.Store(true)
	var sealed *pebblestore.SealedError
	if err := store.Flush(); !errors.As(err, &sealed) || !errors.Is(err, pebblestore.ErrBarrierSealed) {
		t.Fatalf("Flush under a sealed barrier = %v; want a *SealedError", err)
	}
	if err := store.Set([]byte("k2"), []byte("v")); !errors.As(err, &sealed) {
		t.Fatalf("Set under a sealed barrier = %v; want a *SealedError", err)
	}
	if err := store.Delete([]byte("k")); !errors.As(err, &sealed) {
		t.Fatalf("Delete under a sealed barrier = %v; want a *SealedError", err)
	}
	b := store.Batch()
	if err := b.Set([]byte("k3"), []byte("v")); err != nil {
		t.Fatalf("Batch.Set: %v", err)
	}
	if err := b.Commit(); !errors.As(err, &sealed) {
		t.Fatalf("Batch.Commit under a sealed barrier = %v; want a *SealedError", err)
	}
	if err := store.Compact(nil, nil); !errors.As(err, &sealed) {
		t.Fatalf("Compact under a sealed barrier = %v; want a *SealedError", err)
	}

	kek.sealedState.Store(false)
	if err := store.Set([]byte("k2"), []byte("v2")); err != nil {
		t.Fatalf("Set after unseal: %v", err)
	}
	if err := store.Flush(); err != nil {
		t.Fatalf("Flush after unseal: %v", err)
	}
	got, err := store.Get([]byte("k2"))
	if err != nil || string(got) != "v2" {
		t.Fatalf("Get after unseal = %q, %v; want v2", got, err)
	}
}
