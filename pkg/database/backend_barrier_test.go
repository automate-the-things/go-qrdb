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

package database

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// xorBarrier is a trivial BarrierEncryptor for testing. It XORs every
// byte with a fixed mask, making encryption reversible and deterministic.
type xorBarrier struct {
	mask   byte
	sealed bool
}

func (x *xorBarrier) Encrypt(_, plaintext []byte) ([]byte, error) {
	out := make([]byte, len(plaintext))
	for i, b := range plaintext {
		out[i] = b ^ x.mask
	}
	return out, nil
}

func (x *xorBarrier) Decrypt(_, ciphertext []byte) ([]byte, error) {
	out := make([]byte, len(ciphertext))
	for i, b := range ciphertext {
		out[i] = b ^ x.mask
	}
	return out, nil
}

func (x *xorBarrier) IsSealed() bool {
	return x.sealed
}

// failBarrier is a BarrierEncryptor that always returns errors on
// Encrypt and Decrypt, for testing error paths.
type failBarrier struct {
	sealed bool
}

func (f *failBarrier) Encrypt(_, _ []byte) ([]byte, error) {
	return nil, errors.New("encrypt failed")
}

func (f *failBarrier) Decrypt(_, _ []byte) ([]byte, error) {
	return nil, errors.New("decrypt failed")
}

func (f *failBarrier) IsSealed() bool {
	return f.sealed
}

// newBarrierTestBackend creates a BarrierBackend backed by in-memory storage
// and the given barrier for use in tests.
func newBarrierTestBackend(t *testing.T, barrier *xorBarrier) *BarrierBackend {
	t.Helper()
	store := memory.NewStorage()
	t.Cleanup(func() { _ = store.Close() })
	inner := NewStandaloneBackend(store)
	return NewBarrierBackend(inner, barrier)
}

// reclaimSpyStore is an in-memory store that is also a storage.Reclaimer. It
// records each reclaim and the start and end of each write; a write signals
// putStarted and then holds until release is closed.
type reclaimSpyStore struct {
	*memory.MemoryStorage
	mu         sync.Mutex
	events     []string
	putStarted chan struct{}
	startOnce  sync.Once
	release    chan struct{}
	reclaimed  chan struct{}
	reclaimOne sync.Once
}

func newReclaimSpyStore() *reclaimSpyStore {
	release := make(chan struct{})
	close(release)
	return &reclaimSpyStore{
		MemoryStorage: memory.NewStorage(),
		putStarted:    make(chan struct{}),
		release:       release,
		reclaimed:     make(chan struct{}),
	}
}

func (s *reclaimSpyStore) record(event string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, event)
}

func (s *reclaimSpyStore) recorded() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.events)
}

func (s *reclaimSpyStore) Set(key, value []byte) error {
	s.record("put-start")
	s.startOnce.Do(func() { close(s.putStarted) })
	<-s.release
	err := s.MemoryStorage.Set(key, value)
	s.record("put-end")
	return err
}

func (s *reclaimSpyStore) Reclaim() error {
	s.record("reclaim")
	s.reclaimOne.Do(func() { close(s.reclaimed) })
	return nil
}

// TestBarrierBackend_ReclaimForwardsToTheWrappedEngine: a drop reclaims a
// barrier-wrapped database through the engine it wraps, not a second one; a
// wrapped engine with nothing to reclaim reports success.
func TestBarrierBackend_ReclaimForwardsToTheWrappedEngine(t *testing.T) {
	spy := newReclaimSpyStore()
	t.Cleanup(func() { _ = spy.Close() })
	b := NewBarrierBackend(NewStandaloneBackend(spy), &xorBarrier{mask: 0x5a})
	if err := b.Reclaim(); err != nil {
		t.Fatalf("Reclaim: %v", err)
	}
	if got := spy.recorded(); !slices.Equal(got, []string{"reclaim"}) {
		t.Fatalf("events = %v, want one reclaim", got)
	}

	plain := newBarrierTestBackend(t, &xorBarrier{mask: 0x5a})
	if err := plain.Reclaim(); err != nil {
		t.Fatalf("Reclaim over a store with nothing to reclaim: %v", err)
	}
}

// TestBarrierBackend_ReclaimWaitsForAnInFlightWrite: a write admitted through
// the wrapper finishes before the reclaim runs, because the reclaim takes the
// wrapped engine's write lock.
func TestBarrierBackend_ReclaimWaitsForAnInFlightWrite(t *testing.T) {
	spy := newReclaimSpyStore()
	spy.release = make(chan struct{})
	t.Cleanup(func() { _ = spy.Close() })
	b := NewBarrierBackend(NewStandaloneBackend(spy), &xorBarrier{mask: 0x5a})

	putErr := make(chan error, 1)
	go func() { putErr <- b.Put(context.Background(), []byte("k"), []byte("v")) }()
	<-spy.putStarted

	reclaimStarted := make(chan struct{})
	reclaimErr := make(chan error, 1)
	go func() {
		close(reclaimStarted)
		reclaimErr <- b.Reclaim()
	}()
	<-reclaimStarted

	// The writer is still held. Wait until the reclaim goroutine is parked
	// on the backend's write lock; if it reaches the engine instead, the
	// lock did not hold it back.
	for !reclaimBlockedOnWriteLock() {
		select {
		case <-spy.reclaimed:
			t.Fatalf("reclaim reached the engine while a write was in flight: events = %v", spy.recorded())
		default:
		}
		runtime.Gosched()
	}
	if got := spy.recorded(); slices.Contains(got, "reclaim") {
		t.Fatalf("reclaim ran while a write was in flight: events = %v", got)
	}

	close(spy.release)

	if err := <-putErr; err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := <-reclaimErr; err != nil {
		t.Fatalf("Reclaim: %v", err)
	}
	want := []string{"put-start", "put-end", "reclaim"}
	if got := spy.recorded(); !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

// reclaimBlockedOnWriteLock reports whether a goroutine is parked acquiring
// a mutex inside StandaloneBackend.Reclaim.
func reclaimBlockedOnWriteLock() bool {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	for g := range strings.SplitSeq(string(buf), "\n\n") {
		if strings.Contains(g, "(*StandaloneBackend).Reclaim(") &&
			strings.Contains(g, "sync.(*Mutex).Lock") {
			return true
		}
	}
	return false
}

func TestBarrierBackend_PutGet(t *testing.T) {
	barrier := &xorBarrier{mask: 0xAA}
	b := newBarrierTestBackend(t, barrier)
	ctx := context.Background()

	key := []byte("mykey")
	value := []byte("hello world")

	if err := b.Put(ctx, key, value); err != nil {
		t.Fatalf("Put: unexpected error: %v", err)
	}

	got, err := b.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get: unexpected error: %v", err)
	}
	if !bytes.Equal(got, value) {
		t.Errorf("Get: got %q, want %q", got, value)
	}
}

func TestBarrierBackend_PutGet_VerifyEncryption(t *testing.T) {
	barrier := &xorBarrier{mask: 0xAA}
	store := memory.NewStorage()
	t.Cleanup(func() { _ = store.Close() })
	inner := NewStandaloneBackend(store)
	b := NewBarrierBackend(inner, barrier)
	ctx := context.Background()

	key := []byte("secret")
	value := []byte("plaintext data")

	if err := b.Put(ctx, key, value); err != nil {
		t.Fatalf("Put: unexpected error: %v", err)
	}

	// Read raw from inner backend -- should be encrypted (XOR'd), not plaintext.
	raw, err := inner.Get(ctx, key)
	if err != nil {
		t.Fatalf("inner.Get: unexpected error: %v", err)
	}
	if bytes.Equal(raw, value) {
		t.Error("inner storage contains plaintext; expected encrypted data")
	}

	// Read through barrier -- should be plaintext.
	got, err := b.Get(ctx, key)
	if err != nil {
		t.Fatalf("barrier.Get: unexpected error: %v", err)
	}
	if !bytes.Equal(got, value) {
		t.Errorf("barrier.Get: got %q, want %q", got, value)
	}
}

// TestBarrierBackend_SealValueOpensOnlyUnderTheBarrier: SealValue and
// OpenValue apply the barrier's value encryption, refuse while the barrier
// is sealed, and Hold takes the quiesce lease a closed gate refuses.
func TestBarrierBackend_SealValueOpensOnlyUnderTheBarrier(t *testing.T) {
	barrier := &xorBarrier{mask: 0x5A}
	b := NewBarrierBackend(newTestBackend(t), barrier)
	plain := []byte("log entry")
	ct, err := b.SealValue(plain)
	if err != nil {
		t.Fatalf("SealValue: %v", err)
	}
	if bytes.Equal(ct, plain) {
		t.Fatal("SealValue returned the plaintext")
	}
	if got, err := b.OpenValue(ct); err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("OpenValue = %q, %v; want %q", got, err, plain)
	}
	release, err := b.Hold()
	if err != nil {
		t.Fatalf("Hold without a gate: %v", err)
	}
	release()

	barrier.sealed = true
	var sealed *SealedError
	if _, err := b.SealValue(plain); !errors.As(err, &sealed) {
		t.Fatalf("SealValue while sealed = %v; want *SealedError", err)
	}
	if _, err := b.OpenValue(ct); !errors.As(err, &sealed) {
		t.Fatalf("OpenValue while sealed = %v; want *SealedError", err)
	}

	if _, err := NewBarrierBackend(newTestBackend(t), &failBarrier{}).OpenValue(ct); err == nil || errors.As(err, &sealed) {
		t.Fatalf("OpenValue of a body that does not open = %v; want a decrypt error", err)
	}

	_, gated, gate := newGatedDatabase(t, &gateProbeBackend{StandaloneBackend: newTestBackend(t)})
	release, err = gated.Hold()
	if err != nil {
		t.Fatalf("Hold on an open gate: %v", err)
	}
	if err := gate.Drain(0); err == nil {
		t.Fatal("Drain with a Hold in flight finished; want it held")
	}
	release()
	gate.Close()
	if _, err := gated.Hold(); !errors.As(err, &sealed) {
		t.Fatalf("Hold on a closed gate = %v; want *SealedError", err)
	}
	if err := gate.Drain(-1); err != nil {
		t.Fatalf("Drain after the release = %v; want nil", err)
	}
}

func TestBarrierBackend_Get_NonExistent(t *testing.T) {
	barrier := &xorBarrier{mask: 0xAA}
	b := newBarrierTestBackend(t, barrier)
	ctx := context.Background()

	got, err := b.Get(ctx, []byte("missing"))
	if err != nil {
		t.Fatalf("Get non-existent: unexpected error: %v", err)
	}
	if got != nil {
		t.Errorf("Get non-existent: got %q, want nil", got)
	}
}

func TestBarrierBackend_Delete(t *testing.T) {
	barrier := &xorBarrier{mask: 0xAA}
	b := newBarrierTestBackend(t, barrier)
	ctx := context.Background()

	key := []byte("delme")
	if err := b.Put(ctx, key, []byte("value")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	if err := b.Delete(ctx, key); err != nil {
		t.Fatalf("Delete: unexpected error: %v", err)
	}

	got, err := b.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get after delete: %v", err)
	}
	if got != nil {
		t.Errorf("Get after delete: got %q, want nil", got)
	}
}

func TestBarrierBackend_List(t *testing.T) {
	barrier := &xorBarrier{mask: 0xAA}
	b := newBarrierTestBackend(t, barrier)
	ctx := context.Background()

	keys := []string{"prefix/a", "prefix/b", "other/c"}
	for _, k := range keys {
		if err := b.Put(ctx, []byte(k), []byte("v")); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}

	got, err := b.List(ctx, "prefix/")
	if err != nil {
		t.Fatalf("List: unexpected error: %v", err)
	}
	if len(got) != 2 {
		t.Errorf("List: got %d keys, want 2", len(got))
	}
}

func TestBarrierBackend_Range(t *testing.T) {
	barrier := &xorBarrier{mask: 0xBB}
	b := newBarrierTestBackend(t, barrier)
	ctx := context.Background()

	pairs := []struct {
		key, value string
	}{
		{"a", "alpha"},
		{"b", "bravo"},
		{"c", "charlie"},
	}
	for _, p := range pairs {
		if err := b.Put(ctx, []byte(p.key), []byte(p.value)); err != nil {
			t.Fatalf("Put %s: %v", p.key, err)
		}
	}

	kvs, err := b.Range(ctx, []byte("a"), []byte("c"), 0)
	if err != nil {
		t.Fatalf("Range: unexpected error: %v", err)
	}
	if len(kvs) != 2 {
		t.Fatalf("Range: got %d results, want 2", len(kvs))
	}
	// Values must be decrypted.
	if string(kvs[0].Value) != "alpha" {
		t.Errorf("Range[0].Value = %q, want %q", kvs[0].Value, "alpha")
	}
	if string(kvs[1].Value) != "bravo" {
		t.Errorf("Range[1].Value = %q, want %q", kvs[1].Value, "bravo")
	}
}

func TestBarrierBackend_Batch_PutAndDelete(t *testing.T) {
	barrier := &xorBarrier{mask: 0xCC}
	b := newBarrierTestBackend(t, barrier)
	ctx := context.Background()

	// Seed a key to delete.
	if err := b.Put(ctx, []byte("del"), []byte("gone")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	ops := []BatchOp{
		{Op: BatchOpPut, Key: []byte("batch1"), Value: []byte("val1")},
		{Op: BatchOpPut, Key: []byte("batch2"), Value: []byte("val2")},
		{Op: BatchOpDelete, Key: []byte("del")},
	}
	if err := b.Batch(ctx, ops); err != nil {
		t.Fatalf("Batch: unexpected error: %v", err)
	}

	// Verify put values are readable and decrypted.
	v1, err := b.Get(ctx, []byte("batch1"))
	if err != nil {
		t.Fatalf("Get batch1: %v", err)
	}
	if string(v1) != "val1" {
		t.Errorf("batch1 = %q, want %q", v1, "val1")
	}

	v2, err := b.Get(ctx, []byte("batch2"))
	if err != nil {
		t.Fatalf("Get batch2: %v", err)
	}
	if string(v2) != "val2" {
		t.Errorf("batch2 = %q, want %q", v2, "val2")
	}

	// Verify delete worked.
	del, err := b.Get(ctx, []byte("del"))
	if err != nil {
		t.Fatalf("Get del: %v", err)
	}
	if del != nil {
		t.Errorf("del = %q, want nil", del)
	}
}

func TestBarrierBackend_Sealed_Get(t *testing.T) {
	barrier := &xorBarrier{mask: 0xAA, sealed: true}
	b := newBarrierTestBackend(t, barrier)
	ctx := context.Background()

	_, err := b.Get(ctx, []byte("key"))
	if err == nil {
		t.Fatal("Get: expected SealedError, got nil")
	}
	var sealErr *SealedError
	if !errors.As(err, &sealErr) {
		t.Errorf("Get: expected *SealedError, got %T: %v", err, err)
	}
}

func TestBarrierBackend_Sealed_Put(t *testing.T) {
	barrier := &xorBarrier{mask: 0xAA, sealed: true}
	b := newBarrierTestBackend(t, barrier)
	ctx := context.Background()

	err := b.Put(ctx, []byte("key"), []byte("val"))
	if err == nil {
		t.Fatal("Put: expected SealedError, got nil")
	}
	var sealErr *SealedError
	if !errors.As(err, &sealErr) {
		t.Errorf("Put: expected *SealedError, got %T: %v", err, err)
	}
}

func TestBarrierBackend_Sealed_Delete(t *testing.T) {
	barrier := &xorBarrier{mask: 0xAA, sealed: true}
	b := newBarrierTestBackend(t, barrier)
	ctx := context.Background()

	err := b.Delete(ctx, []byte("key"))
	if err == nil {
		t.Fatal("Delete: expected SealedError, got nil")
	}
	var sealErr *SealedError
	if !errors.As(err, &sealErr) {
		t.Errorf("Delete: expected *SealedError, got %T: %v", err, err)
	}
}

func TestBarrierBackend_DeleteRange(t *testing.T) {
	barrier := &xorBarrier{mask: 0xAA}
	b := newBarrierTestBackend(t, barrier)
	ctx := context.Background()

	for _, k := range []string{"k1", "k2", "k3"} {
		if err := b.Put(ctx, []byte(k), []byte("value")); err != nil {
			t.Fatalf("Put %q: %v", k, err)
		}
	}

	if err := b.DeleteRange(ctx, []byte("k1"), []byte("k3")); err != nil {
		t.Fatalf("DeleteRange: unexpected error: %v", err)
	}

	want := map[string]bool{"k1": false, "k2": false, "k3": true}
	for k, present := range want {
		got, err := b.Get(ctx, []byte(k))
		if err != nil {
			t.Fatalf("Get %q after DeleteRange: %v", k, err)
		}
		if (got != nil) != present {
			t.Errorf("Get %q after DeleteRange: present = %v, want %v", k, got != nil, present)
		}
	}
}

func TestBarrierBackend_Sealed_DeleteRange(t *testing.T) {
	barrier := &xorBarrier{mask: 0xAA, sealed: true}
	b := newBarrierTestBackend(t, barrier)
	ctx := context.Background()

	err := b.DeleteRange(ctx, []byte("a"), []byte("z"))
	var sealErr *SealedError
	if !errors.As(err, &sealErr) {
		t.Errorf("DeleteRange: expected *SealedError, got %T: %v", err, err)
	}
}

func TestBarrierBackend_Sealed_List(t *testing.T) {
	barrier := &xorBarrier{mask: 0xAA, sealed: true}
	b := newBarrierTestBackend(t, barrier)
	ctx := context.Background()

	_, err := b.List(ctx, "prefix")
	if err == nil {
		t.Fatal("List: expected SealedError, got nil")
	}
	var sealErr *SealedError
	if !errors.As(err, &sealErr) {
		t.Errorf("List: expected *SealedError, got %T: %v", err, err)
	}
}

func TestBarrierBackend_Sealed_Range(t *testing.T) {
	barrier := &xorBarrier{mask: 0xAA, sealed: true}
	b := newBarrierTestBackend(t, barrier)
	ctx := context.Background()

	_, err := b.Range(ctx, []byte("a"), []byte("z"), 0)
	if err == nil {
		t.Fatal("Range: expected SealedError, got nil")
	}
	var sealErr *SealedError
	if !errors.As(err, &sealErr) {
		t.Errorf("Range: expected *SealedError, got %T: %v", err, err)
	}
}

func TestBarrierBackend_Sealed_Batch(t *testing.T) {
	barrier := &xorBarrier{mask: 0xAA, sealed: true}
	b := newBarrierTestBackend(t, barrier)
	ctx := context.Background()

	ops := []BatchOp{{Op: BatchOpPut, Key: []byte("k"), Value: []byte("v")}}
	err := b.Batch(ctx, ops)
	if err == nil {
		t.Fatal("Batch: expected SealedError, got nil")
	}
	var sealErr *SealedError
	if !errors.As(err, &sealErr) {
		t.Errorf("Batch: expected *SealedError, got %T: %v", err, err)
	}
}

func TestBarrierBackend_EncryptError(t *testing.T) {
	barrier := &failBarrier{sealed: false}
	store := memory.NewStorage()
	t.Cleanup(func() { _ = store.Close() })
	inner := NewStandaloneBackend(store)
	b := NewBarrierBackend(inner, barrier)
	ctx := context.Background()

	err := b.Put(ctx, []byte("key"), []byte("value"))
	if err == nil {
		t.Fatal("Put: expected BarrierEncryptError, got nil")
	}
	var encErr *BarrierEncryptError
	if !errors.As(err, &encErr) {
		t.Errorf("Put: expected *BarrierEncryptError, got %T: %v", err, err)
	}
	if encErr.Key != "key" {
		t.Errorf("BarrierEncryptError.Key = %q, want %q", encErr.Key, "key")
	}
}

func TestBarrierBackend_DecryptError(t *testing.T) {
	// Write raw ciphertext directly, then try to read through a failing barrier.
	store := memory.NewStorage()
	t.Cleanup(func() { _ = store.Close() })
	inner := NewStandaloneBackend(store)

	ctx := context.Background()
	// Store raw data that the fail barrier cannot decrypt.
	if err := inner.Put(ctx, []byte("key"), []byte("raw")); err != nil {
		t.Fatalf("inner.Put: %v", err)
	}

	barrier := &failBarrier{sealed: false}
	b := NewBarrierBackend(inner, barrier)

	_, err := b.Get(ctx, []byte("key"))
	if err == nil {
		t.Fatal("Get: expected BarrierDecryptError, got nil")
	}
	var decErr *BarrierDecryptError
	if !errors.As(err, &decErr) {
		t.Errorf("Get: expected *BarrierDecryptError, got %T: %v", err, err)
	}
	if decErr.Key != "key" {
		t.Errorf("BarrierDecryptError.Key = %q, want %q", decErr.Key, "key")
	}
}

func TestBarrierBackend_Batch_EncryptError(t *testing.T) {
	barrier := &failBarrier{sealed: false}
	store := memory.NewStorage()
	t.Cleanup(func() { _ = store.Close() })
	inner := NewStandaloneBackend(store)
	b := NewBarrierBackend(inner, barrier)
	ctx := context.Background()

	ops := []BatchOp{
		{Op: BatchOpPut, Key: []byte("k"), Value: []byte("v")},
	}
	err := b.Batch(ctx, ops)
	if err == nil {
		t.Fatal("Batch: expected BarrierEncryptError, got nil")
	}
	var encErr *BarrierEncryptError
	if !errors.As(err, &encErr) {
		t.Errorf("Batch: expected *BarrierEncryptError, got %T: %v", err, err)
	}
}

func TestBarrierBackend_Range_DecryptError(t *testing.T) {
	store := memory.NewStorage()
	t.Cleanup(func() { _ = store.Close() })
	inner := NewStandaloneBackend(store)
	ctx := context.Background()

	// Store raw data that the fail barrier cannot decrypt.
	if err := inner.Put(ctx, []byte("a"), []byte("raw")); err != nil {
		t.Fatalf("inner.Put: %v", err)
	}

	barrier := &failBarrier{sealed: false}
	b := NewBarrierBackend(inner, barrier)

	_, err := b.Range(ctx, []byte("a"), []byte("z"), 0)
	if err == nil {
		t.Fatal("Range: expected BarrierDecryptError, got nil")
	}
	var decErr *BarrierDecryptError
	if !errors.As(err, &decErr) {
		t.Errorf("Range: expected *BarrierDecryptError, got %T: %v", err, err)
	}
}

func TestBarrierBackend_Close(t *testing.T) {
	barrier := &xorBarrier{mask: 0xAA}
	store := memory.NewStorage()
	inner := NewStandaloneBackend(store)
	b := NewBarrierBackend(inner, barrier)

	if err := b.Close(); err != nil {
		t.Fatalf("Close: unexpected error: %v", err)
	}
}

// TestBarrierBackend_CompareAndDelete covers the guarded delete through the
// barrier, which had no test.
//
// The comparison it performs is on PLAINTEXT: the caller supplies the value it
// believes is stored, and the backend decrypts what is there before comparing.
// A backend that compared ciphertext instead would be wrong in a way nothing
// else would catch -- under a nondeterministic AEAD the same plaintext encrypts
// to a different ciphertext every time, so every guarded delete would decline
// even when the caller's expectation was exactly right.
func TestBarrierBackend_CompareAndDelete(t *testing.T) {
	ctx := context.Background()

	t.Run("deletes when the plaintext matches", func(t *testing.T) {
		b := newBarrierTestBackend(t, &xorBarrier{mask: 0xAA})
		key, value := []byte("k"), []byte("v1")
		if err := b.Put(ctx, key, value); err != nil {
			t.Fatalf("Put: %v", err)
		}
		ok, err := b.CompareAndDelete(ctx, key, value)
		if err != nil {
			t.Fatalf("CompareAndDelete: %v", err)
		}
		if !ok {
			t.Fatal("CompareAndDelete declined a matching plaintext")
		}
		got, err := b.Get(ctx, key)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got != nil {
			t.Errorf("key survived the delete: %q", got)
		}
	})

	t.Run("declines when the plaintext differs, leaving the value intact", func(t *testing.T) {
		b := newBarrierTestBackend(t, &xorBarrier{mask: 0xAA})
		key := []byte("k")
		if err := b.Put(ctx, key, []byte("actual")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		ok, err := b.CompareAndDelete(ctx, key, []byte("stale"))
		if err != nil {
			t.Fatalf("CompareAndDelete: %v", err)
		}
		if ok {
			t.Fatal("CompareAndDelete deleted on a stale expected value")
		}
		got, err := b.Get(ctx, key)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if string(got) != "actual" {
			t.Errorf("a declined delete must not write: value = %q, want %q", got, "actual")
		}
	})

	t.Run("reports false for an absent key rather than an error", func(t *testing.T) {
		b := newBarrierTestBackend(t, &xorBarrier{mask: 0xAA})
		ok, err := b.CompareAndDelete(ctx, []byte("missing"), []byte("v"))
		if err != nil {
			t.Fatalf("CompareAndDelete on an absent key: %v", err)
		}
		if ok {
			t.Fatal("CompareAndDelete reported a delete of an absent key")
		}
	})

	// A sealed barrier must refuse BEFORE touching storage: the guarded delete
	// cannot compare plaintext it is unable to decrypt, and answering "false"
	// would be indistinguishable from "your expected value was stale".
	t.Run("refuses while sealed", func(t *testing.T) {
		barrier := &xorBarrier{mask: 0xAA}
		b := newBarrierTestBackend(t, barrier)
		key, value := []byte("k"), []byte("v1")
		if err := b.Put(ctx, key, value); err != nil {
			t.Fatalf("Put: %v", err)
		}
		barrier.sealed = true

		ok, err := b.CompareAndDelete(ctx, key, value)
		if ok {
			t.Fatal("CompareAndDelete succeeded while sealed")
		}
		var sealed *SealedError
		if !errors.As(err, &sealed) {
			t.Fatalf("error = %v, want *SealedError", err)
		}

		barrier.sealed = false
		got, err := b.Get(ctx, key)
		if err != nil {
			t.Fatalf("Get after unseal: %v", err)
		}
		if string(got) != "v1" {
			t.Errorf("a refusal while sealed must not delete: value = %q, want %q", got, "v1")
		}
	})
}

// encryptFailBarrier decrypts like xorBarrier but fails every Encrypt, so a
// guarded swap can pass its plaintext comparison and then fail sealing the
// replacement value.
type encryptFailBarrier struct {
	xorBarrier
}

func (e *encryptFailBarrier) Encrypt(_, _ []byte) ([]byte, error) {
	return nil, errors.New("encrypt failed")
}

var _ BarrierEncryptor = (*encryptFailBarrier)(nil)

// getFailAtomicBackend is an AtomicBackend whose reads fail, for the guarded
// operations' read-before-compare error path.
type getFailAtomicBackend struct {
	*StandaloneBackend
	err error
}

func (g *getFailAtomicBackend) Get(_ context.Context, _ []byte) ([]byte, error) {
	return nil, g.err
}

var _ AtomicBackend = (*getFailAtomicBackend)(nil)

// TestBarrierBackend_GuardedOps_Faults covers each guarded write's refusal and
// fault paths through the barrier: sealed, an inner backend without atomic
// writes, a failed inner read, an undecryptable stored value, and a value the
// barrier cannot encrypt. Every case reports not-applied with a typed error.
func TestBarrierBackend_GuardedOps_Faults(t *testing.T) {
	ctx := context.Background()
	getErr := errors.New("inner get failed")

	newStandalone := func(t *testing.T) *StandaloneBackend {
		t.Helper()
		store := memory.NewStorage()
		t.Cleanup(func() { _ = store.Close() })
		return NewStandaloneBackend(store)
	}
	// seeded returns a standalone backend holding key "k" stored under the
	// 0xAA xor mask, so a xor-decrypting barrier reads it back as "v0".
	seeded := func(t *testing.T) *StandaloneBackend {
		t.Helper()
		inner := newStandalone(t)
		if err := NewBarrierBackend(inner, &xorBarrier{mask: 0xAA}).Put(ctx, []byte("k"), []byte("v0")); err != nil {
			t.Fatalf("seed Put: %v", err)
		}
		return inner
	}

	putIfAbsent := func(b *BarrierBackend) (bool, error) { return b.PutIfAbsent(ctx, []byte("k"), []byte("v")) }
	cas := func(b *BarrierBackend) (bool, error) {
		return b.CompareAndSwap(ctx, []byte("k"), []byte("v0"), []byte("v1"))
	}
	cad := func(b *BarrierBackend) (bool, error) { return b.CompareAndDelete(ctx, []byte("k"), []byte("v0")) }

	isSealed := func(err error) bool { var e *SealedError; return errors.As(err, &e) }
	isEncrypt := func(err error) bool { var e *BarrierEncryptError; return errors.As(err, &e) }
	isDecrypt := func(err error) bool { var e *BarrierDecryptError; return errors.As(err, &e) }
	isUnsupported := func(err error) bool { return errors.Is(err, kvstore.ErrAtomicWriteUnsupported) }
	isGetErr := func(err error) bool { return errors.Is(err, getErr) }

	tests := []struct {
		name    string
		backend func(t *testing.T) *BarrierBackend
		op      func(*BarrierBackend) (bool, error)
		wantErr func(error) bool
	}{
		{"PutIfAbsent sealed", func(t *testing.T) *BarrierBackend {
			return newBarrierTestBackend(t, &xorBarrier{mask: 0xAA, sealed: true})
		}, putIfAbsent, isSealed},
		{"PutIfAbsent non-atomic inner", func(t *testing.T) *BarrierBackend {
			return NewBarrierBackend(&mockStorageAdapterBackend{}, &xorBarrier{mask: 0xAA})
		}, putIfAbsent, isUnsupported},
		{"PutIfAbsent encrypt error", func(t *testing.T) *BarrierBackend {
			return NewBarrierBackend(newStandalone(t), &failBarrier{})
		}, putIfAbsent, isEncrypt},
		{"CompareAndSwap sealed", func(t *testing.T) *BarrierBackend {
			return newBarrierTestBackend(t, &xorBarrier{mask: 0xAA, sealed: true})
		}, cas, isSealed},
		{"CompareAndSwap non-atomic inner", func(t *testing.T) *BarrierBackend {
			return NewBarrierBackend(&mockStorageAdapterBackend{}, &xorBarrier{mask: 0xAA})
		}, cas, isUnsupported},
		{"CompareAndSwap get error", func(t *testing.T) *BarrierBackend {
			return NewBarrierBackend(&getFailAtomicBackend{StandaloneBackend: newStandalone(t), err: getErr}, &xorBarrier{mask: 0xAA})
		}, cas, isGetErr},
		{"CompareAndSwap decrypt error", func(t *testing.T) *BarrierBackend {
			return NewBarrierBackend(seeded(t), &failBarrier{})
		}, cas, isDecrypt},
		{"CompareAndSwap encrypt error", func(t *testing.T) *BarrierBackend {
			return NewBarrierBackend(seeded(t), &encryptFailBarrier{xorBarrier{mask: 0xAA}})
		}, cas, isEncrypt},
		{"CompareAndDelete non-atomic inner", func(t *testing.T) *BarrierBackend {
			return NewBarrierBackend(&mockStorageAdapterBackend{}, &xorBarrier{mask: 0xAA})
		}, cad, isUnsupported},
		{"CompareAndDelete get error", func(t *testing.T) *BarrierBackend {
			return NewBarrierBackend(&getFailAtomicBackend{StandaloneBackend: newStandalone(t), err: getErr}, &xorBarrier{mask: 0xAA})
		}, cad, isGetErr},
		{"CompareAndDelete decrypt error", func(t *testing.T) *BarrierBackend {
			return NewBarrierBackend(seeded(t), &failBarrier{})
		}, cad, isDecrypt},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			applied, err := tt.op(tt.backend(t))
			if !tt.wantErr(err) {
				t.Errorf("unexpected error %T: %v", err, err)
			}
			if applied {
				t.Error("applied = true on a refused or failed operation, want false")
			}
		})
	}
}
