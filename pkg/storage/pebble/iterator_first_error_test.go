// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pebble

import (
	"bytes"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/cockroachdb/pebble/v2/vfs/errorfs"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// failingValueStore opens a store whose one value ("k", 4 KiB) is stored out
// of line in a blob file, over an errorfs filesystem that fails every read
// while armed is set, as TestPebbleIterator_ValueFetchErrorIsReported does.
// A non-nil sealed gives the store a seal watch whose barrier it drives. The
// caller owns the store's Close.
func failingValueStore(t *testing.T, armed, sealed *atomic.Bool) *PebbleStorage {
	t.Helper()
	fs := errorfs.Wrap(vfs.NewMem(), errorfs.InjectorFunc(func(op errorfs.Op) error {
		if armed.Load() && (op.Kind == errorfs.OpFileRead ||
			op.Kind == errorfs.OpFileReadAt || op.Kind == errorfs.OpOpen) {
			return errorfs.ErrInjected
		}
		return nil
	}))
	opts := &pebble.Options{
		FS:                 fs,
		Cache:              pebble.NewCache(1),
		FormatMajorVersion: pebble.FormatNewest,
	}
	opts.Experimental.ValueSeparationPolicy = func() pebble.ValueSeparationPolicy {
		return pebble.ValueSeparationPolicy{
			Enabled:               true,
			MinimumSize:           64,
			MaxBlobReferenceDepth: 10,
			TargetGarbageRatio:    1.0,
		}
	}
	db, err := pebble.Open("db", opts)
	if err != nil {
		t.Fatalf("open pebble: %v", err)
	}
	if err := db.Set([]byte("k"), bytes.Repeat([]byte("v"), 4096), pebble.Sync); err != nil {
		t.Fatalf("set: %v", err)
	}
	if err := db.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if sealed == nil {
		return NewFromDB(db, false)
	}
	w := NewSealWatch(&recordingLogger{}, nil)
	w.barrierSealed = sealed.Load
	return NewFromDB(db, false, WithSealWatch(w))
}

// failValueRead positions a fresh iterator of s on "k" and fails its value
// fetch with an injected read error, which the iterator records.
func failValueRead(t *testing.T, s *PebbleStorage, armed *atomic.Bool) storage.Iterator {
	t.Helper()
	it := s.NewIterator(nil)
	if !it.SeekToFirst() || !it.Valid() {
		t.Fatalf("iterator not positioned: %v", it.Error())
	}
	armed.Store(true)
	if v := it.Value(); v != nil {
		t.Fatalf("Value after a failed fetch = %d bytes, want nil", len(v))
	}
	armed.Store(false)
	return it
}

// wantInjected fails the test unless err is the *storage.IteratorError
// carrying the injected read error.
func wantInjected(t *testing.T, when string, err error) {
	t.Helper()
	var iterErr *storage.IteratorError
	if !errors.As(err, &iterErr) {
		t.Fatalf("Error %s = %T %v, want *storage.IteratorError", when, err, err)
	}
	if !errors.Is(iterErr.Err, errorfs.ErrInjected) {
		t.Fatalf("Error %s wraps %v, want the injected read error", when, iterErr.Err)
	}
}

// TestIteratorError_KeepsFirstErrorAcrossStoreClose proves an iterator that
// recorded a read error before its store closed still reports that error,
// not *storage.ClosedError, after the store's Close released it (#2097).
func TestIteratorError_KeepsFirstErrorAcrossStoreClose(t *testing.T) {
	var armed atomic.Bool
	s := failingValueStore(t, &armed, nil)
	it := failValueRead(t, s, &armed)
	wantInjected(t, "before store Close", it.Error())

	if err := s.Close(); err != nil {
		t.Fatalf("store Close: %v", err)
	}

	got := it.Error()
	var closedErr *storage.ClosedError
	if errors.As(got, &closedErr) {
		t.Fatalf("Error after store Close = %v, want the recorded read error", got)
	}
	wantInjected(t, "after store Close", got)
	if err := it.Close(); err != nil {
		t.Fatalf("iterator Close: %v", err)
	}
}

// TestIteratorError_RaceWithStoreCloseRecordingPebbleError: the read error is
// held only by the Pebble iterator -- the positioning step does not record
// it -- so the store's Close records it into the iterator under the gate's
// write lock while another goroutine calls Error. Error reads the recorded
// error only inside the gate, so under -race the two do not race, and once
// Close is done Error wraps the injected cause.
func TestIteratorError_RaceWithStoreCloseRecordingPebbleError(t *testing.T) {
	var armed atomic.Bool
	s := failingValueStore(t, &armed, nil)
	it := s.NewIterator(nil)
	armed.Store(true)
	_ = it.SeekToFirst()
	armed.Store(false)
	pit, ok := it.(*pebbleIterator)
	if !ok {
		t.Fatalf("iterator is %T, want *pebbleIterator", it)
	}
	if pit.err == nil {
		t.Fatal("the failed seek did not record the Pebble iterator's error")
	}
	// Leave the error held only by the Pebble iterator, as the store's Close
	// finds it, so Close's recording races the Error reads below.
	pit.err = nil

	done := make(chan error)
	go func() { done <- s.Close() }()
	var closeErr error
loop:
	for {
		select {
		case closeErr = <-done:
			break loop
		default:
			_ = it.Error()
		}
	}
	if closeErr != nil {
		t.Fatalf("store Close: %v", closeErr)
	}
	wantInjected(t, "after store Close", it.Error())
	if err := it.Close(); err != nil {
		t.Fatalf("iterator Close: %v", err)
	}
}

// TestIteratorError_KeepsFirstErrorAcrossSeal proves Error reports the read
// error an iterator recorded before its barrier sealed, not the barrier's
// *SealedError: Error does not ask the barrier again once an error is
// recorded (#2097).
func TestIteratorError_KeepsFirstErrorAcrossSeal(t *testing.T) {
	var armed, sealed atomic.Bool
	s := failingValueStore(t, &armed, &sealed)
	t.Cleanup(func() { _ = s.Close() })
	it := failValueRead(t, s, &armed)
	defer func() { _ = it.Close() }()

	sealed.Store(true)
	got := it.Error()
	var sealedErr *SealedError
	if errors.As(got, &sealedErr) {
		t.Fatalf("Error after the seal = %v, want the recorded read error", got)
	}
	wantInjected(t, "after the seal", got)

	// A fresh iterator, which recorded nothing, does report the seal.
	fresh := s.NewIterator(nil)
	defer func() { _ = fresh.Close() }()
	if fresh.SeekToFirst() {
		t.Fatal("a fresh iterator positioned under a sealed barrier")
	}
	if err := fresh.Error(); !errors.As(err, &sealedErr) {
		t.Fatalf("fresh iterator Error under the seal = %v, want a *SealedError", err)
	}
}

// TestIteratorError_FailedSeekKeepsItsErrorAcrossSealAndClose: a positioning
// call that fails on a read records the Pebble error at once, so a barrier
// seal and then the store's Close that follow it do not mask it.
func TestIteratorError_FailedSeekKeepsItsErrorAcrossSealAndClose(t *testing.T) {
	var armed, sealed atomic.Bool
	s := failingValueStore(t, &armed, &sealed)
	it := s.NewIterator(nil)
	armed.Store(true)
	if it.SeekToFirst() {
		t.Fatal("SeekToFirst positioned through a failing read")
	}
	armed.Store(false)
	wantInjected(t, "after the failed seek", it.Error())

	sealed.Store(true)
	wantInjected(t, "after the seal", it.Error())

	if err := s.Close(); err != nil {
		t.Fatalf("store Close: %v", err)
	}
	wantInjected(t, "after store Close", it.Error())
	_ = it.Close()
}

// TestIteratorRecordErr_KeepsFirst pins that a later failure never replaces
// the first one recorded.
func TestIteratorRecordErr_KeepsFirst(t *testing.T) {
	first, second := errors.New("first"), errors.New("second")
	it := &pebbleIterator{}
	it.recordErr(first)
	it.recordErr(second)
	if !errors.Is(it.err, first) {
		t.Fatalf("recorded error = %v, want %v", it.err, first)
	}
}
