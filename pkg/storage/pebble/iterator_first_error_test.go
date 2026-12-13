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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// TestIteratorError_KeepsFirstErrorAcrossStoreClose proves an iterator that
// recorded a read error before its store closed still reports that error,
// not *storage.ClosedError, after the store's Close released it (#2097).
func TestIteratorError_KeepsFirstErrorAcrossStoreClose(t *testing.T) {
	s, err := New(&Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	it, ok := s.NewIterator(nil).(*pebbleIterator)
	if !ok {
		t.Fatal("NewIterator did not return a *pebbleIterator")
	}
	readErr := errors.New("value read failed")
	// The error Value records when the Pebble iterator's ValueAndErr fails.
	it.err = readErr

	if err := s.Close(); err != nil {
		t.Fatalf("store Close: %v", err)
	}

	got := it.Error()
	var closedErr *storage.ClosedError
	if errors.As(got, &closedErr) {
		t.Fatalf("Error after store Close = %v, want the recorded read error", got)
	}
	var iterErr *storage.IteratorError
	if !errors.As(got, &iterErr) {
		t.Fatalf("Error after store Close = %T %v, want *storage.IteratorError", got, got)
	}
	if !errors.Is(iterErr.Err, readErr) {
		t.Fatalf("IteratorError wraps %v, want %v", iterErr.Err, readErr)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("iterator Close: %v", err)
	}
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
