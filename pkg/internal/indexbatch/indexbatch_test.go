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

package indexbatch

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

// fakeBatch is a Batch no binder is written for.
type fakeBatch struct{}

func (fakeBatch) Empty() bool { return true }
func (fakeBatch) Len() int    { return 0 }

// fakeIndex is an index.Index the test binders hand back; Bind passes it
// through without calling any of its methods.
type fakeIndex struct{ index.Index }

// withBinder installs f for the test and restores the binder it replaced.
func withBinder(t *testing.T, f func(idx index.Index, b Batch) (index.Index, bool)) {
	t.Helper()
	prev := bind
	Register(f)
	t.Cleanup(func() { bind = prev })
}

// TestBind_NoBinder: with no binder registered, Bind refuses every index.
func TestBind_NoBinder(t *testing.T) {
	withBinder(t, nil)
	got, ok := Bind(&fakeIndex{}, fakeBatch{})
	if ok || got != nil {
		t.Fatalf("Bind with no binder = (%v, %v), want (nil, false)", got, ok)
	}
}

// TestBind_NilArguments: a nil index or a nil batch is refused before the
// binder is asked.
func TestBind_NilArguments(t *testing.T) {
	called := false
	withBinder(t, func(index.Index, Batch) (index.Index, bool) {
		called = true
		return &fakeIndex{}, true
	})
	if got, ok := Bind(nil, fakeBatch{}); ok || got != nil {
		t.Errorf("Bind(nil index) = (%v, %v), want (nil, false)", got, ok)
	}
	if got, ok := Bind(&fakeIndex{}, nil); ok || got != nil {
		t.Errorf("Bind(nil batch) = (%v, %v), want (nil, false)", got, ok)
	}
	if called {
		t.Error("the binder was asked to bind a nil argument")
	}
}

// TestBind_DelegatesToBinder: Bind hands the index and batch to the
// registered binder and returns what it answers, a refusal included.
func TestBind_DelegatesToBinder(t *testing.T) {
	src := &fakeIndex{}
	bound := &fakeIndex{}
	batch := fakeBatch{}
	var gotIdx index.Index
	var gotBatch Batch
	refuse := false
	withBinder(t, func(idx index.Index, b Batch) (index.Index, bool) {
		gotIdx, gotBatch = idx, b
		if refuse {
			return nil, false
		}
		return bound, true
	})

	got, ok := Bind(src, batch)
	if !ok || got != index.Index(bound) {
		t.Fatalf("Bind = (%v, %v), want the binder's index and true", got, ok)
	}
	if gotIdx != index.Index(src) || gotBatch != Batch(batch) {
		t.Errorf("binder got (%v, %v), want the index and batch passed to Bind", gotIdx, gotBatch)
	}

	refuse = true
	if got, ok := Bind(src, batch); ok || got != nil {
		t.Errorf("Bind with a refusing binder = (%v, %v), want (nil, false)", got, ok)
	}
}
