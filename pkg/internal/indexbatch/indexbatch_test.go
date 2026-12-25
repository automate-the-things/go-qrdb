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
