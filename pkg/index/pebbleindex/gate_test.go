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

package pebbleindex

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

// errGateShut is the refusal fakeGate returns while shut.
var errGateShut = errors.New("gate shut")

// fakeGate refuses with errGateShut while shut is set. A pass it admitted
// refuses once its Readable has run readsBeforeSeal times (0: never), as
// when the barrier seals while the admitted call traverses the database.
type fakeGate struct {
	shut            atomic.Bool
	readsBeforeSeal int64
	entered, done   atomic.Int64
	reads           atomic.Int64
}

func shutGate() *fakeGate {
	g := &fakeGate{}
	g.shut.Store(true)
	return g
}

func (g *fakeGate) Enter() (Pass, error) {
	if g.shut.Load() {
		return nil, errGateShut
	}
	g.entered.Add(1)
	return fakePass{g: g}, nil
}

// fakePass is one call fakeGate admitted.
type fakePass struct{ g *fakeGate }

func (p fakePass) Readable() error {
	n := p.g.reads.Add(1)
	if p.g.shut.Load() || (p.g.readsBeforeSeal > 0 && n > p.g.readsBeforeSeal) {
		return errGateShut
	}
	return nil
}

func (p fakePass) Done() { p.g.done.Add(1) }

// TestIndex_GateRefusesEveryKeyTouchingMethod checks a gated index calls the
// gate before every key-touching method, returns its error unchanged, and
// neither reads nor changes a key while the gate refuses (#1821).
func TestIndex_GateRefusesEveryKeyTouchingMethod(t *testing.T) {
	for _, unique := range []bool{false, true} {
		db := openPebble(t)
		gate := &fakeGate{}
		gated, err := New(db, "by_team", unique, index.IndexValueTypeString, WithGate(gate))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		// An ungated index over the same db reads the key set past the gate.
		plain, err := New(db, "by_team", unique, index.IndexValueTypeString)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := gated.Put([]byte("member/1"), []byte("red")); err != nil {
			t.Fatalf("Put through an open gate: %v", err)
		}
		before, err := plain.GetAll()
		if err != nil {
			t.Fatalf("GetAll: %v", err)
		}

		gate.shut.Store(true)
		for name, call := range map[string]func() error{
			"Put":    func() error { return gated.Put([]byte("member/2"), []byte("blue")) },
			"Delete": func() error { return gated.Delete([]byte("member/1"), []byte("red")) },
			"Clear":  gated.Clear,
			"Get": func() error {
				_, err := gated.Get([]byte("red"))
				return err
			},
			"Scan": func() error {
				_, err := gated.Scan(nil, nil)
				return err
			},
			"GetAll": func() error {
				_, err := gated.GetAll()
				return err
			},
		} {
			// errors.Is finds the gate's error; a nil Unwrap shows it was not wrapped.
			if err := call(); !errors.Is(err, errGateShut) || errors.Unwrap(err) != nil {
				t.Errorf("unique=%v %s through a shut gate = %v; want the gate's error unchanged", unique, name, err)
			}
		}

		after, err := plain.GetAll()
		if err != nil {
			t.Fatalf("GetAll: %v", err)
		}
		if len(after) != len(before) || !bytes.Equal(after[0], before[0]) {
			t.Errorf("unique=%v key set changed through a shut gate: %q -> %q", unique, before, after)
		}
	}
}

// TestIndex_ClosedCheckPrecedesGate checks a closed gated index reports its
// closure rather than the gate's refusal.
func TestIndex_ClosedCheckPrecedesGate(t *testing.T) {
	idx, err := New(openPebble(t), "by_team", false, index.IndexValueTypeString, WithGate(shutGate()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_ = idx.Close()
	var closed *index.ClosedError
	if _, err := idx.Get([]byte("red")); !errors.As(err, &closed) {
		t.Fatalf("Get on a closed gated index = %v; want *index.ClosedError", err)
	}
}

// TestIndex_SealDuringTraversalRefusesWithNoKeys checks Get, Scan and GetAll
// re-check their pass while they iterate and before they return: a pass
// that refuses after the call was admitted, as when the barrier seals during
// an sstable read, refuses the call with its error and no keys, whether the
// traversal is shorter or longer than gateStride (#1821).
func TestIndex_SealDuringTraversalRefusesWithNoKeys(t *testing.T) {
	for _, n := range []int{3, 3 * gateStride} {
		db := openPebble(t)
		plain, err := New(db, "by_team", false, index.IndexValueTypeString)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		for i := 0; i < n; i++ {
			if err := plain.Put([]byte(fmt.Sprintf("member/%04d", i)), []byte("red")); err != nil {
				t.Fatalf("Put: %v", err)
			}
		}
		for name, call := range map[string]func(*Index) (int, error){
			"Get": func(idx *Index) (int, error) {
				keys, err := idx.Get([]byte("red"))
				return len(keys), err
			},
			"Scan": func(idx *Index) (int, error) {
				m, err := idx.Scan(nil, nil)
				return len(m), err
			},
			"GetAll": func(idx *Index) (int, error) {
				keys, err := idx.GetAll()
				return len(keys), err
			},
		} {
			// The pass admits the call's first check, then the barrier seals.
			gate := &fakeGate{readsBeforeSeal: 1}
			gated, err := New(db, "by_team", false, index.IndexValueTypeString, WithGate(gate))
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			got, err := call(gated)
			if !errors.Is(err, errGateShut) || got != 0 {
				t.Errorf("%d keys: %s sealed mid-traversal = %d keys, %v; want none and the gate's error", n, name, got, err)
			}
			if gate.entered.Load() != 1 || gate.done.Load() != 1 {
				t.Errorf("%s: entered %d, done %d; want one admission, released once", name, gate.entered.Load(), gate.done.Load())
			}
		}
	}
}

// TestIndex_AdmittedViewTakesNoAdmission checks the view Admitted returns
// enters no admission of its own, re-runs the check it was given, and
// leaves the index's own gate in force for its direct calls (#1821).
func TestIndex_AdmittedViewTakesNoAdmission(t *testing.T) {
	gate := &fakeGate{}
	gated, err := New(openPebble(t), "by_team", true, index.IndexValueTypeString, WithGate(gate))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var sealed atomic.Bool
	view := gated.Admitted(func() error {
		if sealed.Load() {
			return errGateShut
		}
		return nil
	})
	if err := view.Put([]byte("member/1"), []byte("red")); err != nil {
		t.Fatalf("view Put: %v", err)
	}
	if keys, err := view.Get([]byte("red")); err != nil || len(keys) != 1 {
		t.Fatalf("view Get = %q, %v; want member/1", keys, err)
	}
	if _, err := view.Scan(nil, nil); err != nil {
		t.Fatalf("view Scan: %v", err)
	}
	if gate.entered.Load() != 0 {
		t.Fatalf("view calls entered the gate %d times; want none", gate.entered.Load())
	}

	// The gate closing does not refuse the admitted view.
	gate.shut.Store(true)
	if keys, err := view.GetAll(); err != nil || len(keys) != 1 {
		t.Fatalf("view GetAll after the gate shut = %q, %v; want member/1", keys, err)
	}
	if _, err := gated.GetAll(); !errors.Is(err, errGateShut) {
		t.Fatalf("direct GetAll after the gate shut = %v; want the gate's refusal", err)
	}

	// An actual seal refuses the view through its check.
	sealed.Store(true)
	for name, call := range map[string]func() error{
		"Put":    func() error { return view.Put([]byte("member/2"), []byte("blue")) },
		"Delete": func() error { return view.Delete([]byte("member/1"), []byte("red")) },
		"Clear":  view.Clear,
		"Get": func() error {
			_, err := view.Get([]byte("red"))
			return err
		},
	} {
		if err := call(); !errors.Is(err, errGateShut) {
			t.Errorf("view %s after the seal = %v; want the check's refusal", name, err)
		}
	}
	named, ok := view.(interface {
		Name() string
		IsUnique() bool
	})
	if !ok || named.Name() != "by_team" || !named.IsUnique() {
		t.Errorf("view does not report Name by_team and IsUnique true")
	}
}

// TestIndex_GateFixedAtConstruction checks no exported API changes an
// index's gate once New has returned it: an Option configures only New's
// private construction config, no exported method takes a Gate or an
// Option, and an Option applied to other constructions while the index
// serves calls leaves the index on its own gate (run under -race) (#1821).
func TestIndex_GateFixedAtConstruction(t *testing.T) {
	idxType := reflect.TypeOf(&Index{})
	gateType := reflect.TypeOf((*Gate)(nil)).Elem()
	optType := reflect.TypeOf(Option(nil))
	if optType.NumIn() != 1 || optType.In(0) == idxType {
		t.Fatalf("Option is %v; it must not take a live *Index", optType)
	}
	for i := 0; i < idxType.NumMethod(); i++ {
		m := idxType.Method(i)
		for j := 1; j < m.Type.NumIn(); j++ {
			in := m.Type.In(j)
			if in == gateType || in == optType || (in.Kind() == reflect.Func && in.NumIn() == 1 && in.In(0) == idxType) {
				t.Errorf("exported method %s takes %v, a way to change the gate", m.Name, in)
			}
		}
	}

	db := openPebble(t)
	own, other := &fakeGate{}, &fakeGate{}
	idx, err := New(db, "by_team", false, index.IndexValueTypeString, WithGate(own))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	opt := WithGate(other)
	const calls = 50
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < calls; i++ {
			if _, err := New(db, "by_team", false, index.IndexValueTypeString, opt); err != nil {
				t.Errorf("New: %v", err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < calls; i++ {
			if _, err := idx.Get([]byte("red")); err != nil {
				t.Errorf("Get: %v", err)
				return
			}
		}
	}()
	wg.Wait()
	if own.entered.Load() != calls || other.entered.Load() != 0 {
		t.Fatalf("own gate entered %d, other %d; want %d and 0", own.entered.Load(), other.entered.Load(), calls)
	}
}
