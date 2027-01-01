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

// errGateShut is the refusal fakeGate returns while shut, and a pass it
// admitted returns once the barrier seals.
var errGateShut = errors.New("gate shut")

// errEpisode is the write refusal of a pass the barrier sealed under, after
// that seal's episode has ended (Readable admits again, Writable never).
var errEpisode = errors.New("sealed episode began during the call")

// fakeGate refuses Enter with errGateShut while shut is set. A pass it
// admitted refuses its Readable while sealed is set, or once Readable has
// run readsBeforeSeal times (0: never), as when the barrier seals while the
// admitted call traverses the database; and its Writable while
// episodeEnded is set, as when a seal began and ended during the call.
type fakeGate struct {
	shut, sealed    atomic.Bool
	episodeEnded    atomic.Bool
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
	return &fakePass{g: g}, nil
}

// Issued reports whether pass is a live pass g admitted.
func (g *fakeGate) Issued(pass Pass) bool {
	p, ok := pass.(*fakePass)
	return ok && p.g == g && !p.ended.Load()
}

// fakePass is one call fakeGate admitted.
type fakePass struct {
	g     *fakeGate
	ended atomic.Bool
}

func (p *fakePass) Readable() error {
	n := p.g.reads.Add(1)
	if p.g.sealed.Load() || (p.g.readsBeforeSeal > 0 && n > p.g.readsBeforeSeal) {
		return errGateShut
	}
	return nil
}

func (p *fakePass) Writable() error {
	if err := p.Readable(); err != nil {
		return err
	}
	if p.g.episodeEnded.Load() {
		return errEpisode
	}
	return nil
}

func (p *fakePass) Done() {
	p.ended.Store(true)
	p.g.done.Add(1)
}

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
// traversal is shorter or longer than gateStride (#1821). The short
// traversal passes its first check and refuses its final one; the long one
// passes its first check and its first in-loop check and refuses the second
// in-loop check, so it fails if the in-loop checks are removed.
func TestIndex_SealDuringTraversalRefusesWithNoKeys(t *testing.T) {
	for _, tc := range []struct {
		n               int
		readsBeforeSeal int64
	}{{3, 1}, {3 * gateStride, 2}} {
		n := tc.n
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
			// The pass admits the call's first checks, then the barrier seals.
			gate := &fakeGate{readsBeforeSeal: tc.readsBeforeSeal}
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
// under a live pass of the index's own gate enters no admission of its
// own, runs that pass's checks, and leaves the index's own gate in force
// for its direct calls (#1821).
func TestIndex_AdmittedViewTakesNoAdmission(t *testing.T) {
	gate := &fakeGate{}
	gated, err := New(openPebble(t), "by_team", true, index.IndexValueTypeString, WithGate(gate))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	pass, err := gate.Enter()
	if err != nil {
		t.Fatalf("Enter: %v", err)
	}
	defer pass.Done()
	view := gated.Admitted(pass, nil)
	if err := view.Put([]byte("member/1"), []byte("red")); err != nil {
		t.Fatalf("view Put: %v", err)
	}
	if keys, err := view.Get([]byte("red")); err != nil || len(keys) != 1 {
		t.Fatalf("view Get = %q, %v; want member/1", keys, err)
	}
	if _, err := view.Scan(nil, nil); err != nil {
		t.Fatalf("view Scan: %v", err)
	}
	// The unbatched Put is durable on its own, so it took an admission of
	// its own; the view's reads entered nothing.
	if gate.entered.Load() != 2 {
		t.Fatalf("view calls entered the gate %d times; want once, for the unbatched Put", gate.entered.Load()-1)
	}

	// The gate closing does not refuse the admitted view.
	gate.shut.Store(true)
	if keys, err := view.GetAll(); err != nil || len(keys) != 1 {
		t.Fatalf("view GetAll after the gate shut = %q, %v; want member/1", keys, err)
	}
	if _, err := gated.GetAll(); !errors.Is(err, errGateShut) {
		t.Fatalf("direct GetAll after the gate shut = %v; want the gate's refusal", err)
	}

	// An actual seal refuses the view through its pass.
	gate.sealed.Store(true)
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

// TestIndex_AdmittedViewRefusesForeignBatch checks a view whose batch is
// over another database refuses every call with ErrForeignBatch and
// touches neither database nor the batch.
func TestIndex_AdmittedViewRefusesForeignBatch(t *testing.T) {
	dbA, dbB := openPebble(t), openPebble(t)
	gate := &fakeGate{}
	idxA, err := New(dbA, "by_team", true, index.IndexValueTypeString, WithGate(gate))
	if err != nil {
		t.Fatalf("New A: %v", err)
	}
	idxB, err := New(dbB, "by_team", true, index.IndexValueTypeString)
	if err != nil {
		t.Fatalf("New B: %v", err)
	}
	if err := idxA.Put([]byte("member/1"), []byte("red")); err != nil {
		t.Fatalf("Put A: %v", err)
	}
	if err := idxB.Put([]byte("member/9"), []byte("blue")); err != nil {
		t.Fatalf("Put B: %v", err)
	}
	foreign := dbB.NewIndexedBatch()
	defer func() { _ = foreign.Close() }()
	pass, err := gate.Enter()
	if err != nil {
		t.Fatalf("Enter: %v", err)
	}
	defer pass.Done()

	for _, p := range []Pass{pass, nil} {
		view := idxA.Admitted(p, foreign)
		for name, call := range map[string]func() error{
			"Get": func() error {
				_, err := view.Get([]byte("blue"))
				return err
			},
			"Put":    func() error { return view.Put([]byte("member/2"), []byte("green")) },
			"Delete": func() error { return view.Delete([]byte("member/1"), []byte("red")) },
			"Clear":  view.Clear,
		} {
			if err := call(); !errors.Is(err, ErrForeignBatch) {
				t.Errorf("view over a foreign batch (pass %v): %s = %v; want ErrForeignBatch", p != nil, name, err)
			}
		}
	}
	if foreign.Count() != 0 {
		t.Errorf("the foreign batch holds %d operations; want none", foreign.Count())
	}
	if keys, err := idxA.GetAll(); err != nil || len(keys) != 1 || string(keys[0]) != "member/1" {
		t.Errorf("A after the refused calls = %q, %v; want member/1", keys, err)
	}
	if keys, err := idxB.GetAll(); err != nil || len(keys) != 1 || string(keys[0]) != "member/9" {
		t.Errorf("B after the refused calls = %q, %v; want member/9", keys, err)
	}
}

// TestIndex_UnbatchedViewWriteRefusedAfterGateShut checks a view's pass,
// still live while the gate drains, carries its reads but never an
// unbatched, durable mutation: Put, Delete and Clear take an admission of
// their own, which the shut gate refuses, and write nothing. The same pass
// with the owner's batch still stages.
func TestIndex_UnbatchedViewWriteRefusedAfterGateShut(t *testing.T) {
	db := openPebble(t)
	gate := &fakeGate{}
	gated, err := New(db, "by_team", false, index.IndexValueTypeString, WithGate(gate))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := gated.Put([]byte("member/1"), []byte("red")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	pass, err := gate.Enter()
	if err != nil {
		t.Fatalf("Enter: %v", err)
	}
	defer pass.Done()
	view := gated.Admitted(pass, nil)
	gate.shut.Store(true)

	for name, call := range map[string]func() error{
		"Put":    func() error { return view.Put([]byte("member/2"), []byte("blue")) },
		"Delete": func() error { return view.Delete([]byte("member/1"), []byte("red")) },
		"Clear":  view.Clear,
	} {
		if err := call(); !errors.Is(err, errGateShut) {
			t.Errorf("unbatched view %s after the gate shut = %v; want the gate's refusal", name, err)
		}
	}
	if keys, err := view.GetAll(); err != nil || len(keys) != 1 || string(keys[0]) != "member/1" {
		t.Errorf("view GetAll after the refused writes = %q, %v; want member/1 alone", keys, err)
	}

	batch := db.NewIndexedBatch()
	defer func() { _ = batch.Close() }()
	if err := gated.Admitted(pass, batch).Put([]byte("member/3"), []byte("green")); err != nil {
		t.Fatalf("batched view Put after the gate shut: %v", err)
	}
	if batch.Count() == 0 {
		t.Error("batched view Put staged nothing in the owner's batch")
	}
}

// refusingPass is a pass whose reads are admitted and whose writes are
// refused with err.
type refusingPass struct{ err error }

func (p refusingPass) Readable() error { return nil }
func (p refusingPass) Writable() error { return p.err }
func (p refusingPass) Done()           {}

// TestIndex_UngatedUnbatchedViewWriteUsesPass checks an index without a
// gate: an unbatched mutation of a view runs under the view's pass, so a
// pass whose Writable refuses refuses Put, Delete and Clear and nothing
// reaches the database.
func TestIndex_UngatedUnbatchedViewWriteUsesPass(t *testing.T) {
	db := openPebble(t)
	ungated, err := New(db, "by_team", false, index.IndexValueTypeString)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := ungated.Put([]byte("member/1"), []byte("red")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	view := ungated.Admitted(refusingPass{err: errEpisode}, nil)

	for name, call := range map[string]func() error{
		"Put":    func() error { return view.Put([]byte("member/2"), []byte("blue")) },
		"Delete": func() error { return view.Delete([]byte("member/1"), []byte("red")) },
		"Clear":  view.Clear,
	} {
		if err := call(); !errors.Is(err, errEpisode) {
			t.Errorf("unbatched view %s under a pass refusing writes = %v; want the pass's refusal", name, err)
		}
	}
	if keys, err := ungated.GetAll(); err != nil || len(keys) != 1 || string(keys[0]) != "member/1" {
		t.Errorf("GetAll after the refused writes = %q, %v; want member/1 alone", keys, err)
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

// TestIndex_AdmittedWithoutOwnLivePassTakesTheGate checks a view Admitted
// returns for a nil pass, a pass another gate admitted, or one of the
// index's own passes whose Done has run gets no ungated standing: each of
// its calls enters the index's gate, so a shut gate refuses it, and a
// call through an open gate takes and releases one admission (#1821).
func TestIndex_AdmittedWithoutOwnLivePassTakesTheGate(t *testing.T) {
	other := &fakeGate{}
	foreign, err := other.Enter()
	if err != nil {
		t.Fatalf("Enter: %v", err)
	}
	defer foreign.Done()
	for name, pass := range map[string]func(own *fakeGate) Pass{
		"nil":     func(*fakeGate) Pass { return nil },
		"foreign": func(*fakeGate) Pass { return foreign },
		"ended": func(own *fakeGate) Pass {
			p, err := own.Enter()
			if err != nil {
				t.Fatalf("Enter: %v", err)
			}
			p.Done()
			return p
		},
	} {
		t.Run(name, func(t *testing.T) {
			gate := &fakeGate{}
			gated, err := New(openPebble(t), "by_team", false, index.IndexValueTypeString, WithGate(gate))
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			view := gated.Admitted(pass(gate), nil)
			entered := gate.entered.Load()
			if err := view.Put([]byte("member/1"), []byte("red")); err != nil {
				t.Fatalf("view Put through an open gate: %v", err)
			}
			if got := gate.entered.Load() - entered; got != 1 {
				t.Fatalf("view Put entered the gate %d times; want 1", got)
			}

			gate.shut.Store(true)
			for call, fn := range map[string]func() error{
				"Put":    func() error { return view.Put([]byte("member/2"), []byte("blue")) },
				"Delete": func() error { return view.Delete([]byte("member/1"), []byte("red")) },
				"Clear":  view.Clear,
				"Get": func() error {
					_, err := view.Get([]byte("red"))
					return err
				},
				"Scan": func() error {
					_, err := view.Scan(nil, nil)
					return err
				},
				"GetAll": func() error {
					_, err := view.GetAll()
					return err
				},
			} {
				if err := fn(); !errors.Is(err, errGateShut) {
					t.Errorf("%s view %s through a shut gate = %v; want the gate's refusal", name, call, err)
				}
			}
		})
	}
}

// TestIndex_WriteRefusedAfterSealedEpisodeEnded checks every change an
// index call makes runs the pass's write check immediately before it
// writes: a call admitted before a sealed episode that began and ended
// while it was in flight (its reads admitted again, its writes never)
// writes nothing, direct or through an admitted view (#1821).
func TestIndex_WriteRefusedAfterSealedEpisodeEnded(t *testing.T) {
	for _, unique := range []bool{false, true} {
		db := openPebble(t)
		gate := &fakeGate{}
		gated, err := New(db, "by_team", unique, index.IndexValueTypeString, WithGate(gate))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		plain, err := New(db, "by_team", unique, index.IndexValueTypeString)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := plain.Put([]byte("member/1"), []byte("red")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		pass, err := gate.Enter()
		if err != nil {
			t.Fatalf("Enter: %v", err)
		}
		view := gated.Admitted(pass, nil)
		gate.episodeEnded.Store(true)

		for name, call := range map[string]func() error{
			"Put":         func() error { return gated.Put([]byte("member/2"), []byte("blue")) },
			"Delete":      func() error { return gated.Delete([]byte("member/1"), []byte("red")) },
			"Clear":       gated.Clear,
			"view Put":    func() error { return view.Put([]byte("member/3"), []byte("green")) },
			"view Delete": func() error { return view.Delete([]byte("member/1"), []byte("red")) },
			"view Clear":  view.Clear,
		} {
			if err := call(); !errors.Is(err, errEpisode) {
				t.Errorf("unique=%v %s after a sealed episode ended = %v; want the write check's refusal", unique, name, err)
			}
		}
		// Reads are admitted again once the episode has ended.
		if keys, err := gated.Get([]byte("red")); err != nil || len(keys) != 1 {
			t.Errorf("unique=%v Get after the episode = %q, %v; want member/1", unique, keys, err)
		}
		pass.Done()
		all, err := plain.GetAll()
		if err != nil || len(all) != 1 || string(all[0]) != "member/1" {
			t.Errorf("unique=%v key set after the refused writes = %q, %v; want only member/1", unique, all, err)
		}
	}
}

// TestIndex_GetAllChecksAfterSort checks GetAll's final seal check runs
// after it sorts the keys, immediately before it returns them: a seal that
// lands during the sort refuses the call with no keys (#1821).
func TestIndex_GetAllChecksAfterSort(t *testing.T) {
	gate := &fakeGate{}
	gated, err := New(openPebble(t), "by_team", false, index.IndexValueTypeString, WithGate(gate))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for _, k := range []string{"member/2", "member/1"} {
		if err := gated.Put([]byte(k), []byte("red")); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	getAllSortedHook = func() { gate.sealed.Store(true) }
	defer func() { getAllSortedHook = nil }()
	keys, err := gated.GetAll()
	if !errors.Is(err, errGateShut) || len(keys) != 0 {
		t.Fatalf("GetAll sealed during its sort = %q, %v; want no keys and the pass's refusal", keys, err)
	}
}

// TestIndex_AdmittedBatchStagesWrites checks a view Admitted returns over
// a caller's indexed batch reads through the batch and stages its writes
// into it: nothing reaches the database until the caller commits, and a
// batch the caller drops leaves the database as it was (#1821).
func TestIndex_AdmittedBatchStagesWrites(t *testing.T) {
	db := openPebble(t)
	idx, err := New(db, "by_team", true, index.IndexValueTypeString)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := idx.Put([]byte("member/1"), []byte("red")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	dropped := db.NewIndexedBatch()
	view := idx.Admitted(nil, dropped)
	if err := view.Delete([]byte("member/1"), []byte("red")); err != nil {
		t.Fatalf("view Delete: %v", err)
	}
	// The unique check reads the staged delete: red is free in the batch.
	if err := view.Put([]byte("member/2"), []byte("red")); err != nil {
		t.Fatalf("view Put over the staged delete: %v", err)
	}
	if keys, err := view.Get([]byte("red")); err != nil || len(keys) != 1 || string(keys[0]) != "member/2" {
		t.Fatalf("view Get = %q, %v; want member/2 from the batch", keys, err)
	}
	if keys, err := idx.Get([]byte("red")); err != nil || len(keys) != 1 || string(keys[0]) != "member/1" {
		t.Fatalf("database Get before the commit = %q, %v; want member/1", keys, err)
	}
	_ = dropped.Close()
	if keys, err := idx.Get([]byte("red")); err != nil || len(keys) != 1 || string(keys[0]) != "member/1" {
		t.Fatalf("database Get after the batch was dropped = %q, %v; want member/1", keys, err)
	}

	committed := db.NewIndexedBatch()
	if err := idx.Admitted(nil, committed).Clear(); err != nil {
		t.Fatalf("view Clear: %v", err)
	}
	if all, err := idx.GetAll(); err != nil || len(all) != 1 {
		t.Fatalf("database GetAll before the commit = %q, %v; want member/1", all, err)
	}
	if err := committed.Commit(nil); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if all, err := idx.GetAll(); err != nil || len(all) != 0 {
		t.Fatalf("database GetAll after the committed clear = %q, %v; want none", all, err)
	}
}

// TestIndex_AdmittedViewReportsTextEncoding checks the admitted view
// reports the underlying index's text encoding: index.TextEncodingOf reads
// TextEncodingVersion through both handles of an ordered text index.
func TestIndex_AdmittedViewReportsTextEncoding(t *testing.T) {
	db := openPebble(t)
	idx, err := NewWithConfig(db, "by_team", index.IndexConfig{ValueType: index.IndexValueTypeString, TextEncoding: index.TextEncodingVersion})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}
	batch := db.NewIndexedBatch()
	defer func() { _ = batch.Close() }()
	direct, viewed := index.TextEncodingOf(idx), index.TextEncodingOf(idx.Admitted(refusingPass{}, batch))
	if direct != index.TextEncodingVersion || viewed != direct {
		t.Fatalf("TextEncodingOf: index %d, admitted view %d; want both %d", direct, viewed, index.TextEncodingVersion)
	}
}

// TestIndex_BatchedClearIsOneMutation checks a Clear staged in a caller's
// batch writes one range deletion after its write check: however many
// entries the index holds, the batch gains a single operation, and a pass
// refusing writes leaves the batch untouched.
func TestIndex_BatchedClearIsOneMutation(t *testing.T) {
	db := openPebble(t)
	idx, err := New(db, "by_team", false, index.IndexValueTypeString)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for i := 0; i < 3*gateStride; i++ {
		if err := idx.Put([]byte(fmt.Sprintf("member/%04d", i)), []byte("red")); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}

	// A batched clear reads no key of the index: its memory does not grow
	// with the index's size.
	iterated := 0
	clearIterHook = func() { iterated++ }
	defer func() { clearIterHook = nil }()

	refused := db.NewIndexedBatch()
	defer func() { _ = refused.Close() }()
	if err := idx.Admitted(refusingPass{err: errEpisode}, refused).Clear(); !errors.Is(err, errEpisode) {
		t.Fatalf("batched Clear under a pass refusing writes = %v; want the pass's refusal", err)
	}
	if n := refused.Count(); n != 0 {
		t.Fatalf("refused batched Clear staged %d operations; want none", n)
	}

	batch := db.NewIndexedBatch()
	defer func() { _ = batch.Close() }()
	view := idx.Admitted(refusingPass{}, batch)
	if err := view.Clear(); err != nil {
		t.Fatalf("batched Clear: %v", err)
	}
	if n := batch.Count(); n != 1 {
		t.Fatalf("batched Clear staged %d operations; want one range deletion", n)
	}
	if iterated != 0 {
		t.Fatalf("batched Clear opened %d key iterators; want none", iterated)
	}
	if keys, err := view.GetAll(); err != nil || len(keys) != 0 {
		t.Fatalf("view GetAll after the staged Clear = %d keys, %v; want none", len(keys), err)
	}
}
