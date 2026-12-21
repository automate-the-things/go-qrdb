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
	"errors"
	"testing"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

// closingGate admits every call and closes its index on the way in: a
// Close that lands between a method's own closed check and its admission.
type closingGate struct{ idx *Index }

func (g *closingGate) Enter() (Pass, error) {
	_ = g.idx.Close()
	return refusingPass{}, nil
}

func (g *closingGate) Issued(Pass) bool { return false }

// keyMethods are the key-touching methods of idx, each reporting its error.
func keyMethods(idx index.Index) map[string]func() error {
	return map[string]func() error{
		"Put":    func() error { return idx.Put([]byte("member/2"), []byte("blue")) },
		"Delete": func() error { return idx.Delete([]byte("member/1"), []byte("red")) },
		"Clear":  idx.Clear,
		"Get": func() error {
			_, err := idx.Get([]byte("red"))
			return err
		},
		"Scan": func() error {
			_, err := idx.Scan(nil, nil)
			return err
		},
		"GetAll": func() error {
			_, err := idx.GetAll()
			return err
		},
	}
}

// TestIndex_CloseDuringAdmissionRefuses checks a Close that lands after a
// method's closed check, while its gate admits it, still refuses the call
// with a *index.ClosedError before it touches a key.
func TestIndex_CloseDuringAdmissionRefuses(t *testing.T) {
	for _, name := range []string{"Put", "Delete", "Clear", "Get", "Scan", "GetAll"} {
		t.Run(name, func(t *testing.T) {
			db := openPebble(t)
			plain, err := New(db, "by_team", false, index.IndexValueTypeString)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if err := plain.Put([]byte("member/1"), []byte("red")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			gate := &closingGate{}
			gated, err := New(db, "by_team", false, index.IndexValueTypeString, WithGate(gate))
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			gate.idx = gated
			var closed *index.ClosedError
			if err := keyMethods(gated)[name](); !errors.As(err, &closed) || closed.Name != "by_team" {
				t.Fatalf("%s on an index closed during its admission = %v; want *index.ClosedError for by_team", name, err)
			}
			keys, err := plain.GetAll()
			if err != nil || len(keys) != 1 || string(keys[0]) != "member/1" {
				t.Fatalf("GetAll after the refused %s = %q, %v; want member/1 alone", name, keys, err)
			}
		})
	}
}

// TestIndex_SealedPassRefusesBeforeAnyKey checks a gate that admits a call
// whose pass already refuses reads: every key-touching method returns the
// pass's refusal unchanged and the key set is untouched.
func TestIndex_SealedPassRefusesBeforeAnyKey(t *testing.T) {
	db := openPebble(t)
	plain, err := New(db, "by_team", false, index.IndexValueTypeString)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := plain.Put([]byte("member/1"), []byte("red")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	gate := &fakeGate{}
	gate.sealed.Store(true)
	gated, err := New(db, "by_team", false, index.IndexValueTypeString, WithGate(gate))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for name, call := range keyMethods(gated) {
		if err := call(); !errors.Is(err, errGateShut) || errors.Unwrap(err) != nil {
			t.Errorf("%s under a pass refusing reads = %v; want the pass's refusal unchanged", name, err)
		}
	}
	if gate.entered.Load() != 6 || gate.done.Load() != 6 {
		t.Errorf("gate entered %d, done %d; want each of the 6 calls admitted and released", gate.entered.Load(), gate.done.Load())
	}
	keys, err := plain.GetAll()
	if err != nil || len(keys) != 1 || string(keys[0]) != "member/1" {
		t.Fatalf("GetAll after the refused calls = %q, %v; want member/1 alone", keys, err)
	}
}

// TestIndex_ClosedViewRefuses checks an admitted view of a closed index
// refuses every key-touching method, batched or not, and that closing the
// view closes its index.
func TestIndex_ClosedViewRefuses(t *testing.T) {
	db := openPebble(t)
	idx, err := New(db, "by_team", false, index.IndexValueTypeString)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	batch := db.NewIndexedBatch()
	defer func() { _ = batch.Close() }()
	unbatched := idx.Admitted(refusingPass{}, nil)
	batched := idx.Admitted(refusingPass{}, batch)
	if err := unbatched.Close(); err != nil {
		t.Fatalf("view Close: %v", err)
	}
	var closed *index.ClosedError
	if _, err := idx.Get([]byte("red")); !errors.As(err, &closed) {
		t.Fatalf("index Get after its view closed = %v; want *index.ClosedError", err)
	}
	for kind, view := range map[string]index.Index{"unbatched": unbatched, "batched": batched} {
		for name, call := range keyMethods(view) {
			if err := call(); !errors.As(err, &closed) || closed.Name != "by_team" {
				t.Errorf("%s view %s on a closed index = %v; want *index.ClosedError for by_team", kind, name, err)
			}
		}
	}
	if batch.Count() != 0 {
		t.Errorf("batch holds %d mutations after the refused calls; want none", batch.Count())
	}
}

// TestKeyRange_BoundsOneIndex checks KeyRange spans every key an index
// writes and no key of an index whose name extends it.
func TestKeyRange_BoundsOneIndex(t *testing.T) {
	db := openPebble(t)
	for _, name := range []string{"by_team", "by_teams"} {
		idx, err := New(db, name, false, index.IndexValueTypeString)
		if err != nil {
			t.Fatalf("New %s: %v", name, err)
		}
		for _, k := range []string{"member/1", "member/2"} {
			if err := idx.Put([]byte(k), []byte("red")); err != nil {
				t.Fatalf("Put %s %s: %v", name, k, err)
			}
		}
	}
	start, end := KeyRange("by_team")
	iter, err := db.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		t.Fatalf("NewIter: %v", err)
	}
	n := 0
	for iter.First(); iter.Valid(); iter.Next() {
		n++
	}
	if err := iter.Close(); err != nil {
		t.Fatalf("iter Close: %v", err)
	}
	if n != 2 {
		t.Fatalf("KeyRange(by_team) holds %d keys; want the 2 of by_team and none of by_teams", n)
	}
}
