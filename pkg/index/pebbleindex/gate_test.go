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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

// errGateShut is the refusal fakeGate returns while shut.
var errGateShut = errors.New("gate shut")

// fakeGate refuses with errGateShut while shut is set.
type fakeGate struct{ shut bool }

func (g *fakeGate) Check() error {
	if g.shut {
		return errGateShut
	}
	return nil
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

		gate.shut = true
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
	idx, err := New(openPebble(t), "by_team", false, index.IndexValueTypeString, WithGate(&fakeGate{shut: true}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_ = idx.Close()
	var closed *index.ClosedError
	if _, err := idx.Get([]byte("red")); !errors.As(err, &closed) {
		t.Fatalf("Get on a closed gated index = %v; want *index.ClosedError", err)
	}
}
