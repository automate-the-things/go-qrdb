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

package store

import (
	"context"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestPebbleStateMachine_IndexCreate_NameRangesRefusesSharedRanges
// (go-qrdb#2753) proves a create carrying IndexCreateOptions.NameRanges of a
// new index whose key range it shares with a held index is refused as a
// conflict naming the held index, in both directions, and publishes nothing;
// a create without the flag applies as the release before applies it; a
// name extended without ':' is no collision; a re-create of a held index is
// not refused.
func TestPebbleStateMachine_IndexCreate_NameRangesRefusesSharedRanges(t *testing.T) {
	s := NewPebbleStateMachine(nil)
	if _, err := s.Open(context.Background(), t.TempDir(), nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	steps := []struct {
		name       string
		nameRanges bool
		refused    bool
		names      string
	}{
		{name: "a", nameRanges: true},
		{name: "a:b", nameRanges: true, refused: true, names: `"a"`},
		{name: "ab", nameRanges: true},
		{name: "x:y", nameRanges: true},
		{name: "x", nameRanges: true, refused: true, names: `"x:y"`},
		{name: "a:c", nameRanges: false},
		{name: "a", nameRanges: true},
	}
	for i, step := range steps {
		cmd, err := protocol.EncodeIndexCreateOpts(step.name, "n", protocol.IndexCreateOptions{NameRanges: step.nameRanges})
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		_, had := s.indexes[step.name]
		res := applyExtEntries(t, s, []sm.Entry{{Index: uint64(10 + i), Cmd: cmd}})[0]
		if got := isConflict(res.Data); got != step.refused {
			t.Fatalf("create %q (NameRanges %v): result %+v, refused %v, want %v", step.name, step.nameRanges, res, got, step.refused)
		}
		_, holds := s.indexes[step.name]
		if step.refused {
			if !had && holds {
				t.Fatalf("refused create %q published the index", step.name)
			}
			if !strings.Contains(string(res.Data), step.names) {
				t.Fatalf("refusal %q does not name the held index %s", res.Data, step.names)
			}
			continue
		}
		if !holds {
			t.Fatalf("create %q was applied but holds no index", step.name)
		}
	}
}

// TestPebbleStateMachine_IndexCreate_NameRangesRefusesAReplacement proves a
// create carrying IndexCreateOptions.NameRangesRebuild that would rebuild a
// held index sharing its key range with another held index is refused before
// anything is cleared, and applies once the other index is dropped; and that
// one carrying NameRanges alone rebuilds, clearing entries of the other, as
// the releases that have only that flag do.
func TestPebbleStateMachine_IndexCreate_NameRangesRefusesAReplacement(t *testing.T) {
	for _, pair := range [][2]string{{"a", "a:b"}, {"a:b", "a"}} {
		name, other := pair[0], pair[1]
		for label, opts := range map[string]protocol.IndexCreateOptions{
			"key order":        {KeyOrder: true, Catalog: true},
			"key order record": {KeyOrder: true, KeyOrderRecord: true, Catalog: true},
			"numeric":          {Numeric: true, Catalog: true},
			"rescope":          {KeyPrefix: "u/", Rescope: true, Catalog: true},
			"unique strict":    {KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true, Catalog: true},
		} {
			t.Run(name+" "+label, func(t *testing.T) {
				var s *PebbleStateMachine
				next := uint64(1)
				apply := func(cmd []byte, err error) sm.Result {
					t.Helper()
					if err != nil {
						t.Fatalf("encode: %v", err)
					}
					next++
					return applyExtEntries(t, s, []sm.Entry{{Index: next, Cmd: cmd}})[0]
				}
				whole := func(when string) {
					t.Helper()
					for _, n := range []string{"a", "a:b"} {
						for _, v := range []string{"x", "b:y"} {
							keys, err := s.indexes[n].Get([]byte(v))
							if err != nil || len(keys) == 0 {
								t.Fatalf("%s: index %q answers %q with %q (%v), want its record", when, n, v, keys, err)
							}
						}
					}
				}

				// The strict create rebuilds an ordered unique index no strict
				// create built; the others a raw-encoded text index.
				held := protocol.IndexCreateOptions{}
				if opts.UniqueStrict {
					held = protocol.IndexCreateOptions{Unique: true, KeyOrder: true, KeyOrderRecord: true, Catalog: true}
				}
				open := func() {
					t.Helper()
					opened := NewPebbleStateMachine(nil)
					if _, err := opened.Open(context.Background(), t.TempDir(), nil); err != nil {
						t.Fatalf("Open: %v", err)
					}
					t.Cleanup(func() { _ = opened.Close(context.Background()) })
					s, next = opened, 1
					apply(kv.EncodePut([]byte("u/1"), []byte(`{"n":"x"}`)))
					apply(kv.EncodePut([]byte("u/2"), []byte(`{"n":"b:y"}`)))
					apply(protocol.EncodeIndexCreateOpts("a", "n", held))
					apply(protocol.EncodeIndexCreateOpts("a:b", "n", held))
					// The create of "a:b" cleared the entry of "a" for "b:y".
					apply(kv.EncodePut([]byte("u/2"), []byte(`{"n":"b:y"}`)))
					whole("before the rebuild")
				}

				opts.NameRanges = true
				open()
				if res := apply(protocol.EncodeIndexCreateOpts(name, "n", opts)); len(res.Data) != 0 {
					t.Fatalf("rebuild of %q with NameRanges alone: result %q, want it applied", name, res.Data)
				}
				// The value of the other index whose entry lies in the range.
				lost := map[string]string{"a:b": "x", "a": "b:y"}[other]
				if keys, err := s.indexes[other].Get([]byte(lost)); err != nil || len(keys) != 0 {
					t.Fatalf("rebuild of %q with NameRanges alone: index %q answers %q with %q (%v), want its entry cleared", name, other, lost, keys, err)
				}

				opts.NameRangesRebuild = true
				open()
				res := apply(protocol.EncodeIndexCreateOpts(name, "n", opts))
				if want := protocol.EncodeAppError(protocol.AppErrorConflict, index.NameRangeReplaceMessage(name, other)); string(res.Data) != string(want) {
					t.Fatalf("rebuild of %q beside %q: result %q, want %q", name, other, res.Data, want)
				}
				whole("after the refused rebuild")

				apply(protocol.EncodeIndexDropOpts(other, protocol.IndexDropOptions{Catalog: true}))
				if res := apply(protocol.EncodeIndexCreateOpts(name, "n", opts)); len(res.Data) != 0 {
					t.Fatalf("rebuild of %q after the drop of %q: result %q, want it applied", name, other, res.Data)
				}
			})
		}
	}
}

// TestPebbleStateMachine_IndexCreate_NameRangesRebuildNamesTheLeast proves
// every refused rebuild of an index sharing its range with several others
// names the least of them.
func TestPebbleStateMachine_IndexCreate_NameRangesRebuildNamesTheLeast(t *testing.T) {
	s := NewPebbleStateMachine(nil)
	if _, err := s.Open(context.Background(), t.TempDir(), nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	next := uint64(1)
	apply := func(name string, opts protocol.IndexCreateOptions) sm.Result {
		t.Helper()
		cmd, err := protocol.EncodeIndexCreateOpts(name, "n", opts)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		next++
		return applyExtEntries(t, s, []sm.Entry{{Index: next, Cmd: cmd}})[0]
	}
	for _, name := range []string{"a:d", "a", "a:c", "a:b", "a:e"} {
		apply(name, protocol.IndexCreateOptions{})
	}
	want := protocol.EncodeAppError(protocol.AppErrorConflict, index.NameRangeReplaceMessage("a", "a:b"))
	for range 50 {
		if res := apply("a", protocol.IndexCreateOptions{Numeric: true, NameRangesRebuild: true}); string(res.Data) != string(want) {
			t.Fatalf("rebuild of \"a\": result %q, want %q", res.Data, want)
		}
	}
}
