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

package engine

import (
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestUniqueCheckConfig_NonStrictKeepsLegacyConfig proves a create without
// UniqueStrict compares through exactly the configuration the release before
// the flag used, {ValueType, CaseSensitive}, whatever else its options set;
// a unique create carrying the flag compares through the index's own.
func TestUniqueCheckConfig_NonStrictKeepsLegacyConfig(t *testing.T) {
	cases := []protocol.IndexCreateOptions{
		{Unique: true},
		{Unique: true, CaseInsensitive: true},
		{Unique: true, KeyOrder: true, KeyOrderRecord: true, KeyPrefix: "p/", Owner: "alice"},
		{Unique: true, Numeric: true},
		// A non-unique create whose flag survived: no uniqueness to check
		// strictly, so the legacy config applies.
		{UniqueStrict: true, KeyOrder: true, KeyOrderRecord: true},
	}
	for i, opts := range cases {
		valueType := IndexCreateValueType(opts)
		got := UniqueCheckConfig(indexConfigFor("db/idx", opts), valueType, opts)
		want := index.IndexConfig{ValueType: valueType, CaseSensitive: !opts.CaseInsensitive}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("case %d: non-strict create compared through %+v, want the legacy %+v", i, got, want)
		}
	}

	strict := protocol.IndexCreateOptions{Unique: true, UniqueStrict: true, KeyOrder: true, KeyOrderRecord: true, Owner: "alice"}
	full := indexConfigFor("db/idx", strict)
	if got := UniqueCheckConfig(full, IndexCreateValueType(strict), strict); !reflect.DeepEqual(got, full) {
		t.Fatalf("strict create compared through %+v, want the index's own config %+v", got, full)
	}
}

// TestUniqueCheckConfig_ReplayOfNonStrictCreatesMatchesLegacy replays one
// log of non-strict unique creates over one set of records through the
// legacy config path (the release before the flag) and through the path
// this release takes, and checks every create is refused or accepted alike,
// so members on either release, and a replay of an older log, agree.
func TestUniqueCheckConfig_ReplayOfNonStrictCreatesMatchesLegacy(t *testing.T) {
	records := []*service.KeyValue{
		{Key: []byte("db/u1"), Value: []byte(`{"email":"Ann@x","n":"1"}`)},
		{Key: []byte("db/u2"), Value: []byte(`{"email":"ann@x","n":"1.0"}`)},
		{Key: []byte("db/u3"), Value: []byte(`{"email":"bob@x","n":"2"}`)},
		{Key: []byte("db/p/u4"), Value: []byte(`{"email":"bob@x","n":"3"}`)},
		{Key: []byte("other/u5"), Value: []byte(`{"email":"bob@x"}`)},
	}
	type create struct {
		field string
		opts  protocol.IndexCreateOptions
	}
	log := []create{
		{"email", protocol.IndexCreateOptions{Unique: true, Rescope: true}},
		{"email", protocol.IndexCreateOptions{Unique: true, CaseInsensitive: true, KeyOrder: true, KeyOrderRecord: true}},
		{"email", protocol.IndexCreateOptions{Unique: true, KeyPrefix: "p/", Owner: "alice"}},
		{"n", protocol.IndexCreateOptions{Unique: true, Numeric: true, Rescope: true}},
		{"n", protocol.IndexCreateOptions{Unique: true, KeyOrder: true, KeyOrderRecord: true}},
	}
	scan := func() ([]*service.KeyValue, error) { return records, nil }
	refusedAny := false
	for i, c := range log {
		scope := ComposeIndexScope("db/idx", c.opts.KeyPrefix)
		valueType := IndexCreateValueType(c.opts)
		legacy := NewUniqueScopeCheck(c.field, scope, index.IndexConfig{ValueType: valueType, CaseSensitive: !c.opts.CaseInsensitive})
		current := NewUniqueScopeCheck(c.field, scope, UniqueCheckConfig(indexConfigFor("db/idx", c.opts), valueType, c.opts))
		want, err := legacy.ScanConflict(scan)
		if err != nil {
			t.Fatalf("entry %d: legacy scan: %v", i, err)
		}
		got, err := current.ScanConflict(scan)
		if err != nil {
			t.Fatalf("entry %d: current scan: %v", i, err)
		}
		if got != want {
			t.Fatalf("entry %d (%+v): this release refused=%v, the release before refused=%v", i, c.opts, got, want)
		}
		refusedAny = refusedAny || got
	}
	if !refusedAny {
		t.Fatal("no entry of the log was refused; the replay compares nothing")
	}
}
