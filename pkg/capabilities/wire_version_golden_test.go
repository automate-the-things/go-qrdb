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

package capabilities

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

// The capabilities golden fixture is the JSON document a node reports
// (Capabilities, wireVersion included) as the current encoder writes it.
//
// WireVersion's rule is that an additive change (a new field) keeps the
// version and a breaking one (a renamed, removed or retyped field) bumps it.
// So the guard is: every member of the fixture survives a decode and
// re-encode by current code with the same JSON value. A new member is
// allowed; a member whose name or encoding changed fails.
const (
	capabilitiesFormat     = "capabilities"
	capabilitiesVersionCst = "capabilities.WireVersion"
)

func goldenCapabilities() Capabilities {
	return Capabilities{
		Mode:              ModeRaft,
		WireVersion:       WireVersion,
		KV:                true,
		MVCC:              true,
		Transaction:       true,
		Batch:             true,
		Watch:             true,
		Lease:             true,
		Lock:              true,
		Index:             true,
		Cluster:           true,
		Backup:            true,
		Rebalance:         true,
		TimeSeries:        true,
		Vector:            true,
		SQL:               true,
		MySQL:             true,
		PostgreSQL:        true,
		Etcd:              true,
		FTS:               true,
		RAG:               true,
		UnencryptedAtRest: []string{"statemachine:vector"},
	}
}

// requireMembersKept fails when a member of want is missing from got or
// carries a different JSON value there.
func requireMembersKept(t *testing.T, path string, version uint64, want, got []byte) {
	t.Helper()
	var wantObj, gotObj map[string]json.RawMessage
	if err := json.Unmarshal(want, &wantObj); err != nil {
		t.Fatalf("golden fixture %s is not a JSON object: %v", path, err)
	}
	if err := json.Unmarshal(got, &gotObj); err != nil {
		t.Fatalf("encoded capabilities are not a JSON object: %v", err)
	}
	for name, w := range wantObj {
		g, ok := gotObj[name]
		if !ok {
			t.Fatalf("golden fixture %s (version %d): member %q is no longer encoded.\n%s\nwant:\n%s\ngot:\n%s",
				path, version, name, formatgolden.Advice(capabilitiesFormat, capabilitiesVersionCst), want, got)
		}
		if !bytes.Equal(w, g) {
			t.Fatalf("golden fixture %s (version %d): member %q encodes as %s, fixture has %s.\n%s",
				path, version, name, g, w, formatgolden.Advice(capabilitiesFormat, capabilitiesVersionCst))
		}
	}
}

// TestCapabilitiesGolden_Current guards the capabilities document at
// WireVersion: the fixture's members must all be written, unchanged, by
// the current encoder. A missing fixture for the current version is
// written only under make format-fixtures.
func TestCapabilitiesGolden_Current(t *testing.T) {
	got, err := json.Marshal(goldenCapabilities())
	if err != nil {
		t.Fatalf("marshal capabilities: %v", err)
	}
	path := formatgolden.Path(capabilitiesFormat, uint64(WireVersion), "json")
	if _, err := os.Stat(path); os.IsNotExist(err) {
		formatgolden.Current(t, capabilitiesFormat, capabilitiesVersionCst, uint64(WireVersion), "json", got)
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	requireMembersKept(t, path, uint64(WireVersion), want, got)
}

// TestCapabilitiesGolden_Fixtures reads every checked-in capabilities
// fixture with current code and re-encodes it: no member may be lost or
// change its encoding on the way through.
func TestCapabilitiesGolden_Fixtures(t *testing.T) {
	want := goldenCapabilities()
	for _, f := range formatgolden.Fixtures(t, capabilitiesFormat) {
		var c Capabilities
		if err := json.Unmarshal(f.Data, &c); err != nil {
			formatgolden.DecodeFailed(t, capabilitiesFormat, capabilitiesVersionCst, f, err)
		}
		field := func(name string, got, want any) {
			t.Helper()
			formatgolden.Field(t, capabilitiesFormat, capabilitiesVersionCst, f, name, got, want)
		}
		field("wireVersion", c.WireVersion, f.Version)
		field("mode", c.Mode, want.Mode)
		field("kv", c.KV, want.KV)
		field("transaction", c.Transaction, want.Transaction)
		field("watch", c.Watch, want.Watch)
		field("lease", c.Lease, want.Lease)
		field("timeSeries", c.TimeSeries, want.TimeSeries)
		field("vector", c.Vector, want.Vector)
		field("postgresql", c.PostgreSQL, want.PostgreSQL)
		field("etcd", c.Etcd, want.Etcd)
		field("fts", c.FTS, want.FTS)
		field("rag", c.RAG, want.RAG)
		field("unencryptedAtRest", c.UnencryptedAtRest, want.UnencryptedAtRest)

		again, err := json.Marshal(c)
		if err != nil {
			t.Fatalf("re-encode %s: %v", f.Path, err)
		}
		requireMembersKept(t, f.Path, f.Version, f.Data, again)
	}
}
