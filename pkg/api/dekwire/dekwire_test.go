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

package dekwire

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
)

func TestNamedKeyConversions(t *testing.T) {
	created := time.Unix(100, 0).UTC()
	disabled := created.Add(time.Hour)
	st := &dek.Status{
		TenantID: "acme", KeyName: "payments", Algorithm: dek.Algorithm, Current: 2, DisabledAt: &disabled,
		Versions: []dek.VersionInfo{
			{Version: 1, CreatedAt: created, ProviderID: "old", KeyRef: "acme-old"},
			{Version: 2, CreatedAt: created.Add(time.Minute), ProviderID: "software", KeyRef: "acme"},
		},
	}
	ki := KeyInfoOf(st)
	if ki.Name != "payments" || ki.TenantID != "acme" || ki.Current != 2 || !ki.CreatedAt.Equal(created) ||
		ki.ProviderID != "software" || ki.KeyRef != "acme" || ki.DisabledAt == nil || ki.DestroyedAt != nil {
		t.Fatalf("KeyInfoOf = %+v, want version 1's creation and the current version's KEK", ki)
	}
	if k := Key(ki); k.Name != "payments" || k.CurrentVersion != 2 || !k.CreatedAt.Equal(created) || k.DisabledAt == nil || k.KeyRef != "acme" {
		t.Fatalf("Key = %+v", k)
	}
	if p := KeyProto(ki); p.GetName() != "payments" || p.GetCreatedAtUnix() != 100 || p.GetDisabledAtUnix() != disabled.Unix() ||
		p.GetDestroyedAtUnix() != 0 || p.GetProviderId() != "software" {
		t.Fatalf("KeyProto = %v", p)
	}
	// An unknown creation time is 0 on the wire, not year 1's seconds.
	if p := KeyProto(dek.KeyInfo{Name: "x"}); p.GetCreatedAtUnix() != 0 {
		t.Fatalf("KeyProto zero CreatedAt = %d, want 0", p.GetCreatedAtUnix())
	}
	if l := ListKeysProto([]dek.KeyInfo{ki}); len(l.GetKeys()) != 1 || l.GetKeys()[0].GetName() != "payments" {
		t.Fatalf("ListKeysProto = %v", l)
	}
	raw, err := json.Marshal(ListKeys(nil))
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != `{"keys":[]}` {
		t.Fatalf("ListKeys(nil) encodes %s, want an empty list", raw)
	}
	if l := ListKeysProto(nil); l.GetKeys() == nil {
		t.Fatal("ListKeysProto(nil).Keys is nil")
	}
	if l := ListKeys([]dek.KeyInfo{ki}); len(l.Keys) != 1 || l.Keys[0].Name != "payments" || l.Keys[0].CurrentVersion != 2 {
		t.Fatalf("ListKeys = %+v, want the one payments key at version 2", l)
	}
	destroyed := disabled.Add(time.Hour)
	if p := KeyProto(dek.KeyInfo{Name: "gone", DisabledAt: &disabled, DestroyedAt: &destroyed}); p.GetDestroyedAtUnix() != destroyed.Unix() {
		t.Fatalf("KeyProto destroyed = %d, want %d", p.GetDestroyedAtUnix(), destroyed.Unix())
	}
}

func TestStatusCarriesEveryVersion(t *testing.T) {
	created := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	retired := created.Add(time.Hour)
	got := Status(&dek.Status{
		TenantID:  "acme",
		Algorithm: dek.Algorithm,
		Current:   2,
		Versions: []dek.VersionInfo{
			{Version: 1, CreatedAt: created, RetiredAt: &retired},
			{Version: 2, CreatedAt: created},
		},
	})
	if got.TenantID != "acme" || got.CurrentVersion != 2 || got.Algorithm != dek.Algorithm || len(got.Versions) != 2 {
		t.Fatalf("Status = %+v", got)
	}
	if got.Versions[0].RetiredAt == nil || !got.Versions[0].RetiredAt.Equal(retired) || got.Versions[1].RetiredAt != nil {
		t.Fatalf("versions = %+v", got.Versions)
	}
}

// TestEmptyStatusEncodesAnEmptyList: a tenant with no keyring yet must
// encode versions as [], which JSON clients iterate without a nil check.
func TestEmptyStatusEncodesAnEmptyList(t *testing.T) {
	raw, err := json.Marshal(Status(&dek.Status{TenantID: "acme", Algorithm: dek.Algorithm}))
	if err != nil {
		t.Fatal(err)
	}
	if want := `"versions":[]`; !json.Valid(raw) || !strings.Contains(string(raw), want) {
		t.Fatalf("encoded %s, want it to contain %s", raw, want)
	}
}

func TestResultConversions(t *testing.T) {
	if e := Encrypt(&dek.Sealed{Ciphertext: []byte("c"), Version: 3}); string(e.Ciphertext) != "c" || e.Version != 3 {
		t.Fatalf("Encrypt = %+v", e)
	}
	if d := Decrypt(&dek.Opened{Plaintext: []byte("p"), Version: 2}); string(d.Plaintext) != "p" || d.Version != 2 {
		t.Fatalf("Decrypt = %+v", d)
	}
	if r := Rewrap(&dek.Rewrapped{Ciphertext: []byte("n"), FromVersion: 1, ToVersion: 4}); string(r.Ciphertext) != "n" || r.FromVersion != 1 || r.ToVersion != 4 {
		t.Fatalf("Rewrap = %+v", r)
	}
}

func TestStatusProtoCarriesRetirement(t *testing.T) {
	created := time.Unix(100, 0)
	retired := time.Unix(200, 0)
	got := StatusProto(&dek.Status{TenantID: "acme", Algorithm: dek.Algorithm, Current: 2, Versions: []dek.VersionInfo{
		{Version: 1, CreatedAt: created, RetiredAt: &retired},
		{Version: 2, CreatedAt: created},
	}})
	if got.GetCurrentVersion() != 2 || got.GetVersions()[0].GetRetiredAtUnix() != 200 || got.GetVersions()[1].GetRetiredAtUnix() != 0 {
		t.Fatalf("StatusProto = %v", got)
	}
}

// TestStatusCarriesTheKeyNameAndLifecycleTimes: a named key's status carries
// its name and its disabled and destroyed times on both wires; the default
// keyring's carries none of them, and its JSON has no such key.
func TestStatusCarriesTheKeyNameAndLifecycleTimes(t *testing.T) {
	disabled := time.Unix(200, 0).UTC()
	destroyed := time.Unix(300, 0).UTC()
	named := &dek.Status{TenantID: "acme", KeyName: "payments", Algorithm: dek.Algorithm, Current: 1,
		DisabledAt: &disabled, DestroyedAt: &destroyed,
		Versions: []dek.VersionInfo{{Version: 1, CreatedAt: time.Unix(100, 0).UTC()}}}
	js := Status(named)
	if js.KeyName != "payments" || js.DisabledAt == nil || !js.DisabledAt.Equal(disabled) ||
		js.DestroyedAt == nil || !js.DestroyedAt.Equal(destroyed) {
		t.Fatalf("Status(named) = %+v, want payments disabled at 200 and destroyed at 300", js)
	}
	pb := StatusProto(named)
	if pb.GetKeyName() != "payments" || pb.GetDisabledAtUnix() != 200 || pb.GetDestroyedAtUnix() != 300 {
		t.Fatalf("StatusProto(named) = %v, want payments disabled at 200 and destroyed at 300", pb)
	}

	def := &dek.Status{TenantID: "acme", Algorithm: dek.Algorithm}
	if pb := StatusProto(def); pb.GetKeyName() != "" || pb.GetDisabledAtUnix() != 0 || pb.GetDestroyedAtUnix() != 0 {
		t.Fatalf("StatusProto(default) = %v, want no key name or lifecycle times", pb)
	}
	raw, err := json.Marshal(Status(def))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"key_name", "disabled_at", "destroyed_at"} {
		if strings.Contains(string(raw), `"`+f+`"`) {
			t.Errorf("default keyring status JSON %s carries %q", raw, f)
		}
	}
}
