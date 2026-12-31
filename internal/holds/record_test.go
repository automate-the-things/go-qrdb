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

package holds

import (
	"errors"
	"strings"
	"testing"
	"time"
)

var placedAt = time.Date(2026, 12, 23, 10, 30, 0, 5, time.UTC)

func testRecord(kind, target, source string) Record {
	return Record{
		ID:                ID{Kind: kind, Target: target, Source: source},
		Reason:            "unpaid",
		Reference:         "ticket 7",
		RequestedBy:       "ada",
		RequestedByTenant: "ops",
		PlacedAt:          placedAt,
	}
}

func mustKey(t *testing.T, id ID) string {
	t.Helper()
	key, err := id.Key()
	if err != nil {
		t.Fatalf("Key(%+v): %v", id, err)
	}
	return key
}

func TestKey_RoundTripsAndConfinesTheTarget(t *testing.T) {
	ids := []ID{
		{Kind: "tenant", Target: "acme", Source: "billing"},
		{Kind: "tenant", Target: "acme/billing", Source: "x"},
		{Kind: "tenant", Target: "acme", Source: "billing/x"},
		{Kind: "tenant/acme", Target: "billing", Source: "x"},
		{Kind: "tenant", Target: "acme%2Fbilling", Source: "x"},
		{Kind: "tenant", Target: "../..", Source: "x"},
		{Kind: "tenant", Target: "acme2", Source: "billing"},
		{Kind: "peer", Target: "höst name\x00\n", Source: "+ops&"},
	}
	seen := make(map[string]ID)
	for _, id := range ids {
		key := mustKey(t, id)
		if !strings.HasPrefix(key, KeyPrefix) {
			t.Errorf("Key(%+v) = %q, not under %q", id, key, KeyPrefix)
		}
		if other, dup := seen[key]; dup {
			t.Errorf("%+v and %+v share the key %q", id, other, key)
		}
		seen[key] = id
		got, err := ParseKey(key)
		if err != nil {
			t.Errorf("ParseKey(%q): %v", key, err)
		} else if got != id {
			t.Errorf("ParseKey(%q) = %+v, want %+v", key, got, id)
		}
	}

	// A target's prefix reaches its own holds and no other target's.
	for _, owner := range ids {
		prefix, err := TargetPrefix(owner.Kind, owner.Target)
		if err != nil {
			t.Fatalf("TargetPrefix(%+v): %v", owner, err)
		}
		for key, id := range seen {
			own := id.Kind == owner.Kind && id.Target == owner.Target
			if strings.HasPrefix(key, prefix) != own {
				t.Errorf("prefix %q reaches %q = %v, want %v", prefix, key, !own, own)
			}
		}
	}

	for _, tc := range []struct {
		id    ID
		field string
	}{
		{ID{Target: "acme", Source: "billing"}, "kind"},
		{ID{Kind: "tenant", Source: "billing"}, "target"},
		{ID{Kind: "tenant", Target: "acme"}, "source"},
		{ID{Kind: "tenant", Target: "acme\xff", Source: "billing"}, "target"},
	} {
		_, err := tc.id.Key()
		var invalid *InvalidFieldError
		if !errors.As(err, &invalid) || invalid.Field != tc.field {
			t.Errorf("Key(%+v) error = %v, want an InvalidFieldError of %q", tc.id, err, tc.field)
		}
	}

	for _, key := range []string{
		"",
		"holds/tenant/acme/billing",
		KeyPrefix,
		KeyPrefix + "tenant/acme",
		KeyPrefix + "tenant/acme/billing/x",
		KeyPrefix + "tenant//billing",
		KeyPrefix + "tenant/acme/%zz",
		KeyPrefix + "tenant/%61cme/billing",
		KeyPrefix + "tenant/acme%2fx/billing",
	} {
		_, err := ParseKey(key)
		var malformed *MalformedKeyError
		if !errors.As(err, &malformed) || malformed.Key != key {
			t.Errorf("ParseKey(%q) error = %v, want a MalformedKeyError", key, err)
		} else if !strings.Contains(err.Error(), key) {
			t.Errorf("error %q does not name the key %q", err, key)
		}
	}
}

func TestRecord_DecodeRefusesMalformed(t *testing.T) {
	want := testRecord("tenant", "acme", "billing")
	key, value, err := want.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	got, err := Decode(key, value)
	if err != nil {
		t.Fatalf("Decode of an encoded record: %v", err)
	}
	if got != want {
		t.Fatalf("Decode = %+v, want %+v", got, want)
	}

	valid := string(value)
	for name, value := range map[string]string{
		"empty":             "",
		"not JSON":          "held",
		"null":              "null",
		"an array":          "[]",
		"truncated":         valid[:len(valid)-1],
		"trailing record":   valid + valid,
		"trailing garbage":  valid + "x",
		"unknown field":     strings.Replace(valid, `"reason"`, `"until":"x","reason"`, 1),
		"another target":    strings.Replace(valid, `"acme"`, `"globex"`, 1),
		"another source":    strings.Replace(valid, `"billing"`, `"abuse"`, 1),
		"no source":         strings.Replace(valid, `"source":"billing",`, "", 1),
		"no requester":      strings.Replace(valid, `"requested_by":"ada",`, "", 1),
		"no tenant":         strings.Replace(valid, `"requested_by_tenant":"ops",`, "", 1),
		"requester bytes":   strings.Replace(valid, `"ada"`, "\"ad\xff\"", 1),
		"no time":           strings.Replace(valid, `,"placed_at":"2026-12-23T10:30:00.000000005Z"`, "", 1),
		"time not a time":   strings.Replace(valid, "2026-12-23T", "yesterday ", 1),
		"reason not a text": strings.Replace(valid, `"unpaid"`, "7", 1),
	} {
		if value == valid {
			t.Fatalf("%s: the case did not change the record %s", name, valid)
		}
		_, err := Decode(key, []byte(value))
		var malformed *MalformedRecordError
		if !errors.As(err, &malformed) || malformed.Key != key || malformed.Unwrap() == nil {
			t.Errorf("%s: Decode error = %v, want a MalformedRecordError with its cause", name, err)
		} else if !strings.Contains(err.Error(), key) {
			t.Errorf("%s: error %q does not name the key", name, err)
		}
	}

	var badKey *MalformedKeyError
	if _, err := Decode("other/key", []byte(valid)); !errors.As(err, &badKey) {
		t.Errorf("Decode under a foreign key error = %v, want a MalformedKeyError", err)
	}
}

// malformedReasons are the stored values of a reason that is none, by what is
// wrong with them. An empty value is no reason field at all.
var malformedReasons = map[string]string{
	"missing":   "",
	"null":      "null",
	"empty":     `""`,
	"free text": `"did not pay"`,
	"upper":     `"Unpaid"`,
	"too long":  `"` + strings.Repeat("x", maxRegisteredNameLen+1) + `"`,
}

// withReason returns the stored value of r with its reason replaced by reason,
// one of malformedReasons.
func withReason(t *testing.T, r Record, reason string) []byte {
	t.Helper()
	_, value, err := r.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	field := ""
	if reason != "" {
		field = `"reason":` + reason + ","
	}
	changed := strings.Replace(string(value), `"reason":"unpaid",`, field, 1)
	if changed == string(value) {
		t.Fatalf("the reason of %s was not replaced", value)
	}
	return []byte(changed)
}

func TestRecord_ReasonIsRequired(t *testing.T) {
	r := testRecord("tenant", "acme", "billing")
	key := mustKey(t, r.ID)
	for _, reason := range []Reason{"", "did not pay", "Unpaid", "unpaid\n", "7", Reason(strings.Repeat("x", maxRegisteredNameLen+1))} {
		bad := r
		bad.Reason = reason
		var invalid *InvalidFieldError
		if _, _, err := bad.Encode(); !errors.As(err, &invalid) || invalid.Field != "reason" {
			t.Errorf("Encode with the reason %q error = %v, want an InvalidFieldError of it", reason, err)
		}
	}
	for name, reason := range malformedReasons {
		_, err := Decode(key, withReason(t, r, reason))
		var malformed *MalformedRecordError
		var invalid *InvalidFieldError
		if !errors.As(err, &malformed) || malformed.Key != key || !errors.As(err, &invalid) || invalid.Field != "reason" {
			t.Errorf("%s: Decode error = %v, want a MalformedRecordError of the reason", name, err)
		}
	}

	r.Reason = Reason(strings.Repeat("x", maxRegisteredNameLen))
	if _, value, err := r.Encode(); err != nil {
		t.Errorf("Encode with the longest reason: %v", err)
	} else if got, err := Decode(key, value); err != nil || got != r {
		t.Errorf("Decode = %+v, %v, want %+v", got, err, r)
	}
}

func TestRecord_ReferenceIsOptionalAndBounded(t *testing.T) {
	r := testRecord("tenant", "acme", "billing")
	key := mustKey(t, r.ID)
	for name, reference := range map[string]string{
		"absent":       "",
		"text":         "Ticket 7: <überfällig>\n\x00",
		"at the bound": strings.Repeat("ü", maxReferenceLen/2),
	} {
		r.Reference = reference
		_, value, err := r.Encode()
		if err != nil {
			t.Errorf("%s: Encode: %v", name, err)
			continue
		}
		if stored := strings.Contains(string(value), `"reference"`); stored != (reference != "") {
			t.Errorf("%s: the value %s names a reference = %v", name, value, stored)
		}
		if got, err := Decode(key, value); err != nil || got != r {
			t.Errorf("%s: Decode = %+v, %v, want %+v", name, got, err, r)
		}
	}

	r.Reference = "ticket"
	_, value, err := r.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	for name, reference := range map[string]string{
		"over the bound": strings.Repeat("ü", maxReferenceLen/2) + "x",
		"not UTF-8":      "ticket\xff",
	} {
		r.Reference = reference
		var invalid *InvalidFieldError
		if _, _, err := r.Encode(); !errors.As(err, &invalid) || invalid.Field != "reference" {
			t.Errorf("%s: Encode error = %v, want an InvalidFieldError of the reference", name, err)
		}
		var malformed *MalformedRecordError
		stored := strings.Replace(string(value), `"ticket"`, `"`+reference+`"`, 1)
		if _, err := Decode(key, []byte(stored)); !errors.As(err, &malformed) {
			t.Errorf("%s: Decode error = %v, want a MalformedRecordError", name, err)
		}
	}
}

func TestRecord_EncodeRefusesAnIncompleteRecord(t *testing.T) {
	for field, change := range map[string]func(*Record){
		"kind":                func(r *Record) { r.Kind = "" },
		"requested_by":        func(r *Record) { r.RequestedBy = "" },
		"requested_by_tenant": func(r *Record) { r.RequestedByTenant = "" },
		"placed_at":           func(r *Record) { r.PlacedAt = time.Time{} },
	} {
		r := testRecord("tenant", "acme", "billing")
		change(&r)
		_, _, err := r.Encode()
		var invalid *InvalidFieldError
		if !errors.As(err, &invalid) || invalid.Field != field {
			t.Errorf("Encode without %s error = %v, want an InvalidFieldError of it", field, err)
		} else if !strings.Contains(err.Error(), field) {
			t.Errorf("error %q does not name %s", err, field)
		}
	}

	// A time JSON cannot carry.
	r := testRecord("tenant", "acme", "billing")
	r.PlacedAt = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
	var malformed *MalformedRecordError
	if _, _, err := r.Encode(); !errors.As(err, &malformed) {
		t.Errorf("Encode of the year 10000 error = %v, want a MalformedRecordError", err)
	}
}
