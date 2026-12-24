// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package quota

import (
	"strings"
	"testing"
)

// --- ExceededError ---

func TestExceededErrorMessageContainsTenantID(t *testing.T) {
	err := &ExceededError{
		TenantID: "acme",
		Resource: ResourceKeys,
		Current:  100,
		Limit:    100,
	}
	got := err.Error()
	if !strings.Contains(got, "acme") {
		t.Errorf("ExceededError.Error() = %q, want it to contain tenant ID %q", got, "acme")
	}
}

func TestExceededErrorMessageContainsResourceAndCounts(t *testing.T) {
	err := &ExceededError{
		TenantID: "tenant1",
		Resource: ResourceDatabases,
		Current:  5,
		Limit:    5,
	}
	got := err.Error()
	if !strings.Contains(got, "databases") {
		t.Errorf("ExceededError.Error() = %q, want it to contain %q", got, "databases")
	}
	if !strings.Contains(got, "5") {
		t.Errorf("ExceededError.Error() = %q, want it to contain limit/current %q", got, "5")
	}
	if !strings.Contains(got, "quota") {
		t.Errorf("ExceededError.Error() = %q, want it to contain %q", got, "quota")
	}
}

func TestExceededErrorMessageContainsExceededPrefix(t *testing.T) {
	err := &ExceededError{
		TenantID: "t",
		Resource: ResourceUsers,
		Current:  10,
		Limit:    10,
	}
	got := err.Error()
	if !strings.Contains(got, "exceeded") {
		t.Errorf("ExceededError.Error() = %q, want it to contain %q", got, "exceeded")
	}
}

// --- InvalidResourceError ---

func TestInvalidResourceErrorMessageContainsResourceID(t *testing.T) {
	err := &InvalidResourceError{Resource: Resource(99)}
	got := err.Error()
	if !strings.Contains(got, "99") {
		t.Errorf("InvalidResourceError.Error() = %q, want it to contain %q", got, "99")
	}
}

func TestInvalidResourceErrorMessageContainsUnknown(t *testing.T) {
	err := &InvalidResourceError{Resource: Resource(42)}
	got := err.Error()
	if !strings.Contains(got, "unknown") {
		t.Errorf("InvalidResourceError.Error() = %q, want it to contain %q", got, "unknown")
	}
	if !strings.Contains(got, "quota") {
		t.Errorf("InvalidResourceError.Error() = %q, want it to contain %q", got, "quota")
	}
}

// --- UnregisteredCounterError ---

func TestUnregisteredCounterErrorMessageContainsResource(t *testing.T) {
	err := &UnregisteredCounterError{Resource: ResourceBackups}
	got := err.Error()
	if !strings.Contains(got, "backups") {
		t.Errorf("UnregisteredCounterError.Error() = %q, want it to contain %q", got, "backups")
	}
}

func TestUnregisteredCounterErrorMessageContainsPrefix(t *testing.T) {
	err := &UnregisteredCounterError{Resource: ResourceRoles}
	got := err.Error()
	if !strings.Contains(got, "quota") {
		t.Errorf("UnregisteredCounterError.Error() = %q, want it to contain %q", got, "quota")
	}
	if !strings.Contains(got, "counter") {
		t.Errorf("UnregisteredCounterError.Error() = %q, want it to contain %q", got, "counter")
	}
}

// --- ErrNilChecker sentinel ---

func TestErrNilCheckerMessageContainsQuota(t *testing.T) {
	got := ErrNilChecker.Error()
	if !strings.Contains(got, "quota") {
		t.Errorf("ErrNilChecker.Error() = %q, want it to contain %q", got, "quota")
	}
}

func TestExceededErrorMetadataRoundTrip(t *testing.T) {
	cases := []struct {
		name string
		in   ExceededError
	}{
		{"zero", ExceededError{}},
		{"at limit", ExceededError{TenantID: "t1", Resource: ResourceDatabases, Current: 10, Limit: 10}},
		{"over limit", ExceededError{TenantID: "t2", Resource: ResourceDatabases + 1, Current: 1 << 40, Limit: 1 << 39}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ExceededFromMetadata(tc.in.Metadata())
			if *got != tc.in {
				t.Fatalf("round trip = %+v, want %+v", *got, tc.in)
			}
		})
	}
}

func TestExceededFromMetadataMalformedFieldsDecodeAsZero(t *testing.T) {
	got := ExceededFromMetadata(map[string]string{
		metadataTenantID: "t1",
		metadataResource: "not-a-number",
		metadataCurrent:  "",
	})
	want := ExceededError{TenantID: "t1"}
	if *got != want {
		t.Fatalf("got %+v, want %+v", *got, want)
	}
	if nilMD := ExceededFromMetadata(nil); *nilMD != (ExceededError{}) {
		t.Fatalf("nil metadata = %+v, want zero", *nilMD)
	}
}

func TestEntitlementErrorMetadataRoundTrip(t *testing.T) {
	cases := []struct {
		name string
		in   EntitlementError
	}{
		{"zero", EntitlementError{}},
		{"mode denied", EntitlementError{TenantID: "t1", Mode: "shamir"}},
		{"feature denied", EntitlementError{TenantID: "t2", Feature: "sqlite_vfs"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			md := tc.in.Metadata()
			if md[metadataTenantID] != tc.in.TenantID || md[metadataMode] != tc.in.Mode || md[metadataFeature] != tc.in.Feature {
				t.Fatalf("metadata = %v for %+v", md, tc.in)
			}
			got := EntitlementFromMetadata(md)
			if *got != tc.in {
				t.Fatalf("round trip = %+v, want %+v", *got, tc.in)
			}
		})
	}
	if nilMD := EntitlementFromMetadata(nil); *nilMD != (EntitlementError{}) {
		t.Fatalf("nil metadata = %+v, want zero", *nilMD)
	}
}
