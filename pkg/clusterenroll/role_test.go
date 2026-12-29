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

package clusterenroll

import (
	"strings"
	"testing"
)

// TestUnknownRoleError_ErrorString exercises UnknownRoleError.Error(), which
// persistRole/loadRole's own round-trip tests never reach because they never
// write a role file this package does not recognise.
func TestUnknownRoleError_ErrorString(t *testing.T) {
	err := &UnknownRoleError{Value: "bogus-role"}
	got := err.Error()
	if got == "" {
		t.Fatal("UnknownRoleError.Error() is empty")
	}
	want := "clusterenroll: unrecognised enrollment role bogus-role in " + RoleFile +
		"; expected first-node, single-node or joined"
	if got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}

// TestIncompleteFirstNodeMaterialError_ErrorString exercises
// IncompleteFirstNodeMaterialError.Error(), constructed directly rather than
// through a missing-material fixture: the message format is what is under
// test, not the detection path (already covered by resume_advertiser_test.go).
func TestIncompleteFirstNodeMaterialError_ErrorString(t *testing.T) {
	err := &IncompleteFirstNodeMaterialError{Dir: "/var/lib/qrdb", Missing: []string{"ca-key.pem", "noise-key.hex"}}
	got := err.Error()
	if got == "" {
		t.Fatal("IncompleteFirstNodeMaterialError.Error() is empty")
	}
	for _, want := range []string{"/var/lib/qrdb", "ca-key.pem", "noise-key.hex"} {
		if !strings.Contains(got, want) {
			t.Fatalf("Error() = %q, want it to contain %q", got, want)
		}
	}
}
