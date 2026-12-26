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

package publicpath

import "testing"

func TestIs_BuiltInAllowlist(t *testing.T) {
	for _, path := range []string{"/v1/ca/bootstrap", "/v1/config/initialized"} {
		if !Is(path) {
			t.Errorf("Is(%q) = false, want true", path)
		}
	}
}

// TestIs_RemovedKeyRoutesAreNotPublic: no barrier key travels between nodes
// (SPEC row barrier-key-provider), so the old key-delivery routes are not on
// the allowlist.
func TestIs_RemovedKeyRoutesAreNotPublic(t *testing.T) {
	for _, path := range []string{"/v1/cluster/keydelivery", "/v1/cluster/nodekey"} {
		if Is(path) {
			t.Errorf("Is(%q) = true, want false", path)
		}
	}
}

func TestIs_ExactMatchOnly(t *testing.T) {
	for _, path := range []string{"", "/", "/health", "/health/", "/health/wt", "/healthz", "/v1/cluster/", "/v1/cluster/other", "/v1/kv"} {
		if Is(path) {
			t.Errorf("Is(%q) = true, want false", path)
		}
	}
}

func TestPaths_SortedAllowlist(t *testing.T) {
	want := []string{"/v1/ca/bootstrap", "/v1/config/initialized"}
	got := Paths()
	if len(got) != len(want) {
		t.Fatalf("Paths() = %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("Paths() = %q, want %q", got, want)
		}
		if !Is(got[i]) {
			t.Errorf("Is(%q) = false for a path Paths returned", got[i])
		}
	}
}

func TestPaths_ReturnsCopy(t *testing.T) {
	got := Paths()
	got[0] = "/v1/kv"
	if Is("/v1/kv") {
		t.Fatal("changing the slice Paths returned changed the allowlist")
	}
	if again := Paths(); again[0] != "/v1/ca/bootstrap" {
		t.Fatalf("Paths()[0] = %q after a caller changed its copy, want /v1/ca/bootstrap", again[0])
	}
}
