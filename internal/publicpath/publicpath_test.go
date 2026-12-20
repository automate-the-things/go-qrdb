// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
	want := []string{"/v1/ca/bootstrap", "/v1/cluster/keydelivery", "/v1/cluster/nodekey", "/v1/config/initialized"}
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
