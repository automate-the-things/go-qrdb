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

import (
	"net/http"
	"testing"
)

func TestIs_BuiltInAllowlist(t *testing.T) {
	for path, only := range map[string]string{
		"/v1/ca/bootstrap": "", "/v1/config/initialized": "", "/v1/cluster/keydelivery": "", "/v1/cluster/nodekey": "",
		"/v1/cluster/formation": http.MethodGet, "/v1/cluster/introduction": http.MethodPost,
	} {
		for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodConnect} {
			if got, want := Is(method, path), only == "" || only == method; got != want {
				t.Errorf("Is(%s, %q) = %t, want %t", method, path, got, want)
			}
		}
	}
}

func TestIs_ExactMatchOnly(t *testing.T) {
	for _, path := range []string{"", "/", "/health", "/health/", "/health/wt", "/healthz", "/v1/cluster/", "/v1/cluster/other", "/v1/kv"} {
		if Is(http.MethodGet, path) {
			t.Errorf("Is(GET, %q) = true, want false", path)
		}
	}
}

func TestPaths_SortedAllowlist(t *testing.T) {
	want := []string{"/v1/ca/bootstrap", "/v1/cluster/formation", "/v1/cluster/introduction", "/v1/cluster/keydelivery", "/v1/cluster/nodekey", "/v1/config/initialized"}
	got := Paths()
	if len(got) != len(want) {
		t.Fatalf("Paths() = %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("Paths() = %q, want %q", got, want)
		}
		if !Is(http.MethodGet, got[i]) && !Is(http.MethodPost, got[i]) {
			t.Errorf("%q is exempt for neither GET nor POST, and Paths returned it", got[i])
		}
	}
}

func TestPaths_ReturnsCopy(t *testing.T) {
	got := Paths()
	got[0] = "/v1/kv"
	if Is(http.MethodGet, "/v1/kv") {
		t.Fatal("changing the slice Paths returned changed the allowlist")
	}
	if again := Paths(); again[0] != "/v1/ca/bootstrap" {
		t.Fatalf("Paths()[0] = %q after a caller changed its copy, want /v1/ca/bootstrap", again[0])
	}
}
