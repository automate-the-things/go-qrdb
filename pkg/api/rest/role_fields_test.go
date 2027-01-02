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

package rest

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
)

// TestRoleFields_REST_RoundTrip carries the descriptive fields through create,
// update and every read of the REST surface, over a real role store. Bodies
// and answers are raw JSON, so the wire names are asserted too.
func TestRoleFields_REST_RoundTrip(t *testing.T) {
	roles, err := role.NewStore(kvstore.NewMemoryKVStore())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	srv := newAuthServer(nil, roles, nil)
	name := "reviewer"

	send := func(method, path, body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		srv.dispatch(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
		return rec
	}
	// check asserts the four fields of one role answer; a field want does not
	// hold must be absent.
	check := func(t *testing.T, where string, got, want map[string]any) {
		t.Helper()
		for _, field := range []string{"attributes", "display_name", "description", "metadata"} {
			if !reflect.DeepEqual(got[field], want[field]) {
				t.Errorf("%s: %s = %v, want %v", where, field, got[field], want[field])
			}
		}
	}
	// checkReads asserts the stored record through get, get by name and list.
	checkReads := func(t *testing.T, want map[string]any) {
		t.Helper()
		for where, path := range map[string]string{
			"get":         "/roles/role-1",
			"get by name": "/roles/by-name?tenant_id=acme&name=" + url.QueryEscape(name),
		} {
			rec := send(http.MethodGet, path, "")
			assertStatus(t, rec, http.StatusOK)
			var got map[string]any
			decodeJSON(t, rec, &got)
			check(t, where, got, want)
		}
		rec := send(http.MethodGet, "/roles/list?tenantID=acme", "")
		assertStatus(t, rec, http.StatusOK)
		var list struct {
			Roles []map[string]any `json:"roles"`
		}
		decodeJSON(t, rec, &list)
		if len(list.Roles) != 1 {
			t.Fatalf("list returned %d roles, want 1", len(list.Roles))
		}
		check(t, "list", list.Roles[0], want)
	}

	const fields = `"attributes":{"Cost Center":"42","region":"eu"},"display_name":"Auditor",` +
		`"description":"Reads the roles.","metadata":{"owner":"iam"}`
	want := map[string]any{
		"attributes":   map[string]any{"Cost Center": "42", "region": "eu"},
		"display_name": "Auditor",
		"description":  "Reads the roles.",
		"metadata":     map[string]any{"owner": "iam"},
	}
	rec := send(http.MethodPost, "/roles",
		`{"id":"role-1","tenant_id":"acme","name":"reviewer","permissions":["roles:read"],`+fields+`}`)
	if rec.Code != http.StatusOK && rec.Code != http.StatusCreated {
		t.Fatalf("create = %d: %s", rec.Code, rec.Body)
	}
	var created map[string]any
	decodeJSON(t, rec, &created)
	check(t, "create", created, want)
	checkReads(t, want)

	steps := []struct {
		name, body, rename string
		want               map[string]any
	}{
		{name: "a rename leaves the fields alone", body: `{"name":"reviewer-2"}`, rename: "reviewer-2", want: want},
		{
			name: "null is not named",
			body: `{"attributes":null,"display_name":null,"description":null,"metadata":null}`,
			want: want,
		},
		{
			name: "a named field is replaced whole and the others stay",
			body: `{"attributes":{"region":"us"},"display_name":"Audit"}`,
			want: map[string]any{
				"attributes": map[string]any{"region": "us"}, "display_name": "Audit",
				"description": want["description"], "metadata": want["metadata"],
			},
		},
		{
			name: "the other two are replaced whole",
			body: `{"metadata":{"team":"sec"},"description":"Audits."}`,
			want: map[string]any{
				"attributes": map[string]any{"region": "us"}, "display_name": "Audit",
				"description": "Audits.", "metadata": map[string]any{"team": "sec"},
			},
		},
		{
			name: "empty values clear",
			body: `{"attributes":{},"display_name":"","description":"","metadata":{}}`,
			want: map[string]any{},
		},
		{name: "cleared fields are set again", body: `{` + fields + `}`, want: want},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			rec := send(http.MethodPut, "/roles/role-1", step.body)
			assertStatus(t, rec, http.StatusOK)
			if step.rename != "" {
				name = step.rename
			}
			var updated map[string]any
			decodeJSON(t, rec, &updated)
			check(t, "update", updated, step.want)
			checkReads(t, step.want)
		})
	}

	long := strings.Repeat("x", 1025)
	for field, value := range map[string]string{
		"attributes":   `{"k":"` + long + `"}`,
		"display_name": `"` + long + `"`,
		"description":  `"` + long + `"`,
		"metadata":     `{"k":"` + long + `"}`,
	} {
		t.Run("over the limit: "+field, func(t *testing.T) {
			over := `"` + field + `":` + value + `}`
			assertStatus(t, send(http.MethodPost, "/roles",
				`{"tenant_id":"acme","name":"refused","permissions":["roles:read"],`+over), http.StatusBadRequest)
			assertStatus(t, send(http.MethodPut, "/roles/role-1", `{`+over), http.StatusBadRequest)
			// The one role listed is unchanged: neither request wrote anything.
			checkReads(t, want)
		})
	}
}
