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

package quic

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
)

// TestRoleFields_QUIC_RoundTrip carries the descriptive fields through create,
// update and every read of the QUIC surface, over a real role store. Payloads
// and answers are raw JSON, so the wire names are asserted too.
func TestRoleFields_QUIC_RoundTrip(t *testing.T) {
	roles, err := role.NewStore(kvstore.NewMemoryKVStore())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	srv := newRoleServer(roles, nil)
	ctx := context.Background()
	name := "reviewer"

	type handler func(context.Context, []byte) ([]byte, error)
	call := func(t *testing.T, h handler, payload string) map[string]any {
		t.Helper()
		out, err := h(ctx, []byte(payload))
		if err != nil {
			t.Fatalf("handler refused %.80s: %v", payload, err)
		}
		var got map[string]any
		if err := json.Unmarshal(out, &got); err != nil {
			t.Fatalf("decode answer: %v", err)
		}
		return got
	}
	// check asserts the four fields of one role answer; a field want does not
	// hold must be absent.
	check := func(t *testing.T, where string, got, want map[string]any) {
		t.Helper()
		for _, field := range []string{"attributes", "displayName", "description", "metadata"} {
			if !reflect.DeepEqual(got[field], want[field]) {
				t.Errorf("%s: %s = %v, want %v", where, field, got[field], want[field])
			}
		}
	}
	// checkReads asserts the stored record through get, get by name and list.
	checkReads := func(t *testing.T, want map[string]any) {
		t.Helper()
		check(t, "get", call(t, srv.handleGetRole, `{"id":"role-1"}`), want)
		check(t, "get by name", call(t, srv.handleGetRoleByName, `{"tenantID":"acme","name":"`+name+`"}`), want)
		list, ok := call(t, srv.handleListRoles, `{"tenantID":"acme"}`)["roles"].([]any)
		if !ok || len(list) != 1 {
			t.Fatalf("list returned %v, want one role", list)
		}
		listed, ok := list[0].(map[string]any)
		if !ok {
			t.Fatalf("listed role is %T, want an object", list[0])
		}
		check(t, "list", listed, want)
	}

	const fields = `"attributes":{"Cost Center":"42","region":"eu"},"displayName":"Auditor",` +
		`"description":"Reads the roles.","metadata":{"owner":"iam"}`
	want := map[string]any{
		"attributes":  map[string]any{"Cost Center": "42", "region": "eu"},
		"displayName": "Auditor",
		"description": "Reads the roles.",
		"metadata":    map[string]any{"owner": "iam"},
	}
	check(t, "create", call(t, srv.handleCreateRole,
		`{"id":"role-1","tenantID":"acme","name":"reviewer","permissions":["roles:read"],`+fields+`}`), want)
	checkReads(t, want)

	steps := []struct {
		name, fields, rename string
		want                 map[string]any
	}{
		{name: "a rename leaves the fields alone", fields: `"name":"reviewer-2"`, rename: "reviewer-2", want: want},
		{
			name:   "null is not named",
			fields: `"attributes":null,"displayName":null,"description":null,"metadata":null`,
			want:   want,
		},
		{
			name:   "a named field is replaced whole and the others stay",
			fields: `"attributes":{"region":"us"},"displayName":"Audit"`,
			want: map[string]any{
				"attributes": map[string]any{"region": "us"}, "displayName": "Audit",
				"description": want["description"], "metadata": want["metadata"],
			},
		},
		{
			name:   "the other two are replaced whole",
			fields: `"metadata":{"team":"sec"},"description":"Audits."`,
			want: map[string]any{
				"attributes": map[string]any{"region": "us"}, "displayName": "Audit",
				"description": "Audits.", "metadata": map[string]any{"team": "sec"},
			},
		},
		{
			name:   "empty values clear",
			fields: `"attributes":{},"displayName":"","description":"","metadata":{}`,
			want:   map[string]any{},
		},
		{name: "cleared fields are set again", fields: fields, want: want},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			updated := call(t, srv.handleUpdateRole, `{"id":"role-1",`+step.fields+`}`)
			if step.rename != "" {
				name = step.rename
			}
			check(t, "update", updated, step.want)
			checkReads(t, step.want)
		})
	}

	long := strings.Repeat("x", 1025)
	for field, value := range map[string]string{
		"attributes":  `{"k":"` + long + `"}`,
		"displayName": `"` + long + `"`,
		"description": `"` + long + `"`,
		"metadata":    `{"k":"` + long + `"}`,
	} {
		t.Run("over the limit: "+field, func(t *testing.T) {
			over := `"` + field + `":` + value + `}`
			_, err := srv.handleCreateRole(ctx,
				[]byte(`{"tenantID":"acme","name":"refused","permissions":["roles:read"],`+over))
			if st := ServiceErrorStatus(err); err == nil || st != wire.StatusInvalidArgument {
				t.Errorf("create = %v (status %d), want invalid argument", err, st)
			}
			_, err = srv.handleUpdateRole(ctx, []byte(`{"id":"role-1",`+over))
			if st := ServiceErrorStatus(err); err == nil || st != wire.StatusInvalidArgument {
				t.Errorf("update = %v (status %d), want invalid argument", err, st)
			}
			// The one role listed is unchanged: neither request wrote anything.
			checkReads(t, want)
		})
	}
}
