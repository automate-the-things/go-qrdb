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

package mcp

import (
	"context"
	"encoding/json"
	"maps"
	"reflect"
	"strings"
	"testing"

	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
)

// TestRoleFields_MCP_RoundTrip carries the descriptive fields through the
// create, update and read tools, over a real role store.
func TestRoleFields_MCP_RoundTrip(t *testing.T) {
	roles, err := role.NewStore(kvstore.NewMemoryKVStore())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	ctx := context.Background()
	create, update := handleRoleCreate(roles, nil), handleRoleUpdate(roles)
	name := "reviewer"

	call := func(t *testing.T, h mcpserver.ToolHandlerFunc, args map[string]any) map[string]any {
		t.Helper()
		res, err := h(ctx, makeReq(args))
		if err != nil {
			t.Fatalf("tool refused: %v", err)
		}
		text := resultText(t, res)
		if res.IsError {
			t.Fatalf("tool refused: %s", text)
		}
		var got map[string]any
		if err := json.Unmarshal([]byte(text), &got); err != nil {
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
		check(t, "get", call(t, handleRoleGet(roles), map[string]any{"id": "role-1"}), want)
		check(t, "get by name", call(t, handleRoleGetByName(roles, nil),
			map[string]any{"tenant_id": "acme", "name": name}), want)
		list, ok := call(t, handleRoleList(roles, nil), map[string]any{"tenant_id": "acme"})["roles"].([]any)
		if !ok || len(list) != 1 {
			t.Fatalf("list returned %v, want one role", list)
		}
		listed, ok := list[0].(map[string]any)
		if !ok {
			t.Fatalf("listed role is %T, want an object", list[0])
		}
		check(t, "list", listed, want)
	}

	want := map[string]any{
		"attributes":  map[string]any{"Cost Center": "42", "region": "eu"},
		"displayName": "Auditor",
		"description": "Reads the roles.",
		"metadata":    map[string]any{"owner": "iam"},
	}
	// The maps go as an object here and as a JSON string below; both are taken.
	check(t, "create", call(t, create, map[string]any{
		"id": "role-1", "tenant_id": "acme", "name": name, "permissions": "roles:read",
		"attributes": want["attributes"], "display_name": want["displayName"],
		"description": want["description"], "metadata": want["metadata"],
	}), want)
	checkReads(t, want)

	steps := []struct {
		name string
		args map[string]any
		want map[string]any
	}{
		{name: "a rename leaves the fields alone", args: map[string]any{"name": "reviewer-2"}, want: want},
		{
			name: "null is not named",
			args: map[string]any{"attributes": nil, "display_name": nil, "description": nil, "metadata": nil},
			want: want,
		},
		{
			name: "a named field is replaced whole and the others stay",
			args: map[string]any{"attributes": `{"region":"us"}`, "display_name": "Audit"},
			want: map[string]any{
				"attributes": map[string]any{"region": "us"}, "displayName": "Audit",
				"description": want["description"], "metadata": want["metadata"],
			},
		},
		{
			name: "the other two are replaced whole",
			args: map[string]any{"metadata": `{"team":"sec"}`, "description": "Audits."},
			want: map[string]any{
				"attributes": map[string]any{"region": "us"}, "displayName": "Audit",
				"description": "Audits.", "metadata": map[string]any{"team": "sec"},
			},
		},
		{
			name: "empty values clear",
			args: map[string]any{"attributes": `{}`, "display_name": "", "description": "", "metadata": `{}`},
			want: map[string]any{},
		},
		{
			name: "cleared fields are set again",
			args: map[string]any{
				"attributes": want["attributes"], "display_name": want["displayName"],
				"description": want["description"], "metadata": want["metadata"],
			},
			want: want,
		},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			step.args["id"] = "role-1"
			updated := call(t, update, step.args)
			if renamed, ok := step.args["name"].(string); ok {
				name = renamed
			}
			check(t, "update", updated, step.want)
			checkReads(t, step.want)
		})
	}

	// both sends one bad field to the create and the update tool.
	both := func(field string, value any) map[string]struct {
		tool mcpserver.ToolHandlerFunc
		args map[string]any
	} {
		args := map[string]any{"tenant_id": "acme", "name": "refused", "permissions": "roles:read", field: value}
		updateArgs := maps.Clone(args)
		updateArgs["id"] = "role-1"
		return map[string]struct {
			tool mcpserver.ToolHandlerFunc
			args map[string]any
		}{"create": {create, args}, "update": {update, updateArgs}}
	}

	long := strings.Repeat("x", 1025)
	for field, value := range map[string]any{
		"attributes":   map[string]any{"k": long},
		"display_name": long,
		"description":  long,
		"metadata":     map[string]any{"k": long},
	} {
		t.Run("over the limit: "+field, func(t *testing.T) {
			for verb, c := range both(field, value) {
				if _, err := c.tool(ctx, makeReq(c.args)); err == nil || ServiceErrorCode(err) != wire.CodeInvalidArgument {
					t.Errorf("%s = %v, want invalid argument", verb, err)
				}
			}
			// The one role listed is unchanged: neither request wrote anything.
			checkReads(t, want)
		})
		t.Run("wrong type: "+field, func(t *testing.T) {
			for verb, c := range both(field, 7) {
				res, err := c.tool(ctx, makeReq(c.args))
				if err != nil {
					t.Fatalf("%s: %v", verb, err)
				}
				if text := resultText(t, res); !res.IsError || !strings.Contains(text, field) {
					t.Errorf("%s = %q (error %v), want a refusal naming %s", verb, text, res.IsError, field)
				}
			}
			checkReads(t, want)
		})
	}
}
