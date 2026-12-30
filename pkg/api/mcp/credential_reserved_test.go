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
	"log/slog"
	"maps"
	"strings"
	"testing"

	mcpgo "github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// reservedCredentialSvc is a real credential service whose hosting program
// keeps the names under "app-". It holds app-key and db.
func reservedCredentialSvc(t *testing.T) service.CredentialServicer {
	t.Helper()
	core, err := credentials.NewCredentialService(nil, nil, slog.New(slog.DiscardHandler), credentials.WithReservedPrefixes("app-"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"app-key", "db"} {
		if err := core.StoreCredential(context.Background(), name, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	return service.NewCredentialService(core)
}

// TestReservedCredentialNames_MCP: over MCP, every credential verb refuses
// a name the hosting program keeps as a permission denial, whether or not the
// name exists, and the list leaves it out. The server checks no permission,
// so the refusal is the name's.
func TestReservedCredentialNames_MCP(t *testing.T) {
	ctx := context.Background()
	noName := map[string]bool{
		"qrdb_credential_strategy": true, "qrdb_credential_list": true, "qrdb_credential_migration_conflicts": true,
	}
	extra := map[string]map[string]any{
		"qrdb_credential_store":                      {"value": "dg=="},
		"qrdb_credential_submit":                     {"value": "dg=="},
		"qrdb_credential_rotate":                     {"new_value": "dg=="},
		"qrdb_credential_retrieve_version":           {"version": float64(1)},
		"qrdb_credential_set_rotation_policy":        {"enabled": true, "interval": "1h", "retain_versions": float64(1)},
		"qrdb_credential_resolve_migration_conflict": {"resolution": "discard"},
		"qrdb_credential_set_metadata":               {"metadata": map[string]any{"k": "v"}},
	}
	listed := false
	for _, tool := range credentialTools(reservedCredentialSvc(t)) {
		verb := tool.Tool.Name
		if verb == "qrdb_credential_list" {
			listed = true
			result, err := tool.Handler(ctx, buildCallToolRequest(t, verb, map[string]any{}))
			if err != nil || len(result.Content) != 1 {
				t.Fatalf("list = %v, %v", result, err)
			}
			text, _ := result.Content[0].(mcpgo.TextContent)
			if strings.Contains(text.Text, "app-") || !strings.Contains(text.Text, `"db"`) {
				t.Errorf("list = %s, want db and no reserved name", text.Text)
			}
		}
		if noName[verb] {
			continue
		}
		for _, name := range []string{"app-key", "app-unknown"} {
			args := map[string]any{"name": name}
			maps.Copy(args, extra[verb])
			result, err := tool.Handler(ctx, buildCallToolRequest(t, verb, args))
			if err == nil || ServiceErrorCode(err) != wire.CodePermissionDenied {
				t.Errorf("%s(%q) = %v, %v; want permission denied", verb, name, result, err)
			}
		}
	}
	if !listed {
		t.Error("no list tool")
	}
}
