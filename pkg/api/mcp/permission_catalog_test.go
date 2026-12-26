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
	"testing"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestHandlePermissionsCatalog_MatchesRegistry(t *testing.T) {
	want, err := transport.PermissionCatalog()
	if err != nil {
		t.Fatalf("PermissionCatalog: %v", err)
	}
	res, err := handlePermissionsCatalog()(context.Background(), mcp.CallToolRequest{})
	if err != nil {
		t.Fatalf("handler: %v", err)
	}
	text, ok := res.Content[0].(mcp.TextContent)
	if !ok {
		t.Fatalf("content %T, want TextContent", res.Content[0])
	}
	var got struct {
		Permissions []transport.PermissionInfo `json:"permissions"`
	}
	if err := json.Unmarshal([]byte(text.Text), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(got.Permissions) != len(want) {
		t.Fatalf("got %d, want %d", len(got.Permissions), len(want))
	}
	for i := range want {
		if got.Permissions[i] != want[i] {
			t.Fatalf("entry %d = %+v, want %+v", i, got.Permissions[i], want[i])
		}
	}
}
