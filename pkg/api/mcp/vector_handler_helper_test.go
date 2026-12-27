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
	"testing"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// Helper: find tool handler by name from tool list
// ---------------------------------------------------------------------------

func findVectorHandler(t *testing.T, svc service.VectorServicer, toolName string) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	t.Helper()
	tools := vectorTools(svc)
	for _, tool := range tools {
		if tool.Tool.Name == toolName {
			return tool.Handler
		}
	}
	t.Fatalf("tool %q not found in vectorTools", toolName)
	return nil
}
