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

// Package mcptool carries what the MCP listener knows about the tool being
// called from pkg/api/mcp to AuthMiddleware.AuthorizeMCP, which admits the
// call, without making it part of either package's public API (plan 2357).
package mcptool

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// Tool is what admission needs to know about a tool besides its name and
// permission.
type Tool struct {
	// Method is the full gRPC method name ("/package.Service/Method") a tool
	// derived from a module method calls, and empty for any other tool.
	Method string
	// PublicPolicy is the rate-limit policy a call of a public tool draws on
	// by its source address, and empty when the tool has none.
	PublicPolicy permission.Permission
}

// toolKey is the context key of a Tool.
type toolKey struct{}

// NewContext returns ctx carrying t, the tool the call in ctx names.
func NewContext(ctx context.Context, t Tool) context.Context {
	return context.WithValue(ctx, toolKey{}, t)
}

// FromContext returns the Tool ctx carries, and the zero Tool when it
// carries none.
func FromContext(ctx context.Context) Tool {
	t, _ := ctx.Value(toolKey{}).(Tool)
	return t
}
