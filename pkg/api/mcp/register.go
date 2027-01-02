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
	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// serverTool pairs one mcp-go tool registration with the permission required
// to invoke it, so the permission is declared WITH the tool at the
// registration site (unified-authz cutover; this replaced the old
// hand-maintained mcpPermissions table). Every tool set builder
// (kvTools, adminTools, ...) returns []serverTool, and addTools records the
// declared permission in the server's MCPToolRegistry while registering the
// tool on the underlying mcp-go server.
//
// No MCP tool is public: the MCP surface is a privileged agent interface, so
// every tool MUST carry a permission (or the permission.IdentityGated
// sentinel for handler-enforced share-claim flows). addTools enforces this
// at construction time — registering a tool with an empty Perm panics (the
// default-deny startup assertion for this transport).
type serverTool struct {
	Tool    mcp.Tool
	Perm    permission.Permission
	Handler mcpserver.ToolHandlerFunc
	// Method is the full gRPC method name of the module method the tool is
	// derived from, which a method rate-limit rule names; empty for a tool
	// registered by hand.
	Method string
}

// addTools registers each tool on the underlying mcp-go server and declares
// its permission in the toolPerms registry consulted by AuthorizeMCP —
// ONE registration per tool, with authorization declared at the registration
// site. It panics if a tool carries no permission or a duplicate name (both
// construction-time bugs; see the MCPToolRegistry doc).
func (s *Server) addTools(tools ...serverTool) {
	for _, t := range tools {
		s.toolPerms.Register(t.Tool.Name, t.Perm)
		if t.Method != "" {
			if s.toolMethods == nil {
				s.toolMethods = make(map[string]string)
			}
			s.toolMethods[t.Tool.Name] = t.Method
		}
		s.mcpSrv.AddTool(t.Tool, t.Handler)
	}
}
