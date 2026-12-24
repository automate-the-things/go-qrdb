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

package middleware

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/internal/mcptool"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// AuthorizeMCP admits the call of the named MCP tool by the caller in ctx. It
// only translates the tool into a Call; Admit decides it.
//
// Per-tool permissions come from the MCPToolRegistry the MCP server populates
// at tool-registration time — the single source of truth that replaced the
// old static mcpPermissions table. MCP is DEFAULT-DENY:
// the MCP surface is a privileged agent interface exposing the full
// administrative API, so a tool with no registered permission (or a nil
// registry) is denied rather than left open. A new tool becomes callable
// only by being registered with its permission through the MCP server's
// addTools helper; tools registered directly on the underlying mcp-go server
// (e.g. by a ServiceModule's RegisterMCP hook) bypass the registry and are
// therefore denied until they gain registry coverage.
//
// The identity must already have been established (see the MCP server's HTTP
// context func, which authenticates the mTLS peer and injects the identity).
//
// The permission is authorized in the caller's own tenant, the tenant the
// authenticated context is bound to. A tool that acts on a tenant its
// arguments name re-checks there itself (AuthorizeTenantTarget).
//
// A tool declared public (MCPToolRegistry.RegisterPublic) is admitted with no
// identity and no authorization, as REST admits a public route, throttled by
// the caller's source address. A tool carrying identity:public that was not
// declared public admits any authenticated identity (authenticatedOnly).
//
// The call's method is the full gRPC method name of a tool derived from a
// module method, so a method rate-limit rule throttles it. Any other tool has
// no such name: its audit record names the tool, which no method rule can.
func (m *AuthMiddleware) AuthorizeMCP(ctx context.Context, tools *MCPToolRegistry, toolName string) error {
	tool := mcptool.FromContext(ctx)
	call := Call{Method: tool.Method, Transport: TransportMCP}
	if call.Method == "" {
		call.Method = toolName
	}
	if tools.IsPublic(toolName) {
		call.Public = true
		call.Permission = tool.PublicPolicy
		call.Source, _ = auth.RemoteAddrFromContext(ctx)
	} else if perm, ok := tools.Lookup(toolName); ok {
		// A tool with no registration keeps an empty permission, which
		// Admit refuses.
		call.Permission = authenticatedOnly(perm)
	}
	return m.Admit(ctx, call)
}

// MCPToolVisible reports whether the caller in ctx may call the named tool,
// for filtering tools/list down to what the caller can use. A public tool is
// visible to everyone; any other tool only to an identity whose grants cover
// its permission, and never to an anonymous caller.
//
// It renders the same decision AuthorizeMCP does but is not one: listing
// grants nothing, so it neither charges the caller's rate limit nor writes an
// audit record per tool, and it does not run the per-call peer-attestation
// gate. Every call is still authorized by AuthorizeMCP.
func (m *AuthMiddleware) MCPToolVisible(ctx context.Context, tools *MCPToolRegistry, toolName string) bool {
	if tools.IsPublic(toolName) {
		return true
	}
	identity := auth.IdentityFromContext(ctx)
	if identity == nil {
		return false
	}
	perm, ok := tools.Lookup(toolName)
	if !ok {
		return false
	}
	return m.decide(ctx, identity, authenticatedOnly(perm)) == nil
}

// authenticatedOnly is the permission an identified caller is authorized
// against for a tool carrying perm. A tool carrying permission.Public that
// was not declared public (RegisterPublic) is a no-login verb this endpoint
// does not open anonymously: it still needs an authenticated identity, and
// then any identity may call it, as permission.IdentityGated admits. The
// identity:public sentinel itself can never be granted to a role, so RBAC
// would refuse it to every caller.
func authenticatedOnly(perm permission.Permission) permission.Permission {
	if perm == permission.Public {
		return permission.IdentityGated
	}
	return perm
}
