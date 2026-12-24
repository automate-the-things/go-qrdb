// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mcp

import (
	"testing"

	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// tablePermsModule hand-registers MCP tools and still carries the method
// the removed MCPToolPermissioner interface named. A module's MCP tool
// permissions come only from its gRPC method descriptors now, so the method
// is dead code and its table must reach nothing.
type tablePermsModule struct {
	apimodule.BaseModule
	registered bool
}

func (m *tablePermsModule) Name() string { return "perms-module" }

func (m *tablePermsModule) RegisterMCP(*mcpserver.MCPServer) { m.registered = true }

func (m *tablePermsModule) MCPToolPermissions() map[string]permission.Permission {
	return map[string]permission.Permission{
		"xkms_generateKey": permission.Permission("keys:create"),
		"xkms_health":      permission.IdentityGated,
	}
}

// bareModule is a module that registers nothing and declares nothing.
type bareModule struct {
	apimodule.BaseModule
}

func (m *bareModule) Name() string { return "bare-module" }

// TestServiceModule_NoSecondMCPPermissionTable proves the second
// permission table is gone: a module's MCPToolPermissions map no longer
// lands in the tool registry, so its hand-registered tools stay uncovered
// (fail-closed under auth middleware).
func TestServiceModule_NoSecondMCPPermissionTable(t *testing.T) {
	mod := &tablePermsModule{}
	s := NewServer(newMockKVService(), newMockAdminService(), ":0",
		WithServiceModules([]apimodule.ServiceModule{mod}))

	if !mod.registered {
		t.Fatal("module RegisterMCP was not invoked")
	}
	for _, name := range []string{"xkms_generateKey", "xkms_health"} {
		if perm, ok := s.toolPerms.Lookup(name); ok {
			t.Fatalf("%s registry entry = %q from a module permission table; want none", name, perm)
		}
	}
}
