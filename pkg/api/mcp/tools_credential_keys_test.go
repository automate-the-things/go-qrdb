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
	"encoding/json"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"

	mcpgo "github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// keyToolRequest is a call of tool with args.
func keyToolRequest(tool string, args map[string]any) mcpgo.CallToolRequest {
	req := mcpgo.CallToolRequest{}
	req.Params.Name = tool
	req.Params.Arguments = args
	return req
}

// TestCredentialKeys_Authorization: over MCP only the system tenant's holder
// of the permissions reaches the data-key verbs.
func TestCredentialKeys_Authorization(t *testing.T) {
	roles, callers := authtest.CredentialKeyCallers(t)
	for _, c := range callers {
		t.Run(c.Name, func(t *testing.T) {
			caller := authtest.NewFixedAuthenticator(c.Identity)
			keys := &authtest.CredentialKeys{}
			client := startMCP(t, &mockAdminService{}, &atomic.Pointer[string]{}, WithCredentialService(keys),
				WithAuthMiddleware(authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles),
					authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users()))))
			results := map[string]*mcpgo.CallToolResult{}
			for _, tool := range []string{toolNameCredentialRewrapKey, toolNameCredentialKeyStatus} {
				res, err := client.CallTool(callCtx(t), keyToolRequest(tool, nil))
				if err != nil {
					t.Fatalf("%s: %v", tool, err)
				}
				results[tool] = res
			}
			if !c.Admitted {
				for tool, res := range results {
					wantToolCode(t, tool, res, wire.CodePermissionDenied)
				}
				if n := keys.Calls(); n != 0 {
					t.Fatalf("%d refused calls reached the service", n)
				}
				return
			}
			for tool, res := range results {
				wantOK(t, tool, res)
			}
			text, ok := results[toolNameCredentialKeyStatus].Content[0].(mcpgo.TextContent)
			if !ok {
				t.Fatalf("key status content = %T, want text", results[toolNameCredentialKeyStatus].Content[0])
			}
			var got, want transport.CredentialKeyStatusResponse
			if err := json.Unmarshal([]byte(text.Text), &got); err != nil {
				t.Fatalf("decode %s: %v", text.Text, err)
			}
			for _, w := range authtest.CredentialKeyWrappings() {
				want.Wrappings = append(want.Wrappings, transport.CredentialKeyWrapping(w))
			}
			if !reflect.DeepEqual(got, want) || keys.Calls() != 2 {
				t.Fatalf("key status = %+v after %d calls, want %+v after 2", got, keys.Calls(), want)
			}
		})
	}
}

// TestCredentialKeyTools_TakeNoArgument: a call that names a key or a wrapper
// is refused before the service.
func TestCredentialKeyTools_TakeNoArgument(t *testing.T) {
	keys := &authtest.CredentialKeys{}
	for _, tool := range credentialKeyTools(keys) {
		res, err := tool.Handler(t.Context(), keyToolRequest(tool.Tool.Name, map[string]any{"wrapper": "kms"}))
		if err != nil || !res.IsError {
			t.Fatalf("%s = %+v, %v; want an invalid-arguments result", tool.Tool.Name, res, err)
		}
	}
	if n := keys.Calls(); n != 0 {
		t.Fatalf("%d refused calls reached the service", n)
	}
}

func TestCredentialKeyTools_Errors(t *testing.T) {
	for name, tt := range map[string]struct {
		svc  service.CredentialServicer
		want error
	}{
		"verbs not served":   {struct{ service.CredentialServicer }{}, credentials.ErrStrategyNotSupported},
		"no usable wrapping": {&authtest.CredentialKeys{Err: credentials.ErrDataKeyUnavailable}, credentials.ErrDataKeyUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			for _, tool := range credentialKeyTools(tt.svc) {
				if _, err := tool.Handler(t.Context(), keyToolRequest(tool.Tool.Name, nil)); !errors.Is(err, tt.want) {
					t.Fatalf("%s = %v, want %v", tool.Tool.Name, err, tt.want)
				}
			}
		})
	}
}
