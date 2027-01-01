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
	"crypto/tls"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"

	mcpclient "github.com/mark3labs/mcp-go/client"
	mcpgo "github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/mcp/mcphttp"
)

// reservedCredentialSvc is a real credential service whose hosting program
// keeps the names under "app-". It holds app-key and db, each with a copy from
// an earlier layout that waits for a migration decision.
func reservedCredentialSvc(t *testing.T) service.CredentialServicer {
	t.Helper()
	ctx := context.Background()
	store := seal.NewMemoryBackend()
	var core *credentials.CredentialService
	// The second node finds the first one's records and keeps its own copies.
	for _, value := range []string{"replicated", "kept"} {
		legacy := seal.NewMemoryBackend()
		for _, name := range []string{"app-key", "db"} {
			if err := legacy.Put(ctx, "credentials/"+name, []byte(value)); err != nil {
				t.Fatal(err)
			}
		}
		var err error
		core, err = credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier}, nil,
			slog.New(slog.DiscardHandler), credentials.WithLegacyStore(legacy), credentials.WithReservedPrefixes("app-"))
		if err != nil {
			t.Fatal(err)
		}
		if err := core.BindStore(ctx, store); err != nil {
			t.Fatal(err)
		}
	}
	return service.NewCredentialService(core)
}

// reservedNameAuth is an auth chain over the built-in roles that authenticates
// every call as the returned caller, at first the system tenant's
// administrator, who holds every credential permission.
func reservedNameAuth(t *testing.T) (*authmw.AuthMiddleware, *authtest.FixedAuthenticator) {
	t.Helper()
	roles := authtest.BuiltInRoles(t, tenantid.System)
	caller := authtest.NewFixedAuthenticator(authtest.AdminIdentity(tenantid.System, "root"))
	return authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles),
		authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users())), caller
}

// reservedNameTool is one credential tool that takes a name, with the
// arguments it needs beside the name.
type reservedNameTool struct {
	tool  string
	extra map[string]any
}

// reservedNameTools is every credential tool that takes a name, in an order
// that succeeds as a whole on a credential with a migration conflict.
func reservedNameTools() []reservedNameTool {
	return []reservedNameTool{
		{"qrdb_credential_resolve_migration_conflict", map[string]any{"resolution": "discard"}},
		{"qrdb_credential_retrieve_version", map[string]any{"version": 1}},
		{"qrdb_credential_submit", map[string]any{"value": "dg=="}},
		{"qrdb_credential_store", map[string]any{"value": "dg=="}},
		{"qrdb_credential_rotate", map[string]any{"new_value": "dg=="}},
		{"qrdb_credential_set_rotation_policy", map[string]any{"enabled": true, "interval": "1h", "retain_versions": 1}},
		{"qrdb_credential_rotation_policy", nil},
		{"qrdb_credential_gc_expired", nil},
		{"qrdb_credential_list_versions", nil},
		{"qrdb_credential_retrieve", nil},
		{toolNameCredentialSetMetadata, map[string]any{"metadata": map[string]any{"k": "v"}}},
		{toolNameCredentialDescribe, nil},
		{toolNameCredentialSoftDelete, nil},
		{toolNameCredentialUndelete, nil},
		{toolNameCredentialDestroyVersions, nil},
		{"qrdb_credential_delete", nil},
	}
}

// reservedNameFixture is a client of a running server over svc and mw. The
// caller is the one mw authenticates.
func reservedNameFixture(t *testing.T, svc service.CredentialServicer, mw *authmw.AuthMiddleware, caller *authtest.FixedAuthenticator) *isolationFixture {
	t.Helper()
	tlsCfg := testTLSConfig(t)
	srv := NewServer(nil, nil, "127.0.0.1:0", WithTLS(tlsCfg), WithCredentialService(svc), WithAuthMiddleware(mw))
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Stop)
	client := mcpclient.NewClient(mcphttp.New("https://"+srv.Addr()+"/mcp", &http.Client{Transport: &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: tlsCfg.RootCAs, ServerName: "localhost", MinVersion: tls.VersionTLS13},
	}}))
	t.Cleanup(func() { _ = client.Close() })
	if err := client.Start(callCtx(t)); err != nil {
		t.Fatal(err)
	}
	init := mcpgo.InitializeRequest{}
	init.Params.ProtocolVersion = mcpgo.LATEST_PROTOCOL_VERSION
	init.Params.ClientInfo = mcpgo.Implementation{Name: "reserved-name-test", Version: "1"}
	if _, err := client.Initialize(callCtx(t), init); err != nil {
		t.Fatal(err)
	}
	return &isolationFixture{client: client, caller: caller}
}

// unreadableStore fails every read of one key with an error that names it.
type unreadableStore struct {
	credentials.Store
	key string
}

func (u *unreadableStore) Get(ctx context.Context, key string) ([]byte, error) {
	if key == u.key {
		return nil, fmt.Errorf("get %q: record unreadable", key)
	}
	return u.Store.Get(ctx, key)
}

// TestReservedCredentialNames_MCPUnreadableRecord: when the record an earlier
// layout holds for a reserved name cannot be read, the reply of both lists
// reports the failure without the name.
func TestReservedCredentialNames_MCPUnreadableRecord(t *testing.T) {
	ctx := context.Background()
	legacy := seal.NewMemoryBackend()
	if err := legacy.Put(ctx, "credentials/app-key", []byte("v")); err != nil {
		t.Fatal(err)
	}
	core, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier}, nil,
		slog.New(slog.DiscardHandler), credentials.WithLegacyStore(&unreadableStore{Store: legacy, key: "credentials/app-key"}),
		credentials.WithReservedPrefixes("app-"))
	if err != nil {
		t.Fatal(err)
	}
	if err := core.BindStore(ctx, seal.NewMemoryBackend()); err != nil {
		t.Fatal(err)
	}
	mw, caller := reservedNameAuth(t)
	f := reservedNameFixture(t, service.NewCredentialService(core), mw, caller)
	for _, tool := range []string{"qrdb_credential_list", "qrdb_credential_migration_conflicts"} {
		res := f.call(t, tool, nil)
		reply, err := json.Marshal(res)
		if err != nil {
			t.Fatal(err)
		}
		if !res.IsError || strings.Contains(string(reply), "app-") {
			t.Errorf("%s = %s, want a failure that does not hold the reserved name", tool, reply)
		}
	}
}

// TestReservedCredentialNames_MCP: over MCP, with authorization on, every
// credential verb refuses a name the hosting program keeps to a caller who
// holds every credential permission, as a permission denial that names the
// reservation, whether or not the name exists. The same verbs serve that caller
// on an ordinary name and refuse it to a caller without a role. The list and the
// migration conflicts leave the reserved name out.
func TestReservedCredentialNames_MCP(t *testing.T) {
	svc := reservedCredentialSvc(t)
	lists := []string{"qrdb_credential_list", "qrdb_credential_migration_conflicts"}
	noName := append([]string{"qrdb_credential_strategy"}, lists...)
	for _, tool := range credentialTools(svc) {
		verb := tool.Tool.Name
		inTable := slices.ContainsFunc(reservedNameTools(), func(r reservedNameTool) bool { return r.tool == verb })
		if inTable == slices.Contains(noName, verb) {
			t.Errorf("%s: in the table of tools that take a name = %v, want the opposite", verb, inTable)
		}
	}

	mw, caller := reservedNameAuth(t)
	f := reservedNameFixture(t, svc, mw, caller)
	call := func(r reservedNameTool, name string) *mcpgo.CallToolResult {
		args := map[string]any{"name": name}
		maps.Copy(args, r.extra)
		return f.call(t, r.tool, args)
	}
	const reserved = "is reserved for the hosting program"
	for _, name := range []string{"app-key", "app-unknown"} {
		for _, r := range reservedNameTools() {
			res := call(r, name)
			wantToolCode(t, r.tool, res, wire.CodePermissionDenied)
			if p, _ := wire.DecodeErrorPayload(res.StructuredContent); !strings.Contains(p.Message, name) || !strings.Contains(p.Message, reserved) {
				t.Errorf("%s(%q) = %q, want the reservation", r.tool, name, p.Message)
			}
		}
	}
	for _, tool := range lists {
		res := f.call(t, tool, nil)
		wantOK(t, tool, res)
		if len(res.Content) != 1 {
			t.Fatalf("%s = %v, want one content", tool, res.Content)
		}
		text, _ := res.Content[0].(mcpgo.TextContent)
		var reply struct {
			Names     []string `json:"names"`
			Conflicts []struct {
				Name string `json:"name"`
			} `json:"conflicts"`
		}
		err := json.Unmarshal([]byte(text.Text), &reply)
		names := reply.Names
		for _, c := range reply.Conflicts {
			names = append(names, c.Name)
		}
		if err != nil || !slices.Equal(names, []string{"db"}) {
			t.Errorf("%s = %s, %v; want only db", tool, text.Text, err)
		}
	}

	f.as(&auth.Identity{Subject: "nobody", TenantID: tenantid.System})
	for _, r := range reservedNameTools() {
		res := call(r, "db")
		wantToolCode(t, r.tool+" without a role", res, wire.CodePermissionDenied)
		if p, _ := wire.DecodeErrorPayload(res.StructuredContent); strings.Contains(p.Message, reserved) {
			t.Errorf("%s without a role = %q, want the missing permission", r.tool, p.Message)
		}
	}
	f.operator()
	for _, r := range reservedNameTools() {
		wantOK(t, r.tool+" on an ordinary name", call(r, "db"))
	}
}
