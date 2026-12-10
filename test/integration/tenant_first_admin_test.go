// Copyright 2026 Jeremy Hahn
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

//go:build integration

// tenant-first-admin (go-qrdb#1876, docs/plans/1876.md slice 4), end to end:
// a tenant exists only with its first Admin bound. A create that names no
// first admin is refused with the typed field error on every transport and
// by the CLI, and leaves no tenant behind; a create that names one leaves a
// tenant whose first Admin can grant a built-in role in it. Both run on a
// standalone node and on a three-node raft cluster (ruling 1350).
package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	mcpwire "github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	quicwire "github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// firstAdminRefusedStatus is the status each transport carries for the
// onboarding field error (errclass InvalidArgument).
var firstAdminRefusedStatus = map[string]int{
	"rest": http.StatusBadRequest,
	"grpc": int(codes.InvalidArgument),
	"unix": int(codes.InvalidArgument),
	"quic": int(quicwire.StatusInvalidArgument),
	"mcp":  int(mcpwire.CodeInvalidArgument),
}

// firstAdminModes runs body once on a standalone node and once on a raft
// cluster, handing it the node each transport's subtest drives.
func firstAdminModes(t *testing.T, body func(t *testing.T, nodeFor func(i int) *multiProtoNode)) {
	t.Helper()
	t.Run("standalone", func(t *testing.T) {
		node := startMultiProtocolNode(t)
		body(t, func(int) *multiProtoNode { return node })
	})
	t.Run("raft", func(t *testing.T) {
		nodes, _ := startMultiProtocolCluster(t, 0)
		body(t, func(i int) *multiProtoNode { return nodes[i%len(nodes)] })
	})
}

func TestTenantCreate_WithoutAdmin_RefusedOnEveryTransport(t *testing.T) {
	firstAdminModes(t, func(t *testing.T, nodeFor func(i int) *multiProtoNode) {
		for i, proto := range multiProtocols {
			node := nodeFor(i)
			t.Run(proto.name+"/sdk", func(t *testing.T) {
				id := fmt.Sprintf("noadm-sdk-%s-%d", proto.name, time.Now().UnixNano())
				client := sdkClientForProtocolAs(t, node, proto, node.clientCert, node.clientKey)
				defer client.Close()
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				if err := client.Connect(ctx); err != nil {
					t.Fatalf("[%s] SDK connect: %v", proto.name, err)
				}

				_, err := client.Tenants().CreateTenant(ctx, &transport.CreateTenantRequest{
					ID:            id,
					Name:          id,
					IsolationType: transport.TenantIsolationBarrier,
				})
				var reqErr *transport.RequestError
				if !errors.As(err, &reqErr) {
					t.Fatalf("[%s] SDK create without a first admin = %v, want a *transport.RequestError", proto.name, err)
				}
				if want := firstAdminRefusedStatus[proto.name]; reqErr.StatusCode != want {
					t.Fatalf("[%s] SDK create without a first admin: status %d, want %d (%v)", proto.name, reqErr.StatusCode, want, err)
				}
				if !strings.Contains(err.Error(), "admin_username") {
					t.Fatalf("[%s] SDK create without a first admin = %v, want the admin_username field error", proto.name, err)
				}

				listed, err := client.Tenants().ListTenants(ctx, &transport.ListTenantsRequest{})
				if err != nil {
					t.Fatalf("[%s] SDK list tenants: %v", proto.name, err)
				}
				for _, ti := range listed.Tenants {
					if ti.ID == id {
						t.Fatalf("[%s] tenant %s listed after a refused create: %+v", proto.name, id, ti)
					}
				}
			})

			t.Run(proto.name+"/cli", func(t *testing.T) {
				id := fmt.Sprintf("noadm-cli-%s-%d", proto.name, time.Now().UnixNano())
				out, err := runCLIProto(t, node, proto, "tenant", "create",
					"--id", id, "--name", id, "--isolation-type", "barrier")
				if err == nil {
					t.Fatalf("[%s] CLI create without a first admin succeeded: %s", proto.name, out)
				}
				if !strings.Contains(out, "admin-username") {
					t.Fatalf("[%s] CLI create without a first admin: want a refusal naming --admin-username, got: %s", proto.name, out)
				}

				out, err = runCLIProto(t, node, proto, "--output", "json", "tenant", "list")
				if err != nil {
					t.Fatalf("[%s] tenant list: %v\noutput: %s", proto.name, err, out)
				}
				var listed tenantListCLIJSON
				if jerr := json.Unmarshal([]byte(out), &listed); jerr != nil {
					t.Fatalf("[%s] decode tenant list JSON: %v\noutput: %s", proto.name, jerr, out)
				}
				if tenantListContainsID(listed.Tenants, id) {
					t.Fatalf("[%s] tenant %s listed after a refused create: %+v", proto.name, id, listed.Tenants)
				}
			})
		}
	})
}

func TestTenantCreate_FirstAdminGrantsRoleInTenant(t *testing.T) {
	firstAdminModes(t, func(t *testing.T, nodeFor func(i int) *multiProtoNode) {
		for i, proto := range multiProtocols {
			node := nodeFor(i)
			t.Run(proto.name, func(t *testing.T) {
				suffix := fmt.Sprintf("%s-%d", proto.name, time.Now().UnixNano())
				tenantID := "first-adm-" + suffix
				// tenantAdminConn creates the tenant over proto with its
				// first admin and returns that admin's connection.
				conn := tenantAdminConn(t, node, proto, tenantID)

				out, err := runQRDB(t, node.cli, conn, "--output", "json", "users", "create",
					"--without-email-login-key", "--username", "member-"+suffix)
				if err != nil {
					t.Fatalf("[%s] first admin users create: %v\noutput: %s", proto.name, err, out)
				}
				var member userCLIJSON
				if jerr := json.Unmarshal([]byte(out), &member); jerr != nil {
					t.Fatalf("[%s] decode users create JSON: %v\noutput: %s", proto.name, jerr, out)
				}
				memberID := fmt.Sprintf("%d", member.ID)

				userRole := role.SystemRoleID(tenantID, role.RoleNameUser)
				out, err = runQRDB(t, node.cli, conn, "roles", "assign", "--user", memberID, "--role", userRole)
				if err != nil || !strings.Contains(out, "OK") {
					t.Fatalf("[%s] first admin roles assign %s: %v\noutput: %s", proto.name, userRole, err, out)
				}
				if ids := userRoleIDs(t, proto, node, conn, memberID); !stringSliceContains(ids, userRole) {
					t.Fatalf("[%s] account %s roles = %v, want the built-in %s", proto.name, memberID, ids, userRole)
				}
			})
		}
	})
}
