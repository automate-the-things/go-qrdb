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

//go:build !integration

package node_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	sdkserver "github.com/jeremyhahn/go-qrdb/sdk/go/server"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestServicePrincipal_SDKConstructor_IssuesCertsInItsOwnTenantOnly(t *testing.T) {
	const tenantA, tenantB = "sdk-spc-a", "sdk-spc-b"
	name := uniquePrincipal("sdk-constructed")
	sdk.RegisterPermissionRoleGrant(name, sdk.PermissionCertsIssue, sdk.PermissionUsersCreate)

	cfg := sdk.DefaultDaemonConfig()
	cfg.Auth.Enabled = sdk.BoolPtr(true)
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = string(sdk.BackendMemory)
	cfg.Databases = []sdk.DaemonDatabaseConfig{{Name: "default", Backend: string(sdk.BackendMemory)}}
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC = false, false, false
	cfg.Protocols.Unix, cfg.Protocols.MCP = false, false
	cas := sdkLoginCAs{
		tenantA: newSDKLoginCA(t, tenantA+"-login-ca"),
		tenantB: newSDKLoginCA(t, tenantB+"-login-ca"),
	}
	trail := sdk.NewAuditRingBuffer(256)
	n, err := node.NewStandaloneNode(context.Background(), cfg,
		[]sdkserver.ServerOption{sdkserver.WithAuditLogger(trail)},
		node.WithServicePrincipal(name), node.WithCertKeyProviderFactory(cas))
	if err != nil {
		t.Fatalf("NewStandaloneNode: %v", err)
	}
	t.Cleanup(func() { _ = n.Close() })
	noFirstAdmin := sdk.WithFirstAdmin(sdk.FirstAdminBinderFunc(func(context.Context, *sdk.ServiceTenantInfo) error { return nil }))
	for _, id := range []string{tenantA, tenantB} {
		if _, err := n.Services().Tenant.CreateTenant(context.Background(), id, id, sdk.TenantIsolationPrefix, noFirstAdmin); err != nil {
			t.Fatalf("CreateTenant(%s): %v", id, err)
		}
	}

	id := sdk.NewServicePrincipal(name, tenantA, []string{string(sdk.PermissionCertsIssue)})
	if !sdk.IsServicePrincipal(id) {
		t.Fatalf("sdk.NewServicePrincipal(%q) = %+v; IsServicePrincipal reports false", name, id)
	}
	ctxA := sdk.WithIdentity(sdk.ContextWithTenant(context.Background(), tenantA), id)

	users := n.Client().Users()
	for _, tenantID := range []string{tenantA, tenantB} {
		admin := sdk.WithIdentity(sdk.ContextWithTenant(context.Background(), tenantID),
			sdk.NewServicePrincipal(name, tenantID, []string{string(sdk.PermissionUsersCreate)}))
		if _, err := users.CreateUser(admin, &transport.CreateUserRequest{
			Username: "carol", WithoutEmailLoginKey: true, TenantID: tenantID,
		}); err != nil {
			t.Fatalf("CreateUser(carol) in %s: %v", tenantID, err)
		}
	}
	certs := n.Client().Certs()
	issued, err := certs.IssueCert(ctxA, &transport.IssueCertRequest{Username: "carol", CSRPEM: string(sdkCSR(t, "carol"))})
	if err != nil {
		t.Fatalf("IssueCert for carol in %s: %v", tenantA, err)
	}
	if issued.TenantID != tenantA || issued.Username != "carol" || issued.CertPEM == "" {
		t.Fatalf("IssueCert = %+v; want a certificate for carol in %s", issued, tenantA)
	}

	// carol exists in tenant B too, so only the tenant boundary can refuse
	// the principal of tenant A asking there.
	got, err := certs.IssueCert(sdk.ContextWithTenant(ctxA, tenantB), &transport.IssueCertRequest{Username: "carol", CSRPEM: string(sdkCSR(t, "carol"))})
	requireCrossTenantDenied(t, err, tenantA, tenantB, fmt.Sprintf("IssueCert for carol in %s by %s's principal = %+v", tenantB, tenantA, got))
}

// requireCrossTenantDenied fails unless err is the tenant boundary's
// refusal (*sdk.CrossTenantDeniedError) between tenants a and b, so a
// "not found" or a permission refusal cannot pass for it.
func requireCrossTenantDenied(t *testing.T, err error, a, b, what string) {
	t.Helper()
	var denied *sdk.CrossTenantDeniedError
	if !errors.As(err, &denied) {
		t.Fatalf("%s, err %v; want *sdk.CrossTenantDeniedError", what, err)
	}
	pair := [2]string{denied.IdentityTenantID, denied.RequestedTenantID}
	if pair != [2]string{a, b} && pair != [2]string{b, a} {
		t.Fatalf("%s: CrossTenantDeniedError between %q and %q; want %q and %q", what, pair[0], pair[1], a, b)
	}
}
