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

// This file is an external test package that imports the SDK (sdk/go,
// sdk/go/node, sdk/go/transport) and nothing under pkg/: it is the
// embedder's view of the service principal acting inside one tenant (with
// sdk/go/server for the audit trail), and it compiles only while that path stays reachable from the SDK alone. The node
// makes the principal (node.WithServicePrincipal) and binds it to a tenant
// through a delegation that tenant issued (DelegatedContext).
package node_test

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"testing"
	"time"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	sdkserver "github.com/jeremyhahn/go-qrdb/sdk/go/server"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// sdkLoginCA is one tenant's login CA, built from the standard library.
type sdkLoginCA struct {
	cert   *x509.Certificate
	signer crypto.Signer
}

// sdkLoginCAs is an sdk.CAKeyProviderFactory serving each tenant its own
// login CA.
type sdkLoginCAs map[string]*sdkLoginCA

func (k sdkLoginCAs) ProviderForTenant(tenantID string) (sdk.CAKeyProvider, error) {
	ca, ok := k[tenantID]
	if !ok {
		return nil, &sdk.CAKeyNotInitializedError{}
	}
	return sdk.CAKeyAdapter{
		SignerFunc:      func(context.Context) (crypto.Signer, error) { return ca.signer, nil },
		CertificateFunc: func(context.Context) (*x509.Certificate, error) { return ca.cert, nil },
	}, nil
}

func (k sdkLoginCAs) TenantIDs(context.Context) ([]string, error) {
	ids := make([]string, 0, len(k))
	for id := range k {
		ids = append(ids, id)
	}
	return ids, nil
}

var _ sdk.CAKeyProviderFactory = sdkLoginCAs(nil)

func newSDKLoginCA(t *testing.T, cn string) *sdkLoginCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		MaxPathLenZero:        true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create CA %s: %v", cn, err)
	}
	c, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse CA %s: %v", cn, err)
	}
	return &sdkLoginCA{cert: c, signer: key}
}

// sdkCSR returns a PEM certificate signing request for cn.
func sdkCSR(t *testing.T, cn string) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: cn}}, key)
	if err != nil {
		t.Fatalf("CreateCertificateRequest(%s): %v", cn, err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der})
}

// sdkDelegatedContext has tenantID issue a delegation of scope to principal
// through the node's own issuing service, and returns the context
// DelegatedContext binds it to.
func sdkDelegatedContext(t *testing.T, n *node.Node, tenantID, principal string, scope ...string) context.Context {
	t.Helper()
	issued, err := n.Services().CertEnrollment.IssueDelegation(sdk.ContextWithTenant(context.Background(), tenantID), &sdk.IssueDelegationRequest{
		TenantID: tenantID, Principal: principal, Scope: scope, CSRPEM: sdkCSR(t, principal), TTL: time.Hour,
	})
	if err != nil {
		t.Fatalf("IssueDelegation in %s: %v", tenantID, err)
	}
	block, _ := pem.Decode(issued.CertPEM)
	if block == nil {
		t.Fatal("IssueDelegation returned no PEM certificate")
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parse delegation: %v", err)
	}
	ctx, err := n.DelegatedContext(context.Background(), []*x509.Certificate{leaf})
	if err != nil {
		t.Fatalf("DelegatedContext in %s: %v", tenantID, err)
	}
	return ctx
}

// TestServicePrincipal_SDKOnly_DelegatedIssuesCertsInItsOwnTenantOnly boots
// an embedded node with a service principal, has tenant A delegate
// certs:issue to it, and proves the delegated context is the service
// principal, issues a certificate for an account in tenant A, and is refused
// one for an account in tenant B.
func TestServicePrincipal_SDKOnly_DelegatedIssuesCertsInItsOwnTenantOnly(t *testing.T) {
	const tenantA, tenantB = "sdk-sp-a", "sdk-sp-b"
	name := uniquePrincipal("sdk-delegated")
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
	// A delegated request is never served unaudited.
	trail := sdk.NewAuditRingBuffer(256)
	n, err := node.NewStandaloneNode(context.Background(), cfg,
		[]sdkserver.ServerOption{sdkserver.WithAuditLogger(trail)},
		node.WithServicePrincipal(name), node.WithCertKeyProviderFactory(cas))
	if err != nil {
		t.Fatalf("NewStandaloneNode: %v", err)
	}
	t.Cleanup(func() { _ = n.Close() })
	// The test is not about the first admin: a binder that binds no
	// principal satisfies CreateTenant's first-admin requirement.
	noFirstAdmin := sdk.WithFirstAdmin(sdk.FirstAdminBinderFunc(func(context.Context, *sdk.ServiceTenantInfo) error { return nil }))
	for _, id := range []string{tenantA, tenantB} {
		if _, err := n.Services().Tenant.CreateTenant(context.Background(), id, id, sdk.TenantIsolationPrefix, noFirstAdmin); err != nil {
			t.Fatalf("CreateTenant(%s): %v", id, err)
		}
	}

	scope := []string{string(sdk.PermissionCertsIssue), string(sdk.PermissionUsersCreate)}
	ctxA := sdkDelegatedContext(t, n, tenantA, name, scope...)
	ctxB := sdkDelegatedContext(t, n, tenantB, name, scope...)

	id := sdk.IdentityFromContext(ctxA)
	if id == nil || !sdk.IsServicePrincipal(id) || id.TenantID != tenantA {
		t.Fatalf("DelegatedContext binds %+v; want the service principal %s in %s", id, name, tenantA)
	}

	users, certs := n.Client().Users(), n.Client().Certs()
	for _, acct := range []struct {
		ctx          context.Context
		tenant, user string
	}{
		{ctxA, tenantA, "alice"}, {ctxA, tenantA, "bob"}, {ctxB, tenantB, "bob"},
	} {
		if _, err := users.CreateUser(acct.ctx, &transport.CreateUserRequest{
			Username: acct.user, WithoutEmailLoginKey: true, TenantID: acct.tenant,
		}); err != nil {
			t.Fatalf("CreateUser(%s) in %s: %v", acct.user, acct.tenant, err)
		}
	}

	issued, err := certs.IssueCert(ctxA, &transport.IssueCertRequest{Username: "alice", CSRPEM: string(sdkCSR(t, "alice"))})
	if err != nil {
		t.Fatalf("IssueCert for alice in %s: %v", tenantA, err)
	}
	if issued.TenantID != tenantA || issued.Username != "alice" || issued.CertPEM == "" {
		t.Fatalf("IssueCert = %+v; want a certificate for alice in %s", issued, tenantA)
	}

	// Tenant A's delegation reaches no account of tenant B. bob exists in
	// both tenants, so only the tenant boundary can refuse it.
	got, err := certs.IssueCert(sdk.ContextWithTenant(ctxA, tenantB), &transport.IssueCertRequest{Username: "bob", CSRPEM: string(sdkCSR(t, "bob"))})
	requireCrossTenantDenied(t, err, tenantA, tenantB, fmt.Sprintf("IssueCert for %s's account bob under %s's delegation = %+v", tenantB, tenantA, got))
	if _, err := users.CreateUser(ctxA, &transport.CreateUserRequest{
		Username: "escaped", WithoutEmailLoginKey: true, TenantID: tenantB,
	}); err == nil {
		t.Fatalf("CreateUser in %s admitted a delegation from %s", tenantB, tenantA)
	}
}
