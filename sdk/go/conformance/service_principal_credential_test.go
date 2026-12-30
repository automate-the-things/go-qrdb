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

package conformance

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	mcpclient "github.com/mark3labs/mcp-go/client"
	"github.com/mark3labs/mcp-go/mcp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/mcp/mcphttp"
)

const (
	// principalVault is a tenant with a barrier of its own, and so with a
	// credential store.
	principalVault = "tenant-v"
	// principalWorkload is the name the principal's certificate carries. It
	// is not the principal's own name: the binding joins the two.
	principalWorkload = "billing-job"
)

// bootCredentialCell boots a principal cell that also serves principalVault,
// whose policy lets the service "billing" read keys.
func bootCredentialCell(t *testing.T, tk transportKind) *principalCell {
	t.Helper()
	log := audit.NewRingBuffer(4096)
	c := &principalCell{
		compactionCell: bootCompactionCellOn(t, tk, []node.NodeOption{
			node.WithABACPolicies([]*abac.Policy{billingPolicy(principalVault)}),
			node.WithTenantIsolation(),
			node.WithDefaultTenantEntitlements(&quota.Entitlements{
				AllowedIsolationModes:     []string{quota.IsolationModePrefix, quota.IsolationModeRaft},
				AllowDedicatedRaft:        true,
				AllowSystemManagedBarrier: true,
				AllowedVolumePools:        []string{"default"},
			}),
		}, nil, server.WithAuditLogger(log)),
		log:     log,
		granted: map[string]string{},
	}

	c.grant(t, tenantid.System, permission.VolumePoolCreate)
	operator := tenant.WithTenantID(auth.WithIdentity(boundedCtx(t), &auth.Identity{
		Subject: principalCaller, TenantID: tenantid.System, Roles: []string{c.granted[tenantid.System]},
	}), tenantid.System)
	if _, err := c.node.Client().VolumePools().CreatePool(operator, &transport.CreateVolumePoolRequest{Name: "default"}); err != nil {
		t.Fatalf("create the default volume pool: %v", err)
	}

	ctx := boundedCtx(t)
	if _, err := c.node.Services().Tenant.CreateTenant(ctx, principalVault, "Tenant "+principalVault,
		tenant.IsolationRaft, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(%s): %v", principalVault, err)
	}
	homes, ok := c.node.Services().StoreResolver.(tenant.HomeRouter)
	if !ok {
		t.Fatal("the node's store resolver does not route tenant homes")
	}
	if err := homes.EnsureHome(ctx, principalVault); err != nil {
		t.Fatalf("EnsureHome(%s): %v", principalVault, err)
	}
	createCompactionDatabase(t, c.node, principalVault, compactionDatabase(principalVault))
	roleID, userID := seedCompactionIdentity(t, c.node, principalVault)
	c.roles[principalVault] = roleID
	if tk.remote() {
		c.base[principalVault] = dialAsTenant(t, tk, c.node, c.ca, principalVault, userID)
	} else {
		c.base[principalVault] = c.node.Client()
	}
	return c
}

// authority creates a CA and registers it as a trust anchor of tenantID.
func (c *principalCell) authority(t *testing.T, tenantID string) (*qrdbdharness.CA, string) {
	t.Helper()
	ca, err := qrdbdharness.NewCA(t.TempDir(), qrdbdharness.WithCACommonName("authority of "+tenantID))
	if err != nil {
		t.Fatalf("new CA of %s: %v", tenantID, err)
	}
	_, ctx := c.principals(t, tenantID)
	if _, err := c.base[tenantID].Tenants().AddTrustAnchors(ctx, &transport.AddTrustAnchorsRequest{
		TenantID: tenantID, CertsPEM: string(ca.CertPEM),
	}); err != nil {
		t.Fatalf("register a trust anchor of %s: %v", tenantID, err)
	}
	block, _ := pem.Decode(ca.CertPEM)
	if block == nil {
		t.Fatal("the CA has no certificate block")
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parse the CA certificate: %v", err)
	}
	return ca, auth.ServiceIssuer(cert)
}

// readWithCertificate logs a service in with a certificate of ca for the
// workload name of tenantID and reads a key of principalVault. The refusal of
// the certificate may come at connect or at the read.
func (c *principalCell) readWithCertificate(t *testing.T, ca *qrdbdharness.CA, tenantID, name string) error {
	t.Helper()
	kp, err := ca.Issue(t.TempDir(), qrdbdharness.WithSubject(name, tenantID), qrdbdharness.WithSPIFFEID(tenantID, "svc/"+name))
	if err != nil {
		t.Fatalf("issue a service certificate: %v", err)
	}
	cert, err := kp.TLSCertificate()
	if err != nil {
		t.Fatalf("service certificate: %v", err)
	}
	client, err := sdk.NewClient(c.tk.dial(t, c.node, &tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      c.ca.Pool,
		ServerName:   "127.0.0.1",
		MinVersion:   tls.VersionTLS13,
	}))
	if err != nil {
		t.Fatalf("new SDK client: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	ctx := boundedCtx(t)
	if err := client.Connect(ctx); err != nil {
		return err
	}
	scoped, err := client.DatabaseScoped(compactionDatabase(principalVault))
	if err != nil {
		t.Fatalf("DatabaseScoped: %v", err)
	}
	_, err = scoped.KV().Get(ctx, "k")
	return err
}

// sendsAuthorization reports whether a caller of the transport can send an
// Authorization value, and so a client credential. A QUIC frame carries none.
func (tk transportKind) sendsAuthorization() bool {
	return tk.remote() && tk != quicTransport
}

// readWithSecret reads the same key with a client credential and no client
// certificate, through the cell's own listener.
func (c *principalCell) readWithSecret(t *testing.T, clientID, secret string) error {
	t.Helper()
	tlsCfg := &tls.Config{RootCAs: c.ca.Pool, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS13}
	basic := "Basic " + base64.StdEncoding.EncodeToString([]byte(clientID+":"+secret))
	var read func(context.Context, *tls.Config, string) ([]byte, error)
	switch c.tk {
	case restTransport:
		read = c.readBasicREST
	case grpcTransport, unixTransport:
		read = c.readBasicRPC
	case mcpTransport:
		read = c.readBasicMCP
	default:
		t.Fatalf("%s carries no Authorization value", c.tk)
	}
	value, err := read(boundedCtx(t), tlsCfg, basic)
	if err == nil && string(value) != "v" {
		t.Errorf("the client credential read %q, want the seeded value", value)
	}
	return err
}

// basicTransport sends authorization with every request, and reports a 401 as
// the refusal of the credential.
type basicTransport struct {
	base          *http.Transport
	authorization string
}

func (b basicTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", b.authorization)
	resp, err := b.base.RoundTrip(req)
	if err != nil || resp.StatusCode != http.StatusUnauthorized {
		return resp, err
	}
	_ = resp.Body.Close()
	return nil, auth.ErrUnauthenticated
}

// readBasicREST reads the key over REST.
func (c *principalCell) readBasicREST(ctx context.Context, tlsCfg *tls.Config, authorization string) ([]byte, error) {
	base := &http.Transport{TLSClientConfig: tlsCfg}
	defer base.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+c.node.Server().RESTAddr()+"/kv/k", http.NoBody)
	if err != nil {
		return nil, err
	}
	req.Header.Set(transport.DatabaseHeader, compactionDatabase(principalVault))
	resp, err := (&http.Client{Transport: basicTransport{base: base, authorization: authorization}}).Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err == nil && resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("%s: %s", resp.Status, body)
	}
	return body, err
}

// readBasicRPC reads the key over the TCP or the Unix gRPC listener.
func (c *principalCell) readBasicRPC(ctx context.Context, tlsCfg *tls.Config, authorization string) ([]byte, error) {
	addr := c.node.Server().GRPCAddr()
	if c.tk == unixTransport {
		addr = "unix://" + c.node.Server().UnixAddr()
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()
	resp, err := pb.NewQRDBServiceClient(conn).Get(metadata.AppendToOutgoingContext(ctx,
		"authorization", authorization, transport.DatabaseMetadataKey, compactionDatabase(principalVault),
	), &pb.GetRequest{Key: "k"})
	return resp.GetValue(), err
}

// readBasicMCP reads the key with an MCP tool call.
func (c *principalCell) readBasicMCP(ctx context.Context, tlsCfg *tls.Config, authorization string) ([]byte, error) {
	base := &http.Transport{TLSClientConfig: tlsCfg}
	defer base.CloseIdleConnections()
	session := mcpclient.NewClient(mcphttp.New("https://"+c.node.Server().MCPAddr()+"/mcp",
		&http.Client{Transport: basicTransport{base: base, authorization: authorization}}))
	defer func() { _ = session.Close() }()
	if err := session.Start(ctx); err != nil {
		return nil, err
	}
	hello := mcp.InitializeRequest{}
	hello.Params.ProtocolVersion = mcp.LATEST_PROTOCOL_VERSION
	hello.Params.ClientInfo = mcp.Implementation{Name: "conformance", Version: "1"}
	if _, err := session.Initialize(ctx, hello); err != nil {
		return nil, err
	}
	call := mcp.CallToolRequest{}
	call.Params.Name = "qrdb_get"
	call.Params.Arguments = map[string]any{"key": "k", "database": compactionDatabase(principalVault)}
	res, err := session.CallTool(ctx, call)
	if err != nil {
		return nil, err
	}
	var text string
	if len(res.Content) == 1 {
		if content, ok := mcp.AsTextContent(res.Content[0]); ok {
			text = content.Text
		}
	}
	if res.IsError {
		return nil, fmt.Errorf("qrdb_get: %s", text)
	}
	return base64.StdEncoding.DecodeString(text)
}

// requireNotAccepted requires err to be the refusal of a credential, and not
// some other failure of the call.
func requireNotAccepted(t *testing.T, what string, err error) {
	t.Helper()
	if err == nil {
		t.Errorf("%s logged in", what)
		return
	}
	if !strings.Contains(strings.ToLower(err.Error()), "unauthenticated") {
		t.Errorf("%s = %v, want the credential refused", what, err)
	}
}

// requireNoSecret requires that no answer and no audit record holds secret.
func (c *principalCell) requireNoSecret(t *testing.T, secret string, answers ...any) {
	t.Helper()
	for _, ev := range c.log.Snapshot() {
		answers = append(answers, ev)
	}
	for _, answer := range answers {
		raw, err := json.Marshal(answer)
		if err != nil {
			t.Fatalf("marshal %T: %v", answer, err)
		}
		if strings.Contains(string(raw), secret) {
			t.Errorf("a %T holds the client credential's secret", answer)
		}
	}
}

// TestServicePrincipalCredentials_OnEveryTransport binds a certificate and a
// client credential to a record over each transport, logs in with each, and
// holds every binding to its audit record and to its tenant.
func TestServicePrincipalCredentials_OnEveryTransport(t *testing.T) {
	for _, tk := range userNotFoundTransports {
		t.Run(string(tk), func(t *testing.T) {
			c := bootCredentialCell(t, tk)
			owner := c.as(t, principalVault)
			if err := owner.kv.Put(owner.ctx, "k", []byte("v")); err != nil {
				t.Fatalf("seed k: %v", err)
			}
			for _, id := range []string{principalVault, principalOther} {
				c.grant(t, id, append(principalPermissions(), permission.TrustAnchorsAdd)...)
			}
			client, ctx := c.principals(t, principalVault)
			create := func(name string) *transport.ServicePrincipal {
				t.Helper()
				p, err := client.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: name})
				if err != nil {
					t.Fatalf("create %s: %v", name, err)
				}
				return p
			}
			p, second := create(principalName), create("reports")

			ca, issuer := c.authority(t, principalVault)
			bind := &transport.BindServicePrincipalCertificateRequest{ID: p.ID, Issuer: issuer, Name: principalWorkload}
			if tk.remote() {
				requireNotAccepted(t, "a certificate before its binding", c.readWithCertificate(t, ca, principalVault, principalWorkload))
			}
			bound, err := client.BindServicePrincipalCertificate(ctx, bind)
			if err != nil {
				t.Fatalf("bind a certificate: %v", err)
			}
			if len(bound.Credentials) != 1 || bound.Credentials[0].Issuer != issuer || bound.Credentials[0].Name != principalWorkload {
				t.Fatalf("bound = %+v", bound)
			}
			if _, err := client.BindServicePrincipalCertificate(ctx, &transport.BindServicePrincipalCertificateRequest{
				ID: second.ID, Issuer: issuer, Name: principalWorkload,
			}); err == nil {
				t.Error("one certificate name of one issuer was bound to two records")
			}

			made, err := client.CreateServicePrincipalClientCredential(ctx, p.ID)
			if err != nil {
				t.Fatalf("create a client credential: %v", err)
			}
			if made.Secret == "" || made.ClientID == "" || made.CredentialID == "" || len(made.ServicePrincipal.Credentials) != 2 {
				t.Fatal("the client credential's answer is incomplete")
			}

			c.requireOtherTenantBindsNothing(t, p.ID, bound.Credentials[0].ID)
			got, err := client.GetServicePrincipal(ctx, p.ID)
			if err != nil || len(got.Credentials) != 2 {
				t.Fatalf("get = %+v, %v, want both credentials", got, err)
			}
			page, err := client.ListServicePrincipals(ctx, &transport.ListServicePrincipalsRequest{})
			if err != nil || len(page.ServicePrincipals) != 2 {
				t.Fatalf("list = %+v, %v", page, err)
			}
			c.requireNoSecret(t, made.Secret, bound, made.ServicePrincipal, got, page)

			if tk.remote() {
				c.requireCertificateLogins(t, ca)
			}
			if tk.sendsAuthorization() {
				c.requireSecretLogins(t, made)
			}

			for _, id := range []string{bound.Credentials[0].ID, made.CredentialID} {
				if err := client.UnbindServicePrincipalCredential(ctx, p.ID, id); err != nil {
					t.Fatalf("unbind %s: %v", id, err)
				}
			}
			if got, err := client.GetServicePrincipal(ctx, p.ID); err != nil || len(got.Credentials) != 0 {
				t.Errorf("get after the unbinds = %+v, %v", got, err)
			}
			if tk.remote() {
				requireNotAccepted(t, "an unbound certificate", c.readWithCertificate(t, ca, principalVault, principalWorkload))
			}
			if tk.sendsAuthorization() {
				requireNotAccepted(t, "an unbound client credential", c.readWithSecret(t, made.ClientID, made.Secret))
			}
			c.requireBindingsAudited(t, p.ID)
		})
	}
}

// requireOtherTenantBindsNothing has tenant-b, holding the same permissions
// in its own tenant, try each verb on the record id.
func (c *principalCell) requireOtherTenantBindsNothing(t *testing.T, id, credentialID string) {
	t.Helper()
	other, ctx := c.principals(t, principalOther)
	_, bindErr := other.BindServicePrincipalCertificate(ctx, &transport.BindServicePrincipalCertificateRequest{
		ID: id, Issuer: strings.Repeat("ab", 32), Name: "intruder",
	})
	_, createErr := other.CreateServicePrincipalClientCredential(ctx, id)
	for verb, err := range map[string]error{
		"bind": bindErr, "create a client credential": createErr,
		"unbind": other.UnbindServicePrincipalCredential(ctx, id, credentialID),
	} {
		if err == nil {
			t.Errorf("%s reached %s's service principal: %s succeeded", principalOther, principalVault, verb)
		}
	}

	// Its own record takes a binding, so the refusals are of the tenant.
	mine, err := other.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: principalName})
	if err != nil {
		t.Fatalf("create in its own tenant: %v", err)
	}
	if _, err := other.BindServicePrincipalCertificate(ctx, &transport.BindServicePrincipalCertificateRequest{
		ID: mine.ID, Issuer: strings.Repeat("ab", 32), Name: principalWorkload,
	}); err != nil {
		t.Errorf("bind in its own tenant: %v", err)
	}
}

// requireCertificateLogins logs in with the bound certificate, and has every
// certificate that differs from it by one fact refused.
func (c *principalCell) requireCertificateLogins(t *testing.T, ca *qrdbdharness.CA) {
	t.Helper()
	if err := c.readWithCertificate(t, ca, principalVault, principalWorkload); err != nil {
		t.Errorf("the bound certificate's read = %v", err)
	}
	// Both are trusted: one as another authority of the same tenant, one as
	// another tenant's.
	second, _ := c.authority(t, principalVault)
	foreign, _ := c.authority(t, principalOther)
	requireNotAccepted(t, "a certificate of another name", c.readWithCertificate(t, ca, principalVault, "other-job"))
	requireNotAccepted(t, "a certificate of another issuer", c.readWithCertificate(t, second, principalVault, principalWorkload))
	requireNotAccepted(t, "a certificate another tenant's authority signed", c.readWithCertificate(t, foreign, principalVault, principalWorkload))
	requireNotAccepted(t, "a certificate of another tenant", c.readWithCertificate(t, foreign, principalOther, principalWorkload))
}

// requireSecretLogins logs in with the client credential, and has a wrong
// secret and another tenant's client identifier refused.
func (c *principalCell) requireSecretLogins(t *testing.T, made *transport.ServicePrincipalClientCredential) {
	t.Helper()
	if err := c.readWithSecret(t, made.ClientID, made.Secret); err != nil {
		t.Errorf("the client credential's read = %v", err)
	}
	requireNotAccepted(t, "a wrong secret", c.readWithSecret(t, made.ClientID, made.Secret+"x"))
	_, rest, _ := strings.Cut(made.ClientID, "/")
	requireNotAccepted(t, "the credential under another tenant", c.readWithSecret(t, principalOther+"/"+rest, made.Secret))
}

// requireBindingsAudited holds the log to the record of each binding the
// vault's caller made and removed on the principal id.
func (c *principalCell) requireBindingsAudited(t *testing.T, id string) {
	t.Helper()
	got, actor := map[string]int{}, c.actor(t, principalVault)
	for _, ev := range c.log.Snapshot() {
		if ev.TenantID == principalVault && ev.Actor == actor && ev.Outcome == audit.OutcomeSuccess && ev.Resource == "service_principal:"+id {
			got[ev.Action]++
		}
	}
	for action, want := range map[string]int{
		"service_principal.bind_certificate":         1,
		"service_principal.create_client_credential": 1,
		"service_principal.unbind_credential":        2,
	} {
		if got[action] != want {
			t.Errorf("%d audit records of %s by %s, want %d (all: %v)", got[action], action, actor, want, got)
		}
	}
}

// TestServicePrincipalCredentials_NoCredentialStore requires that a tenant
// with no barrier of its own is refused a client credential, and that its
// record keeps no trace of one.
func TestServicePrincipalCredentials_NoCredentialStore(t *testing.T) {
	c := bootPrincipalCell(t, embeddedTransport)
	c.grant(t, principalOwner, principalPermissions()...)
	client, ctx := c.principals(t, principalOwner)
	p, err := client.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: principalName})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := client.CreateServicePrincipalClientCredential(ctx, p.ID); err == nil {
		t.Fatal("a tenant with no credential store was given a client credential")
	}
	if got, err := client.GetServicePrincipal(ctx, p.ID); err != nil || len(got.Credentials) != 0 {
		t.Errorf("get = %+v, %v, want no credential", got, err)
	}
}
