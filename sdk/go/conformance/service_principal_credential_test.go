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
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"strings"
	"testing"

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
	client, err := c.openWithCertificate(t, ca, tenantID, name)
	if err != nil {
		return err
	}
	_, err = client.KV().Get(boundedCtx(t), "k")
	return err
}

// openWithCertificate connects a service with a certificate of ca for the
// workload name of tenantID, and returns its client of principalVault's
// database.
func (c *principalCell) openWithCertificate(t *testing.T, ca *qrdbdharness.CA, tenantID, name string) (*sdk.Client, error) {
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
	if err := client.Connect(boundedCtx(t)); err != nil {
		return nil, err
	}
	scoped, err := client.DatabaseScoped(compactionDatabase(principalVault))
	if err != nil {
		t.Fatalf("DatabaseScoped: %v", err)
	}
	return scoped, nil
}

// readWithSecret reads the same key over REST with a client credential and no
// client certificate, and returns the status.
func (c *principalCell) readWithSecret(t *testing.T, clientID, secret string) int {
	t.Helper()
	httpClient := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		RootCAs: c.ca.Pool, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS13,
	}}}
	defer httpClient.CloseIdleConnections()
	req, err := http.NewRequestWithContext(boundedCtx(t), http.MethodGet, "https://"+c.node.Server().RESTAddr()+"/kv/k", http.NoBody)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.SetBasicAuth(clientID, secret)
	req.Header.Set(transport.DatabaseHeader, compactionDatabase(principalVault))
	resp, err := httpClient.Do(req)
	if err != nil {
		t.Fatalf("read with a client credential: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.StatusCode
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
			if tk == restTransport {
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
			if tk == restTransport {
				if status := c.readWithSecret(t, made.ClientID, made.Secret); status != http.StatusUnauthorized {
					t.Errorf("a removed client credential = %d, want 401", status)
				}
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
	if status := c.readWithSecret(t, made.ClientID, made.Secret); status != http.StatusOK {
		t.Errorf("the client credential's read = %d, want 200", status)
	}
	if status := c.readWithSecret(t, made.ClientID, made.Secret+"x"); status != http.StatusUnauthorized {
		t.Errorf("a wrong secret = %d, want 401", status)
	}
	_, rest, _ := strings.Cut(made.ClientID, "/")
	if status := c.readWithSecret(t, principalOther+"/"+rest, made.Secret); status != http.StatusUnauthorized {
		t.Errorf("the credential under another tenant = %d, want 401", status)
	}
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
