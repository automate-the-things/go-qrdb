package node_test

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// A service principal an embedder builds with sdk.NewServicePrincipal is
// recognised as one, issues a certificate for an account of its own tenant on
// a real embedded node, and is refused one for another tenant's account.
func TestNewServicePrincipal_IssuesCertsInItsOwnTenantOnly(t *testing.T) {
	name := uniquePrincipal("sdk-sp-certs")
	n, _ := newDelegatingNode(t, uniquePrincipal("sdk-sp-node"))

	id := sdk.NewServicePrincipal(name, delegatingTenant, []string{string(sdk.PermissionCertsIssue)})
	if !sdk.IsServicePrincipal(id) {
		t.Fatalf("sdk.IsServicePrincipal(%+v) = false, want true", id)
	}
	// The node's own composer scopes an in-process call to the principal's
	// tenant, as DelegatedContext does.
	ctx := sdk.WithIdentity(tenant.WithTenantID(context.Background(), delegatingTenant), id)
	certs := n.Client().Certs()

	own := delegatingTenant + "-admin"
	_, csrPEM, err := certtest.NewCSR(own)
	if err != nil {
		t.Fatalf("NewCSR: %v", err)
	}
	issued, err := certs.IssueCert(ctx, &transport.IssueCertRequest{Username: own, CSRPEM: string(csrPEM)})
	if err != nil {
		t.Fatalf("IssueCert for %s in the principal's own tenant: %v", own, err)
	}
	if issued.Thumbprint == "" {
		t.Fatal("the issued certificate carries no thumbprint")
	}

	foreign := otherTenant + "-admin"
	_, foreignCSR, err := certtest.NewCSR(foreign)
	if err != nil {
		t.Fatalf("NewCSR: %v", err)
	}
	if _, err := certs.IssueCert(ctx, &transport.IssueCertRequest{Username: foreign, CSRPEM: string(foreignCSR)}); err == nil {
		t.Fatalf("IssueCert for %s in %s admitted a service principal of %s", foreign, otherTenant, delegatingTenant)
	}
	// Scoping the call to the other tenant does not carry the principal there.
	otherCtx := sdk.WithIdentity(tenant.WithTenantID(context.Background(), otherTenant), id)
	if _, err := certs.IssueCert(otherCtx, &transport.IssueCertRequest{Username: foreign, CSRPEM: string(foreignCSR)}); err == nil {
		t.Fatalf("IssueCert scoped to %s admitted a service principal of %s", otherTenant, delegatingTenant)
	}
}
