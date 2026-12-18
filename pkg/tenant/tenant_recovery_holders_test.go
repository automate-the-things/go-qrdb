package tenant

import (
	"context"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/authfactors/mtls"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// A tenant's recovery holders are enrolled, split to and claimed through
// the tenant service, apart from its unseal holders.
func TestTenantBarrierRecoveryHolders_GenerateAndClaim(t *testing.T) {
	const tenantID = "acme"
	svc := newHolderTenantService(t)
	ctx := tenantAdminCtx(tenantID)
	if _, err := svc.CreateTenant(context.Background(), tenantID, "Acme", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	shamirTenantWithClaimedHolders(t, svc, ctx, tenantID, []*tenantHolder{newTenantHolder(t, "alice"), newTenantHolder(t, "bob")})
	holders := []*tenantHolder{newTenantHolder(t, "rec-1"), newTenantHolder(t, "rec-2")}
	for _, h := range holders {
		res, err := svc.TenantBarrierRecoveryOfficerRegister(ctx, tenantID, &ceremony.RegisterOfficerRequest{Username: h.name, Role: seal.RoleCustodian, CSRPEM: h.csr})
		if err != nil {
			t.Fatalf("register %s: %v", h.name, err)
		}
		cert, err := mtls.ParseCertificatePEM(res.CertPEM)
		if err != nil {
			t.Fatal(err)
		}
		h.thumb = mtls.Thumbprint(cert.Raw)
	}
	res, err := svc.TenantBarrierRecoveryGenerate(ctx, tenantID, 2, "")
	if err != nil {
		t.Fatalf("recovery generate: %v", err)
	}
	if res.ShareCount != 2 {
		t.Fatalf("ShareCount = %d, want 2", res.ShareCount)
	}
	list, err := svc.TenantBarrierRecoveryOfficerList(ctx, tenantID)
	if err != nil || len(list) != 2 {
		t.Fatalf("RecoveryOfficerList = %v, %v", list, err)
	}
	if unseal, err := svc.TenantBarrierOfficerList(ctx, tenantID); err != nil || len(unseal) != 2 {
		t.Fatalf("recovery holders listed as unseal holders: %v, %v", unseal, err)
	}
	for _, h := range holders {
		ch, err := svc.TenantBarrierRecoveryShareClaimBegin(ctx, tenantID, h.name, h.thumb)
		if err != nil {
			t.Fatalf("claim begin %s: %v", h.name, err)
		}
		sig, err := ceremony.SignShareClaim(h.key, ceremony.TenantRecoveryClaimLabel(tenantID), h.name, ch.Nonce)
		if err != nil {
			t.Fatal(err)
		}
		cr, err := svc.TenantBarrierRecoveryShareClaimComplete(ctx, tenantID, h.name, hex.EncodeToString(ch.Nonce), sig, h.thumb)
		if err != nil {
			t.Fatalf("claim complete %s: %v", h.name, err)
		}
		if len(cr.Envelope) == 0 {
			t.Fatalf("%s: empty recovery envelope", h.name)
		}
	}
}

// A recovery submission on a tenant with no recovery holders is refused
// with a typed error, and so is a recovery split with none to split to.
func TestTenantBarrierRecoveryHolders_RefusedWithoutHolders(t *testing.T) {
	const tenantID = "acme"
	svc := newHolderTenantService(t)
	ctx := tenantAdminCtx(tenantID)
	if _, err := svc.CreateTenant(context.Background(), tenantID, "Acme", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	_, err := svc.TenantBarrierQuorumSubmit(ctx, tenantID, &seal.HolderSubmission{Op: seal.OpRecover, Holder: "rec-1", Share: []byte("s")})
	var berr *BarrierError
	if !errors.As(err, &berr) {
		t.Fatalf("recover submit with no recovery holders = %v, want *BarrierError", err)
	}
	if _, err := svc.TenantBarrierRecoveryGenerate(ctx, tenantID, 2, ""); !errors.As(err, &berr) {
		t.Fatalf("recovery generate with no holders = %v, want *BarrierError", err)
	}
}
