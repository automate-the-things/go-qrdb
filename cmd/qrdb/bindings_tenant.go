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

package main

import (
	"context"
	"errors"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TenantBinding exposes tenant management operations to the Wails frontend.
type TenantBinding struct {
	logger *sdk.ConcreteLogger
	conn   *ConnectionBinding
}

// NewTenantBinding creates a new TenantBinding backed by the given connection.
func NewTenantBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding) *TenantBinding {
	return &TenantBinding{logger: log, conn: conn}
}

// Create creates a new tenant with its first admin: the admin's CSR, signed by
// the tenant's own CA, or the admin's own certificate, verified against the
// trust anchors registered with it.
func (b *TenantBinding) Create(req *transport.CreateTenantRequest) (*transport.CreateTenantResponse, error) {
	b.logger.Debug("Create called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Create failed", "error", err)
		return nil, err
	}
	resp, err := cl.Tenants().CreateTenant(context.Background(), req)
	if err != nil {
		b.logger.Error("Create failed", "error", err)
		return nil, err
	}
	b.logger.Debug("Create completed", "tenantID", resp.Tenant.ID)
	return resp, nil
}

// Get retrieves a tenant by its globally unique ID.
func (b *TenantBinding) Get(id string) (*transport.GetTenantResponse, error) {
	b.logger.Debug("Get called", "id", id)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Get failed", "error", err)
		return nil, err
	}
	resp, err := cl.Tenants().GetTenant(context.Background(), id)
	if err != nil {
		b.logger.Error("Get failed", "id", id, "error", err)
		return nil, err
	}
	b.logger.Debug("Get completed", "id", id)
	return resp, nil
}

// List returns all registered tenants.
func (b *TenantBinding) List() (*transport.ListTenantsResponse, error) {
	b.logger.Debug("List called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("List failed", "error", err)
		return nil, err
	}
	resp, err := cl.Tenants().ListTenants(context.Background(), &transport.ListTenantsRequest{})
	if err != nil {
		b.logger.Error("List failed", "error", err)
		return nil, err
	}
	b.logger.Debug("List completed")
	return resp, nil
}

// Delete removes a tenant by ID.
func (b *TenantBinding) Delete(id string) error {
	b.logger.Debug("Delete called", "id", id)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Delete failed", "error", err)
		return err
	}
	if err := cl.Tenants().DeleteTenant(context.Background(), id); err != nil {
		b.logger.Error("Delete failed", "id", id, "error", err)
		return err
	}
	b.logger.Debug("Delete completed", "id", id)
	return nil
}

// Update applies a partial update to the tenant's name, isolation type,
// description or metadata. The tenantID argument wins over req.TenantID,
// as the CLI tenant update builds the request; the caller's req is not
// modified.
func (b *TenantBinding) Update(tenantID string, req *transport.UpdateTenantRequest) (*transport.UpdateTenantResponse, error) {
	b.logger.Debug("Update called", "id", tenantID)
	if req == nil {
		err := errors.New("update tenant: request is required")
		b.logger.Error("Update failed", "id", tenantID, "error", err)
		return nil, err
	}
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Update failed", "error", err)
		return nil, err
	}
	patch := *req
	patch.TenantID = tenantID
	resp, err := cl.Tenants().UpdateTenant(context.Background(), &patch)
	if err != nil {
		b.logger.Error("Update failed", "id", tenantID, "error", err)
		return nil, err
	}
	b.logger.Debug("Update completed", "id", tenantID)
	return resp, nil
}

// UpdateQuotas replaces the tenant's resource quotas.
func (b *TenantBinding) UpdateQuotas(req *transport.UpdateTenantQuotasRequest) (*transport.UpdateTenantQuotasResponse, error) {
	b.logger.Debug("UpdateQuotas called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("UpdateQuotas failed", "error", err)
		return nil, err
	}
	resp, err := cl.Tenants().UpdateTenantQuotas(context.Background(), req)
	if err != nil {
		b.logger.Error("UpdateQuotas failed", "error", err)
		return nil, err
	}
	b.logger.Debug("UpdateQuotas completed", "id", resp.Tenant.ID)
	return resp, nil
}

// UpdateEntitlements replaces the tenant's feature entitlements.
func (b *TenantBinding) UpdateEntitlements(req *transport.UpdateTenantEntitlementsRequest) (*transport.UpdateTenantEntitlementsResponse, error) {
	b.logger.Debug("UpdateEntitlements called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("UpdateEntitlements failed", "error", err)
		return nil, err
	}
	resp, err := cl.Tenants().UpdateTenantEntitlements(context.Background(), req)
	if err != nil {
		b.logger.Error("UpdateEntitlements failed", "error", err)
		return nil, err
	}
	b.logger.Debug("UpdateEntitlements completed", "id", resp.Tenant.ID)
	return resp, nil
}

// SetRegistration sets the tenant's account registration mode
// (invite_only, open or inherit).
func (b *TenantBinding) SetRegistration(req *transport.SetTenantRegistrationRequest) (*transport.TenantRegistration, error) {
	b.logger.Debug("SetRegistration called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("SetRegistration failed", "error", err)
		return nil, err
	}
	resp, err := cl.Tenants().SetTenantRegistration(context.Background(), req)
	if err != nil {
		b.logger.Error("SetRegistration failed", "error", err)
		return nil, err
	}
	b.logger.Debug("SetRegistration completed", "id", resp.TenantID, "mode", resp.Mode)
	return resp, nil
}

// GetRegistration reads the tenant's own and effective registration mode.
func (b *TenantBinding) GetRegistration(tenantID string) (*transport.TenantRegistration, error) {
	b.logger.Debug("GetRegistration called", "id", tenantID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("GetRegistration failed", "error", err)
		return nil, err
	}
	resp, err := cl.Tenants().GetTenantRegistration(context.Background(), tenantID)
	if err != nil {
		b.logger.Error("GetRegistration failed", "error", err)
		return nil, err
	}
	return resp, nil
}

// SetEnrollment sets the tenant's enrollment settings req names.
func (b *TenantBinding) SetEnrollment(req *transport.SetTenantEnrollmentRequest) (*transport.TenantEnrollment, error) {
	b.logger.Debug("SetEnrollment called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("SetEnrollment failed", "error", err)
		return nil, err
	}
	resp, err := cl.Tenants().SetTenantEnrollment(context.Background(), req)
	if err != nil {
		b.logger.Error("SetEnrollment failed", "error", err)
		return nil, err
	}
	b.logger.Debug("SetEnrollment completed", "id", resp.TenantID, "ek_required", resp.EKRequired, "endorsement_enabled", resp.EndorsementEnabled)
	return resp, nil
}

// GetEnrollment reads the tenant's enrollment settings.
func (b *TenantBinding) GetEnrollment(tenantID string) (*transport.TenantEnrollment, error) {
	b.logger.Debug("GetEnrollment called", "id", tenantID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("GetEnrollment failed", "error", err)
		return nil, err
	}
	resp, err := cl.Tenants().GetTenantEnrollment(context.Background(), tenantID)
	if err != nil {
		b.logger.Error("GetEnrollment failed", "error", err)
		return nil, err
	}
	return resp, nil
}

// BarrierInit initializes the per-tenant cryptographic barrier, proving
// possession with the key of the active connection's client certificate.
func (b *TenantBinding) BarrierInit(req *transport.TenantBarrierInitRequest) error {
	b.logger.Debug("BarrierInit called", "tenantID", req.TenantID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("BarrierInit failed", "error", err)
		return err
	}
	if req.Signer, err = initProofSigner(b.conn.keyFile()); err != nil {
		b.logger.Error("BarrierInit failed", "tenantID", req.TenantID, "error", err)
		return err
	}
	if _, err := cl.Tenants().TenantBarrierInit(context.Background(), req); err != nil {
		b.logger.Error("BarrierInit failed", "tenantID", req.TenantID, "error", err)
		return err
	}
	b.logger.Debug("BarrierInit completed", "tenantID", req.TenantID)
	return nil
}

// BarrierUnseal submits key material to unseal the per-tenant barrier.
func (b *TenantBinding) BarrierUnseal(req *transport.TenantBarrierUnsealRequest) error {
	b.logger.Debug("BarrierUnseal called", "tenantID", req.TenantID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("BarrierUnseal failed", "error", err)
		return err
	}
	if err := cl.Tenants().TenantBarrierUnseal(context.Background(), req); err != nil {
		b.logger.Error("BarrierUnseal failed", "tenantID", req.TenantID, "error", err)
		return err
	}
	b.logger.Debug("BarrierUnseal completed", "tenantID", req.TenantID)
	return nil
}

// BarrierStatus returns the current sealed/initialized state and active
// strategy metadata for the per-tenant barrier.
func (b *TenantBinding) BarrierStatus(tenantID string) (*transport.TenantBarrierStatusResponse, error) {
	b.logger.Debug("BarrierStatus called", "tenantID", tenantID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("BarrierStatus failed", "error", err)
		return nil, err
	}
	status, err := cl.Tenants().TenantBarrierStatus(context.Background(), &transport.TenantBarrierStatusRequest{TenantID: tenantID})
	if err != nil {
		b.logger.Error("BarrierStatus failed", "tenantID", tenantID, "error", err)
		return nil, err
	}
	b.logger.Debug("BarrierStatus completed", "tenantID", tenantID, "sealed", status.Sealed)
	return status, nil
}

// BarrierSeal seals the per-tenant barrier: the tenant's data is unreadable
// until the barrier is unsealed again.
func (b *TenantBinding) BarrierSeal(tenantID string) error {
	b.logger.Debug("BarrierSeal called", "tenantID", tenantID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("BarrierSeal failed", "error", err)
		return err
	}
	if err := cl.Tenants().TenantBarrierSeal(context.Background(), &transport.TenantBarrierSealRequest{TenantID: tenantID}); err != nil {
		b.logger.Error("BarrierSeal failed", "tenantID", tenantID, "error", err)
		return err
	}
	b.logger.Debug("BarrierSeal completed", "tenantID", tenantID)
	return nil
}

// ListDeleted returns one page of retired tenant ids: ids of deleted tenants,
// which can never be used again. A nil request asks for the first page at the
// server's default size.
func (b *TenantBinding) ListDeleted(req *transport.ListDeletedTenantsRequest) (*transport.ListDeletedTenantsResponse, error) {
	b.logger.Debug("ListDeleted called")
	if req == nil {
		req = &transport.ListDeletedTenantsRequest{}
	}
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("ListDeleted failed", "error", err)
		return nil, err
	}
	resp, err := cl.Tenants().ListDeletedTenants(context.Background(), req)
	if err != nil {
		b.logger.Error("ListDeleted failed", "error", err)
		return nil, err
	}
	b.logger.Debug("ListDeleted completed", "count", len(resp.Tenants))
	return resp, nil
}

// ReconcileDeleted reclaims, on the node the client is connected to, the
// directories of retired tenant ids. A pass that failed for only some ids
// answers its report with no error, as the REST route answers 200 with it:
// the report's failed list names them.
func (b *TenantBinding) ReconcileDeleted() (*transport.ReconcileDeletedTenantsResponse, error) {
	b.logger.Debug("ReconcileDeleted called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("ReconcileDeleted failed", "error", err)
		return nil, err
	}
	resp, err := cl.Tenants().ReconcileDeletedTenants(context.Background())
	var partial *transport.ReconcileDeletedTenantsError
	if err != nil && (resp == nil || !errors.As(err, &partial)) {
		b.logger.Error("ReconcileDeleted failed", "error", err)
		return nil, err
	}
	if resp == nil {
		err := &NoReconcileReportError{}
		b.logger.Error("ReconcileDeleted failed", "error", err)
		return nil, err
	}
	b.logger.Debug("ReconcileDeleted completed", "inspected", resp.Inspected, "failed", len(resp.Failed))
	return resp, nil
}

// NoReconcileReportError is returned when the client answers a deleted-tenant
// reconcile pass with neither a report nor an error: the pass's outcome is
// unknown, so the binding refuses to report it as an empty success.
type NoReconcileReportError struct{}

// Error returns a human-readable description.
func (e *NoReconcileReportError) Error() string {
	return "qrdb: reconcile deleted tenants: the client returned no report and no error"
}

// AddTrustAnchors registers the CA certificates in certsPEM as trust anchors
// of tenantID, which must be the connected caller's own tenant. The tenant is
// an explicit argument, as on ListTrustAnchors and RemoveTrustAnchor: the
// request type's TenantID is a path parameter that never crosses the JSON
// boundary.
func (b *TenantBinding) AddTrustAnchors(tenantID, certsPEM string) (*transport.TrustAnchorList, error) {
	b.logger.Debug("AddTrustAnchors called", "tenantID", tenantID)
	req := &transport.AddTrustAnchorsRequest{TenantID: tenantID, CertsPEM: certsPEM}
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("AddTrustAnchors failed", "error", err)
		return nil, err
	}
	list, err := cl.Tenants().AddTrustAnchors(context.Background(), req)
	if err != nil {
		b.logger.Error("AddTrustAnchors failed", "error", err)
		return nil, err
	}
	return list, nil
}

// ListTrustAnchors lists the connected tenant's trust anchors.
func (b *TenantBinding) ListTrustAnchors(tenantID string) (*transport.TrustAnchorList, error) {
	b.logger.Debug("ListTrustAnchors called", "tenantID", tenantID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("ListTrustAnchors failed", "error", err)
		return nil, err
	}
	list, err := cl.Tenants().ListTrustAnchors(context.Background(), tenantID)
	if err != nil {
		b.logger.Error("ListTrustAnchors failed", "error", err)
		return nil, err
	}
	return list, nil
}

// RemoveTrustAnchor withdraws one of the connected tenant's trust anchors.
func (b *TenantBinding) RemoveTrustAnchor(tenantID, fingerprint string) error {
	b.logger.Debug("RemoveTrustAnchor called", "tenantID", tenantID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("RemoveTrustAnchor failed", "error", err)
		return err
	}
	if err := cl.Tenants().RemoveTrustAnchor(context.Background(), tenantID, fingerprint); err != nil {
		b.logger.Error("RemoveTrustAnchor failed", "error", err)
		return err
	}
	return nil
}

// DEKStatus returns the caller tenant's DEK keyring: its algorithm, current
// version and every version's state. Never key material. An empty tenantID
// means the caller's tenant; any other tenant is refused by the server.
func (b *TenantBinding) DEKStatus(tenantID string) (*transport.TenantDEKStatusResponse, error) {
	b.logger.Debug("DEKStatus called", "tenantID", tenantID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("DEKStatus failed", "error", err)
		return nil, err
	}
	st, err := cl.DEK().TenantDEKStatus(context.Background(), &transport.TenantDEKRequest{TenantID: tenantID})
	if err != nil {
		b.logger.Error("DEKStatus failed", "error", err)
		return nil, err
	}
	return st, nil
}

// DEKRotate adds a key version to the caller tenant's keyring and makes it
// current, returning the keyring as DEKStatus does.
func (b *TenantBinding) DEKRotate(tenantID string) (*transport.TenantDEKStatusResponse, error) {
	b.logger.Debug("DEKRotate called", "tenantID", tenantID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("DEKRotate failed", "error", err)
		return nil, err
	}
	st, err := cl.DEK().TenantDEKRotate(context.Background(), &transport.TenantDEKRequest{TenantID: tenantID})
	if err != nil {
		b.logger.Error("DEKRotate failed", "error", err)
		return nil, err
	}
	return st, nil
}

// DEKRetire destroys an old version's key, irreversibly; the current
// version is refused. Returns the keyring as DEKStatus does.
func (b *TenantBinding) DEKRetire(tenantID string, version uint64) (*transport.TenantDEKStatusResponse, error) {
	b.logger.Debug("DEKRetire called", "tenantID", tenantID, "version", version)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("DEKRetire failed", "error", err)
		return nil, err
	}
	st, err := cl.DEK().TenantDEKRetire(context.Background(), &transport.TenantDEKRetireRequest{TenantID: tenantID, Version: version})
	if err != nil {
		b.logger.Error("DEKRetire failed", "error", err)
		return nil, err
	}
	return st, nil
}

// DEKRewrap re-encrypts a base64 ciphertext under the current version
// without revealing the plaintext. aadB64 must equal the AAD given at
// encryption (empty for none). A value that is not base64 is refused before
// any call, naming the field.
func (b *TenantBinding) DEKRewrap(tenantID, ciphertextB64, aadB64 string) (*transport.TenantDEKRewrapResponse, error) {
	b.logger.Debug("DEKRewrap called", "tenantID", tenantID)
	ciphertext, err := decodeDEKArg("ciphertext", ciphertextB64)
	if err != nil {
		return nil, err
	}
	aad, err := decodeDEKArg("aad", aadB64)
	if err != nil {
		return nil, err
	}
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("DEKRewrap failed", "error", err)
		return nil, err
	}
	rw, err := cl.DEK().TenantDEKRewrap(context.Background(), &transport.TenantDEKRewrapRequest{
		TenantID:   tenantID,
		Ciphertext: ciphertext,
		AAD:        aad,
	})
	if err != nil {
		b.logger.Error("DEKRewrap failed", "error", err)
		return nil, err
	}
	return rw, nil
}
