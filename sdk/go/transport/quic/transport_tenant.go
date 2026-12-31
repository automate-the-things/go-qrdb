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

package quic

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/enrollconv"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/holderconv"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/placementsend"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/tenantconv"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/tenantinit"
)

// Compile-time interface assertion.
var _ transport.TenantClient = (*Transport)(nil)

// CreateTenant creates a new tenant via the QUIC tenant.Create handler.
func (t *Transport) CreateTenant(ctx context.Context, req *transport.CreateTenantRequest) (*transport.CreateTenantResponse, error) {
	if err := transport.RefuseConsumedPINs("CreateTenant", req); err != nil {
		return nil, err
	}
	if err := t.requireTLS(req); err != nil {
		return nil, err
	}
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	// A placement policy goes only to a server that lists
	// serving-set-placement as active: another would drop it.
	if err := placementsend.Require(ctx, req, t.Capabilities, permissionDeniedStatus); err != nil {
		return nil, err
	}

	payload, err := proto.Marshal(enrollconv.TenantCreateRequest(req))
	if err != nil {
		return nil, &transport.RequestError{Method: "CreateTenant", Err: err}
	}

	// call's error is already the *transport.RequestError carrying the
	// status and retry delay; a second wrapper would hide both from errors.As.
	respBytes, err := t.call(ctx, "tenant.Create", payload)
	if err != nil {
		return nil, err
	}

	var resp pb.TenantCreateResponse
	if err := proto.Unmarshal(respBytes, &resp); err != nil {
		return nil, &transport.RequestError{Method: "CreateTenant", Err: err}
	}

	return &transport.CreateTenantResponse{
		Tenant: quicProtoToTenantInfo(resp.GetTenant()),
		Admin:  enrollconv.AdminCredential(resp.GetAdmin()),
		SO:     enrollconv.SOCredential(resp.GetSo()),
	}, nil
}

// trustAnchorCall sends a trust-anchor request to op and decodes the
// tenant's anchors, when the op answers with them.
func (t *Transport) trustAnchorCall(ctx context.Context, method, op string, req proto.Message, decode bool) (*transport.TrustAnchorList, error) {
	payload, err := proto.Marshal(req)
	if err != nil {
		return nil, &transport.RequestError{Method: method, Err: err}
	}
	respBytes, err := t.call(ctx, op, payload)
	if err != nil {
		return nil, err
	}
	if !decode {
		return nil, nil
	}
	var resp pb.TrustAnchorListResponse
	if err := proto.Unmarshal(respBytes, &resp); err != nil {
		return nil, &transport.RequestError{Method: method, Err: err}
	}
	return enrollconv.TrustAnchors(&resp), nil
}

// AddTrustAnchors registers trust anchors of req.TenantID via the QUIC
// tenant.TrustAnchorAdd handler.
func (t *Transport) AddTrustAnchors(ctx context.Context, req *transport.AddTrustAnchorsRequest) (*transport.TrustAnchorList, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.trustAnchorCall(ctx, "AddTrustAnchors", "tenant.TrustAnchorAdd",
		&pb.TrustAnchorAddRequest{TenantId: req.TenantID, CertsPem: req.CertsPEM}, true)
}

// ListTrustAnchors lists tenantID's trust anchors via the QUIC
// tenant.TrustAnchorList handler.
func (t *Transport) ListTrustAnchors(ctx context.Context, tenantID string) (*transport.TrustAnchorList, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.trustAnchorCall(ctx, "ListTrustAnchors", "tenant.TrustAnchorList",
		&pb.TrustAnchorListRequest{TenantId: tenantID}, true)
}

// RemoveTrustAnchor withdraws one of tenantID's trust anchors via the QUIC
// tenant.TrustAnchorRemove handler.
func (t *Transport) RemoveTrustAnchor(ctx context.Context, tenantID, fingerprint string) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	_, err := t.trustAnchorCall(ctx, "RemoveTrustAnchor", "tenant.TrustAnchorRemove",
		&pb.TrustAnchorRemoveRequest{TenantId: tenantID, Fingerprint: fingerprint}, false)
	return err
}

// GetTenant retrieves a tenant by ID via the QUIC tenant.Get handler.
func (t *Transport) GetTenant(ctx context.Context, tenantID string) (*transport.GetTenantResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.TenantGetRequest{Id: tenantID})
	if err != nil {
		return nil, &transport.RequestError{Method: "GetTenant", Err: err}
	}

	respBytes, err := t.call(ctx, "tenant.Get", payload)
	if err != nil {
		return nil, err
	}

	var resp pb.TenantResponse
	if err := proto.Unmarshal(respBytes, &resp); err != nil {
		return nil, &transport.RequestError{Method: "GetTenant", Err: err}
	}

	return &transport.GetTenantResponse{Tenant: quicProtoToTenantInfo(&resp)}, nil
}

// ListTenants returns all tenants via the QUIC tenant.List handler.
func (t *Transport) ListTenants(ctx context.Context, req *transport.ListTenantsRequest) (*transport.ListTenantsResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.TenantListRequest{Status: string(req.GetStatus())})
	if err != nil {
		return nil, &transport.RequestError{Method: "ListTenants", Err: err}
	}
	respBytes, err := t.call(ctx, "tenant.List", payload)
	if err != nil {
		return nil, err
	}

	var resp pb.TenantListResponse
	if err := proto.Unmarshal(respBytes, &resp); err != nil {
		return nil, &transport.RequestError{Method: "ListTenants", Err: err}
	}

	tenants := make([]transport.TenantInfo, len(resp.GetTenants()))
	for i, pt := range resp.GetTenants() {
		tenants[i] = quicProtoToTenantInfo(pt)
	}

	return transport.EnforceStatusFilter(req, &transport.ListTenantsResponse{Tenants: tenants})
}

// ListDeletedTenants returns one page of retired tenant ids via the QUIC
// tenant.ListDeleted handler.
func (t *Transport) ListDeletedTenants(ctx context.Context, req *transport.ListDeletedTenantsRequest) (*transport.ListDeletedTenantsResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		req = &transport.ListDeletedTenantsRequest{}
	}
	payload, err := proto.Marshal(&pb.TenantListDeletedRequest{PageSize: req.PageSize, PageToken: req.PageToken})
	if err != nil {
		return nil, &transport.RequestError{Method: "ListDeletedTenants", Err: err}
	}
	respBytes, err := t.call(ctx, "tenant.ListDeleted", payload)
	if err != nil {
		return nil, err
	}
	var resp pb.TenantListDeletedResponse
	if err := proto.Unmarshal(respBytes, &resp); err != nil {
		return nil, &transport.RequestError{Method: "ListDeletedTenants", Err: err}
	}
	return tenantconv.ToListDeletedTenantsResponse(&resp), nil
}

// ReconcileDeletedTenants runs the deleted-tenant reconcile on the node serving
// the request via the QUIC tenant.ReconcileDeleted handler.
func (t *Transport) ReconcileDeletedTenants(ctx context.Context) (*transport.ReconcileDeletedTenantsResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	respBytes, err := t.call(ctx, "tenant.ReconcileDeleted", nil)
	if err != nil {
		return nil, err
	}
	var resp pb.TenantReconcileDeletedResponse
	if err := proto.Unmarshal(respBytes, &resp); err != nil {
		return nil, &transport.RequestError{Method: "ReconcileDeletedTenants", Err: err}
	}
	out := tenantconv.ToReconcileDeletedTenantsResponse(&resp)
	return out, transport.ReconcileFailure(out, nil)
}

// DeleteTenant removes a tenant via the QUIC tenant.Delete handler.
func (t *Transport) DeleteTenant(ctx context.Context, tenantID string) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.TenantDeleteRequest{Id: tenantID})
	if err != nil {
		return &transport.RequestError{Method: "DeleteTenant", Err: err}
	}

	_, err = t.call(ctx, "tenant.Delete", payload)
	if err != nil {
		return err
	}

	return nil
}

// UpdateTenant applies a partial update to an existing tenant via the QUIC tenant.Update handler.
func (t *Transport) UpdateTenant(ctx context.Context, req *transport.UpdateTenantRequest) (*transport.UpdateTenantResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	payload, err := proto.Marshal(tenantconv.UpdateRequest(req))
	if err != nil {
		return nil, &transport.RequestError{Method: "UpdateTenant", Err: err}
	}

	respBytes, err := t.call(ctx, "tenant.Update", payload)
	if err != nil {
		return nil, err
	}

	var resp pb.TenantResponse
	if err := proto.Unmarshal(respBytes, &resp); err != nil {
		return nil, &transport.RequestError{Method: "UpdateTenant", Err: err}
	}

	return &transport.UpdateTenantResponse{Tenant: quicProtoToTenantInfo(&resp)}, nil
}

// UpdateTenantQuotas sets the resource quotas for a tenant via the QUIC tenant.UpdateQuotas handler.
func (t *Transport) UpdateTenantQuotas(ctx context.Context, req *transport.UpdateTenantQuotasRequest) (*transport.UpdateTenantQuotasResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.TenantUpdateQuotasRequest{
		Id: req.TenantID,
		Quotas: &pb.TenantQuotas{
			MaxDatabases:          req.Quotas.MaxDatabases,
			MaxRaftGroups:         req.Quotas.MaxRaftGroups,
			MaxReplicasPerGroup:   req.Quotas.MaxReplicasPerGroup,
			MaxTotalReplicas:      req.Quotas.MaxTotalReplicas,
			MaxCollections:        req.Quotas.MaxCollections,
			MaxKeys:               req.Quotas.MaxKeys,
			MaxStorageBytes:       req.Quotas.MaxStorageBytes,
			MaxDatabaseSizeBytes:  req.Quotas.MaxDatabaseSizeBytes,
			MaxUsers:              req.Quotas.MaxUsers,
			MaxRoles:              req.Quotas.MaxRoles,
			MaxCertificates:       req.Quotas.MaxCertificates,
			MaxBackups:            req.Quotas.MaxBackups,
			MaxVectorDims:         req.Quotas.MaxVectorDims,
			MaxTsMetrics:          req.Quotas.MaxTSMetrics,
			SystemBarrierQuota:    req.Quotas.SystemBarrierQuota,
			MaxDedicatedWalGroups: req.Quotas.MaxDedicatedWALGroups,
			MaxSqliteDatabases:    req.Quotas.MaxSQLiteDatabases,
		},
	})
	if err != nil {
		return nil, &transport.RequestError{Method: "UpdateTenantQuotas", Err: err}
	}

	respBytes, err := t.call(ctx, "tenant.UpdateQuotas", payload)
	if err != nil {
		return nil, err
	}

	var resp pb.TenantResponse
	if err := proto.Unmarshal(respBytes, &resp); err != nil {
		return nil, &transport.RequestError{Method: "UpdateTenantQuotas", Err: err}
	}

	return &transport.UpdateTenantQuotasResponse{Tenant: quicProtoToTenantInfo(&resp)}, nil
}

// UpdateTenantEntitlements sets the feature entitlements for a tenant via the
// QUIC tenant.UpdateEntitlements handler.
func (t *Transport) UpdateTenantEntitlements(ctx context.Context, req *transport.UpdateTenantEntitlementsRequest) (*transport.UpdateTenantEntitlementsResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "UpdateTenantEntitlements", Err: &transport.NilRequestError{}}
	}

	payload, err := proto.Marshal(&pb.TenantUpdateEntitlementsRequest{
		Id: req.TenantID,
		Entitlements: &pb.TenantEntitlements{
			AllowedIsolationModes:     req.Entitlements.AllowedIsolationModes,
			AllowDedicatedRaft:        req.Entitlements.AllowDedicatedRaft,
			AllowVolumeStorage:        req.Entitlements.AllowVolumeStorage,
			AllowSystemManagedBarrier: req.Entitlements.AllowSystemManagedBarrier,
			AllowedBarrierModes:       req.Entitlements.AllowedBarrierModes,
			AllowDedicatedWal:         req.Entitlements.AllowDedicatedWAL,
			AllowSqliteVfs:            req.Entitlements.AllowSQLiteVFS,
			AllowedVolumePools:        req.Entitlements.AllowedVolumePools,
		},
	})
	if err != nil {
		return nil, &transport.RequestError{Method: "UpdateTenantEntitlements", Err: err}
	}

	respBytes, err := t.call(ctx, "tenant.UpdateEntitlements", payload)
	if err != nil {
		return nil, err
	}

	var resp pb.TenantResponse
	if err := proto.Unmarshal(respBytes, &resp); err != nil {
		return nil, &transport.RequestError{Method: "UpdateTenantEntitlements", Err: err}
	}

	return &transport.UpdateTenantEntitlementsResponse{Tenant: quicProtoToTenantInfo(&resp)}, nil
}

// SetTenantRegistration sets a tenant's account registration mode.
func (t *Transport) SetTenantRegistration(ctx context.Context, req *transport.SetTenantRegistrationRequest) (*transport.TenantRegistration, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "SetTenantRegistration", Err: &transport.NilRequestError{}}
	}
	payload, err := proto.Marshal(&pb.TenantSetRegistrationRequest{Id: req.TenantID, Mode: req.Mode})
	if err != nil {
		return nil, &transport.RequestError{Method: "SetTenantRegistration", Err: err}
	}
	return t.callRegistration(ctx, "SetTenantRegistration", "tenant.SetRegistration", payload)
}

// GetTenantRegistration reads a tenant's account registration mode.
func (t *Transport) GetTenantRegistration(ctx context.Context, tenantID string) (*transport.TenantRegistration, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	payload, err := proto.Marshal(&pb.TenantGetRegistrationRequest{Id: tenantID})
	if err != nil {
		return nil, &transport.RequestError{Method: "GetTenantRegistration", Err: err}
	}
	return t.callRegistration(ctx, "GetTenantRegistration", "tenant.GetRegistration", payload)
}

func (t *Transport) callRegistration(ctx context.Context, method, wireMethod string, payload []byte) (*transport.TenantRegistration, error) {
	respBytes, err := t.call(ctx, wireMethod, payload)
	if err != nil {
		return nil, err
	}
	var resp pb.TenantRegistrationResponse
	if err := proto.Unmarshal(respBytes, &resp); err != nil {
		return nil, &transport.RequestError{Method: method, Err: err}
	}
	return &transport.TenantRegistration{TenantID: resp.GetTenantId(), Mode: resp.GetMode(), Effective: resp.GetEffective()}, nil
}

// SetTenantEnrollment sets the enrollment settings req names.
func (t *Transport) SetTenantEnrollment(ctx context.Context, req *transport.SetTenantEnrollmentRequest) (*transport.TenantEnrollment, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "SetTenantEnrollment", Err: &transport.NilRequestError{}}
	}
	payload, err := proto.Marshal(&pb.TenantSetEnrollmentRequest{Id: req.TenantID, EkRequired: req.EKRequired})
	if err != nil {
		return nil, &transport.RequestError{Method: "SetTenantEnrollment", Err: err}
	}
	return t.callEnrollment(ctx, "SetTenantEnrollment", "tenant.SetEnrollment", payload)
}

// GetTenantEnrollment reads a tenant's enrollment settings.
func (t *Transport) GetTenantEnrollment(ctx context.Context, tenantID string) (*transport.TenantEnrollment, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	payload, err := proto.Marshal(&pb.TenantGetEnrollmentRequest{Id: tenantID})
	if err != nil {
		return nil, &transport.RequestError{Method: "GetTenantEnrollment", Err: err}
	}
	return t.callEnrollment(ctx, "GetTenantEnrollment", "tenant.GetEnrollment", payload)
}

func (t *Transport) callEnrollment(ctx context.Context, method, wireMethod string, payload []byte) (*transport.TenantEnrollment, error) {
	respBytes, err := t.call(ctx, wireMethod, payload)
	if err != nil {
		return nil, err
	}
	var resp pb.TenantEnrollmentResponse
	if err := proto.Unmarshal(respBytes, &resp); err != nil {
		return nil, &transport.RequestError{Method: method, Err: err}
	}
	return tenantconv.ToTenantEnrollment(&resp), nil
}

// ---------------------------------------------------------------------------
// Per-tenant barrier operations
//
// The barrier handlers use JSON wire payloads (matching the audit and auth
// factor frame conventions) since these schema-light operations do not warrant
// generating dedicated protobuf messages. Field shapes are defined server-side
// in pkg/api/quic/handlers_tenant_barrier.go.
// ---------------------------------------------------------------------------

// quicTenantBarrierInitBeginRequest mirrors the server-side wire schema for
// tenant.BarrierInitBegin.
type quicTenantBarrierInitBeginRequest struct {
	TenantID string `json:"tenant_id"`
}

// quicTenantBarrierInitBeginResponse mirrors the server-side wire schema of
// the tenant.BarrierInitBegin answer.
type quicTenantBarrierInitBeginResponse struct {
	Nonce   []byte `json:"nonce,omitempty"`
	Expires int64  `json:"expires,omitempty"`
}

// quicTenantBarrierInitRequest mirrors the server-side wire schema for
// tenant.BarrierInitComplete.
type quicTenantBarrierInitRequest struct {
	TenantID   string                             `json:"tenant_id"`
	Passphrase []byte                             `json:"passphrase,omitempty"`
	Threshold  int                                `json:"threshold,omitempty"`
	Shares     int                                `json:"shares,omitempty"`
	Strategy   string                             `json:"strategy,omitempty"`
	Officers   []transport.OfficerRegisterRequest `json:"officers,omitempty"`
	Policy     string                             `json:"policy,omitempty"`
	Nonce      []byte                             `json:"nonce,omitempty"`
	PublicKey  []byte                             `json:"public_key,omitempty"`
	Signature  []byte                             `json:"signature,omitempty"`
	// InitStatement is the first admin's signed init statement
	// (barrierinit.SignTenantInit).
	InitStatement []byte `json:"init_statement,omitempty"`
	// Roster and UnsealKeyCheck echo, on a Shamir init's second request,
	// the split the first prepared (tenantinit.Run).
	Roster         []byte `json:"roster,omitempty"`
	UnsealKeyCheck []byte `json:"unseal_key_check,omitempty"`
}

// quicTenantBarrierUnsealRequest mirrors the server-side wire schema for
// tenant.BarrierUnseal.
type quicTenantBarrierUnsealRequest struct {
	TenantID string `json:"tenant_id"`
	Key      []byte `json:"key,omitempty"`
}

// quicTenantBarrierSealRequest mirrors the server-side wire schema for
// tenant.BarrierSeal.
type quicTenantBarrierSealRequest struct {
	TenantID string `json:"tenant_id"`
}

// quicTenantBarrierStatusRequest mirrors the server-side wire schema for
// tenant.BarrierStatus.
type quicTenantBarrierStatusRequest struct {
	TenantID string `json:"tenant_id"`
}

// quicTenantBarrierInitResponse mirrors the server's ACTUAL wire shape
// (pkg/api/quic/handlers_tenant_barrier.go's quicTenantBarrierInitResponse):
// the server sends "share_count" as an int, never a "shares" array -- this
// struct used to decode a "shares"/[]string pair the server never sends, so
// ShareCount was always silently 0 over QUIC (found testing the Shamir
// inline-roster path end to end).
type quicTenantBarrierInitResponse struct {
	TenantID    string                              `json:"tenant_id"`
	Strategy    string                              `json:"strategy"`
	Threshold   int                                 `json:"threshold,omitempty"`
	TotalShares int                                 `json:"total_shares,omitempty"`
	ShareCount  int                                 `json:"share_count,omitempty"`
	Holders     []transport.TenantBarrierHolderCert `json:"holders,omitempty"`
	// Roster and UnsealKeyCheck are the Shamir split the owner signs.
	Roster         []byte `json:"roster,omitempty"`
	UnsealKeyCheck []byte `json:"unseal_key_check,omitempty"`
	// AdminPending is transport.TenantBarrierInitResponse.AdminPending.
	AdminPending bool `json:"admin_pending,omitempty"`
}

// quicTenantBarrierStatusResponse mirrors the server-side wire schema for
// tenant.BarrierStatus responses.
type quicTenantBarrierStatusResponse struct {
	TenantID        string `json:"tenant_id"`
	Sealed          bool   `json:"sealed"`
	Initialized     bool   `json:"initialized"`
	Strategy        string `json:"strategy"`
	HardwareBacked  bool   `json:"hardware_backed"`
	ShamirThreshold int    `json:"shamir_threshold,omitempty"`
	ShamirTotal     int    `json:"shamir_total,omitempty"`

	ClusterSeal *transport.ClusterSeal `json:"cluster_seal,omitempty"`

	KeyFingerprint string                              `json:"key_fingerprint,omitempty"`
	Nodes          []transport.TenantBarrierNode       `json:"nodes,omitempty"`
	KeyProvider    *transport.TenantBarrierKeyProvider `json:"key_provider,omitempty"`
}

// nilTenantBarrierRequestError is returned when a per-tenant barrier method
// is called with a nil request struct.
type nilTenantBarrierRequestError struct {
	Method string
}

// Error returns a human-readable description.
func (e *nilTenantBarrierRequestError) Error() string {
	return "transport: " + e.Method + ": nil request"
}

// tlsState returns the TLS state of this transport's QUIC connection, or nil
// when it carries frames over no connection of its own (NewFrameTransport).
func (t *Transport) tlsState() *tls.ConnectionState {
	if t.conn == nil {
		return nil
	}
	cs := t.conn.ConnectionState().TLS
	return &cs
}

// TenantBarrierInit initializes a per-tenant barrier via the QUIC
// tenant.BarrierInitBegin and tenant.BarrierInitComplete handlers, proving
// possession of req.Signer's key over this transport's one connection. Share
// material is never returned.
func (t *Transport) TenantBarrierInit(ctx context.Context, req *transport.TenantBarrierInitRequest) (*transport.TenantBarrierInitResponse, error) {
	if err := t.requireTLS(req); err != nil {
		return nil, err
	}
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "TenantBarrierInit", Err: &nilTenantBarrierRequestError{Method: "TenantBarrierInit"}}
	}
	return tenantinit.Run(req, func(round tenantinit.Round) (*transport.TenantBarrierInitResponse, error) {
		return t.tenantBarrierInitRound(ctx, req, round)
	})
}

// tenantBarrierInitRound issues one init/begin, init/complete pair of a
// tenant barrier init (tenantinit.Run).
func (t *Transport) tenantBarrierInitRound(ctx context.Context, req *transport.TenantBarrierInitRequest, round tenantinit.Round) (*transport.TenantBarrierInitResponse, error) {
	beginPayload, err := json.Marshal(quicTenantBarrierInitBeginRequest{TenantID: req.TenantID})
	if err != nil {
		return nil, &transport.RequestError{Method: "TenantBarrierInit", Err: err}
	}
	beginBytes, err := t.call(ctx, "tenant.BarrierInitBegin", beginPayload)
	if err != nil {
		return nil, err
	}
	var begin quicTenantBarrierInitBeginResponse
	if err := json.Unmarshal(beginBytes, &begin); err != nil {
		return nil, &transport.RequestError{Method: "TenantBarrierInit", Err: err}
	}
	proof, err := transport.ProveTenantBarrierInit(req.Signer, req.TenantID, begin.Nonce, t.tlsState())
	if err != nil {
		return nil, &transport.RequestError{Method: "TenantBarrierInit", Err: err}
	}

	wireReq := quicTenantBarrierInitRequest{
		TenantID:       req.TenantID,
		Passphrase:     req.Passphrase,
		Threshold:      req.Threshold,
		Shares:         req.Shares,
		Strategy:       req.Strategy,
		Officers:       req.Officers,
		Policy:         req.Policy,
		Nonce:          proof.Nonce,
		PublicKey:      proof.PublicKey,
		Signature:      proof.Signature,
		InitStatement:  round.Statement,
		Roster:         round.Roster,
		UnsealKeyCheck: round.UnsealKeyCheck,
	}
	if round.Complete {
		wireReq.Officers, wireReq.Policy = nil, ""
	}
	payload, err := json.Marshal(wireReq)
	if err != nil {
		return nil, &transport.RequestError{Method: "TenantBarrierInit", Err: err}
	}

	respBytes, err := t.call(ctx, "tenant.BarrierInitComplete", payload)
	if err != nil {
		return nil, err
	}

	// Empty body means none/passphrase strategy — return a minimal response
	// populated from the request.
	if len(respBytes) == 0 {
		return &transport.TenantBarrierInitResponse{TenantID: req.TenantID, Strategy: req.Strategy}, nil
	}

	var wire quicTenantBarrierInitResponse
	if err := json.Unmarshal(respBytes, &wire); err != nil {
		return nil, &transport.RequestError{Method: "TenantBarrierInit", Err: err}
	}
	return &transport.TenantBarrierInitResponse{
		TenantID:       wire.TenantID,
		Strategy:       wire.Strategy,
		ShareCount:     wire.ShareCount,
		Threshold:      wire.Threshold,
		TotalShares:    wire.TotalShares,
		Holders:        wire.Holders,
		Roster:         wire.Roster,
		UnsealKeyCheck: wire.UnsealKeyCheck,
		AdminPending:   wire.AdminPending,
	}, nil
}

// TenantBarrierSignedInitBegin returns a tenant barrier's init statement to
// sign away from the node: tenant.BarrierSignedInitBegin.
func (t *Transport) TenantBarrierSignedInitBegin(ctx context.Context, req *transport.TenantBarrierSignedInitBeginRequest) (*transport.TenantBarrierSignedInitBeginResponse, error) {
	if req == nil {
		return nil, &transport.RequestError{Method: "TenantBarrierSignedInitBegin", Err: &nilTenantBarrierRequestError{Method: "TenantBarrierSignedInitBegin"}}
	}
	var resp transport.TenantBarrierSignedInitBeginResponse
	if err := t.tenantBarrierSignedInitCall(ctx, "TenantBarrierSignedInitBegin", "tenant.BarrierSignedInitBegin", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TenantBarrierSignedInitComplete initializes a tenant barrier under the
// begun statement and the signature over it: tenant.BarrierSignedInitComplete.
func (t *Transport) TenantBarrierSignedInitComplete(ctx context.Context, req *transport.TenantBarrierSignedInitCompleteRequest) (*transport.TenantBarrierInitResponse, error) {
	if err := t.requireTLS(req); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "TenantBarrierSignedInitComplete", Err: &nilTenantBarrierRequestError{Method: "TenantBarrierSignedInitComplete"}}
	}
	var wire quicTenantBarrierInitResponse
	if err := t.tenantBarrierSignedInitCall(ctx, "TenantBarrierSignedInitComplete", "tenant.BarrierSignedInitComplete", req, &wire); err != nil {
		return nil, err
	}
	return &transport.TenantBarrierInitResponse{
		TenantID:       wire.TenantID,
		Strategy:       wire.Strategy,
		ShareCount:     wire.ShareCount,
		Threshold:      wire.Threshold,
		TotalShares:    wire.TotalShares,
		Holders:        wire.Holders,
		Roster:         wire.Roster,
		UnsealKeyCheck: wire.UnsealKeyCheck,
		AdminPending:   wire.AdminPending,
	}, nil
}

// tenantBarrierSignedInitCall sends one half of a signed init as msgType and
// decodes the reply into out; both halves always answer with a body.
func (t *Transport) tenantBarrierSignedInitCall(ctx context.Context, method, msgType string, req, out any) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	payload, err := json.Marshal(req)
	if err != nil {
		return &transport.RequestError{Method: method, Err: err}
	}
	respBytes, err := t.call(ctx, msgType, payload)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(respBytes, out); err != nil {
		return &transport.RequestError{Method: method, Err: err}
	}
	return nil
}

// TenantBarrierUnseal unseals a per-tenant barrier via the QUIC
// tenant.BarrierUnseal handler.
func (t *Transport) TenantBarrierUnseal(ctx context.Context, req *transport.TenantBarrierUnsealRequest) error {
	if err := t.requireTLS(req); err != nil {
		return err
	}
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	if req == nil {
		return &transport.RequestError{Method: "TenantBarrierUnseal", Err: &nilTenantBarrierRequestError{Method: "TenantBarrierUnseal"}}
	}

	payload, err := json.Marshal(quicTenantBarrierUnsealRequest{
		TenantID: req.TenantID,
		Key:      req.Key,
	})
	if err != nil {
		return &transport.RequestError{Method: "TenantBarrierUnseal", Err: err}
	}

	if _, err := t.call(ctx, "tenant.BarrierUnseal", payload); err != nil {
		return err
	}
	return nil
}

// TenantBarrierSeal seals a per-tenant barrier via the QUIC
// tenant.BarrierSeal handler.
func (t *Transport) TenantBarrierSeal(ctx context.Context, req *transport.TenantBarrierSealRequest) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	if req == nil {
		return &transport.RequestError{Method: "TenantBarrierSeal", Err: &nilTenantBarrierRequestError{Method: "TenantBarrierSeal"}}
	}

	payload, err := json.Marshal(quicTenantBarrierSealRequest{TenantID: req.TenantID})
	if err != nil {
		return &transport.RequestError{Method: "TenantBarrierSeal", Err: err}
	}

	if _, err := t.call(ctx, "tenant.BarrierSeal", payload); err != nil {
		return err
	}
	return nil
}

// TenantBarrierStatus returns the current sealed/initialized state and active
// strategy metadata for a per-tenant barrier via the QUIC
// tenant.BarrierStatus handler.
func (t *Transport) TenantBarrierStatus(ctx context.Context, req *transport.TenantBarrierStatusRequest) (*transport.TenantBarrierStatusResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "TenantBarrierStatus", Err: &nilTenantBarrierRequestError{Method: "TenantBarrierStatus"}}
	}

	payload, err := json.Marshal(quicTenantBarrierStatusRequest{TenantID: req.TenantID})
	if err != nil {
		return nil, &transport.RequestError{Method: "TenantBarrierStatus", Err: err}
	}

	respBytes, err := t.call(ctx, "tenant.BarrierStatus", payload)
	if err != nil {
		return nil, err
	}

	var wire quicTenantBarrierStatusResponse
	if err := json.Unmarshal(respBytes, &wire); err != nil {
		return nil, &transport.RequestError{Method: "TenantBarrierStatus", Err: err}
	}

	return &transport.TenantBarrierStatusResponse{
		TenantID:        wire.TenantID,
		Sealed:          wire.Sealed,
		Initialized:     wire.Initialized,
		Strategy:        wire.Strategy,
		HardwareBacked:  wire.HardwareBacked,
		ShamirThreshold: wire.ShamirThreshold,
		ShamirTotal:     wire.ShamirTotal,
		ClusterSeal:     wire.ClusterSeal,
		KeyFingerprint:  wire.KeyFingerprint,
		Nodes:           wire.Nodes,
		KeyProvider:     wire.KeyProvider,
	}, nil
}

// ---------------------------------------------------------------------------
// Proto conversion helpers
// ---------------------------------------------------------------------------

// quicProtoToTenantInfo converts a protobuf TenantResponse to a transport.TenantInfo.
func quicProtoToTenantInfo(resp *pb.TenantResponse) transport.TenantInfo {
	if resp == nil {
		return transport.TenantInfo{}
	}

	info := transport.TenantInfo{
		ID:            resp.GetId(),
		Name:          resp.GetName(),
		IsolationType: transport.TenantIsolationType(resp.GetIsolationType()),
		VolumePool:    resp.GetVolumePool(),
		Description:   resp.GetDescription(),
		Metadata:      resp.GetMetadata(),
		Status:        transport.TenantStatus(resp.GetStatus()),
	}
	if r := resp.GetRefusal(); r != nil {
		info.Refusal = &transport.TenantRefusal{Code: r.GetCode(), Message: r.GetMessage()}
	}

	if pbQ := resp.GetQuotas(); pbQ != nil {
		info.Quotas = &transport.TenantQuotas{
			MaxDatabases:          pbQ.GetMaxDatabases(),
			MaxRaftGroups:         pbQ.GetMaxRaftGroups(),
			MaxReplicasPerGroup:   pbQ.GetMaxReplicasPerGroup(),
			MaxTotalReplicas:      pbQ.GetMaxTotalReplicas(),
			MaxCollections:        pbQ.GetMaxCollections(),
			MaxKeys:               pbQ.GetMaxKeys(),
			MaxStorageBytes:       pbQ.GetMaxStorageBytes(),
			MaxDatabaseSizeBytes:  pbQ.GetMaxDatabaseSizeBytes(),
			MaxUsers:              pbQ.GetMaxUsers(),
			MaxRoles:              pbQ.GetMaxRoles(),
			MaxCertificates:       pbQ.GetMaxCertificates(),
			MaxBackups:            pbQ.GetMaxBackups(),
			MaxVectorDims:         pbQ.GetMaxVectorDims(),
			MaxTSMetrics:          pbQ.GetMaxTsMetrics(),
			SystemBarrierQuota:    pbQ.GetSystemBarrierQuota(),
			MaxDedicatedWALGroups: pbQ.GetMaxDedicatedWalGroups(),
			MaxSQLiteDatabases:    pbQ.GetMaxSqliteDatabases(),
		}
	}

	if pbE := resp.GetEntitlements(); pbE != nil {
		info.Entitlements = &transport.TenantEntitlements{
			AllowedIsolationModes:     pbE.GetAllowedIsolationModes(),
			AllowDedicatedRaft:        pbE.GetAllowDedicatedRaft(),
			AllowVolumeStorage:        pbE.GetAllowVolumeStorage(),
			AllowSystemManagedBarrier: pbE.GetAllowSystemManagedBarrier(),
			AllowedBarrierModes:       pbE.GetAllowedBarrierModes(),
			AllowDedicatedWAL:         pbE.GetAllowDedicatedWal(),
			AllowSQLiteVFS:            pbE.GetAllowSqliteVfs(),
			AllowedVolumePools:        pbE.GetAllowedVolumePools(),
		}
	}

	if ts := resp.GetCreatedAt(); ts != "" {
		if parsed, err := time.Parse(time.RFC3339, ts); err == nil {
			info.CreatedAt = parsed
		}
	}
	if ts := resp.GetUpdatedAt(); ts != "" {
		if parsed, err := time.Parse(time.RFC3339, ts); err == nil {
			info.UpdatedAt = parsed
		}
	}

	return info
}

// ---------------------------------------------------------------------------
// Tenant barrier share holders
// ---------------------------------------------------------------------------

// tenantHolderRequest refuses a nil tenant holder request.
func tenantHolderRequest(method string, isNil bool) error {
	if isNil {
		return &transport.RequestError{Method: method, Err: &nilTenantBarrierRequestError{Method: method}}
	}
	return nil
}

// TenantBarrierOfficerRegister enrols a share holder of a tenant barrier.
func (t *Transport) TenantBarrierOfficerRegister(ctx context.Context, req *transport.TenantOfficerRegisterRequest) (*transport.OfficerRegisterResponse, error) {
	if err := tenantHolderRequest("TenantBarrierOfficerRegister", req == nil); err != nil {
		return nil, err
	}
	in, err := holderconv.TenantRegisterToPB(req)
	if err != nil {
		return nil, err
	}
	var resp pb.TenantBarrierOfficerRegisterResponse
	if err := t.callPB(ctx, "tenant.BarrierOfficerRegister", in, &resp); err != nil {
		return nil, err
	}
	return holderconv.TenantRegisterFromPB(&resp), nil
}

// TenantBarrierOfficerList lists a tenant barrier's holders.
func (t *Transport) TenantBarrierOfficerList(ctx context.Context, tenantID string) ([]*transport.OfficerStatus, error) {
	var resp pb.TenantBarrierOfficerListResponse
	if err := t.callPB(ctx, "tenant.BarrierOfficerList", &pb.TenantBarrierOfficerListRequest{TenantId: tenantID}, &resp); err != nil {
		return nil, err
	}
	return holderconv.StatusesFromPB(resp.GetOfficers()), nil
}

// TenantBarrierShareClaimBegin issues a claim nonce to a tenant holder.
func (t *Transport) TenantBarrierShareClaimBegin(ctx context.Context, req *transport.TenantShareClaimBeginRequest) (*transport.ShareClaimBeginResponse, error) {
	if err := tenantHolderRequest("TenantBarrierShareClaimBegin", req == nil); err != nil {
		return nil, err
	}
	var resp pb.TenantBarrierShareClaimBeginResponse
	if err := t.callPB(ctx, "tenant.BarrierShareClaimBegin", &pb.TenantBarrierShareClaimBeginRequest{TenantId: req.TenantID, Username: req.Username}, &resp); err != nil {
		return nil, err
	}
	return &transport.ShareClaimBeginResponse{NonceHex: resp.GetNonceHex(), ExpiresAt: time.Unix(resp.GetExpires(), 0)}, nil
}

// TenantBarrierShareClaimComplete delivers a tenant holder's sealed envelope
// exactly once.
func (t *Transport) TenantBarrierShareClaimComplete(ctx context.Context, req *transport.TenantShareClaimCompleteRequest) (*transport.ShareClaimCompleteResponse, error) {
	if err := tenantHolderRequest("TenantBarrierShareClaimComplete", req == nil); err != nil {
		return nil, err
	}
	var resp pb.TenantBarrierShareClaimCompleteResponse
	in := &pb.TenantBarrierShareClaimCompleteRequest{TenantId: req.TenantID, Username: req.Username, NonceHex: req.NonceHex, Signature: req.Signature}
	if err := t.callPB(ctx, "tenant.BarrierShareClaimComplete", in, &resp); err != nil {
		return nil, err
	}
	return &transport.ShareClaimCompleteResponse{ShareIndex: int(resp.GetShareIndex()), Envelope: resp.GetEnvelope()}, nil
}

// TenantBarrierQuorumBegin issues a tenant holder's quorum challenge.
func (t *Transport) TenantBarrierQuorumBegin(ctx context.Context, req *transport.TenantQuorumBeginRequest) (*transport.QuorumChallenge, error) {
	if err := tenantHolderRequest("TenantBarrierQuorumBegin", req == nil); err != nil {
		return nil, err
	}
	var resp pb.BarrierQuorumChallenge
	if err := t.callPB(ctx, "tenant.BarrierQuorumBegin", holderconv.TenantBeginToPB(req), &resp); err != nil {
		return nil, err
	}
	return holderconv.ChallengeFromPB(&resp), nil
}

// TenantBarrierQuorumSubmit submits one authenticated tenant holder's share.
func (t *Transport) TenantBarrierQuorumSubmit(ctx context.Context, req *transport.TenantQuorumSubmitRequest) (*transport.QuorumOutcome, error) {
	if err := t.requireTLS(req); err != nil {
		return nil, err
	}
	if err := tenantHolderRequest("TenantBarrierQuorumSubmit", req == nil); err != nil {
		return nil, err
	}
	var resp pb.BarrierQuorumOutcome
	if err := t.callPB(ctx, "tenant.BarrierQuorumSubmit", holderconv.TenantSubmitToPB(req), &resp); err != nil {
		return nil, err
	}
	return holderconv.OutcomeFromPB(&resp), nil
}

// TenantBarrierRekeyStart opens a rekey round on a tenant barrier.
func (t *Transport) TenantBarrierRekeyStart(ctx context.Context, req *transport.TenantRekeyStartRequest) (*transport.QuorumRound, error) {
	if err := tenantHolderRequest("TenantBarrierRekeyStart", req == nil); err != nil {
		return nil, err
	}
	var resp pb.BarrierQuorumRound
	if err := t.callPB(ctx, "tenant.BarrierRekeyStart", holderconv.TenantRekeyToPB(req), &resp); err != nil {
		return nil, err
	}
	return holderconv.RoundFromPB(&resp), nil
}

// TenantBarrierOfficerRevoke revokes a tenant holder through a quorum-gated
// rekey.
func (t *Transport) TenantBarrierOfficerRevoke(ctx context.Context, req *transport.TenantOfficerRevokeRequest) (*transport.QuorumRound, error) {
	if err := tenantHolderRequest("TenantBarrierOfficerRevoke", req == nil); err != nil {
		return nil, err
	}
	var resp pb.BarrierQuorumRound
	if err := t.callPB(ctx, "tenant.BarrierOfficerRevoke", holderconv.TenantRevokeToPB(req), &resp); err != nil {
		return nil, err
	}
	return holderconv.RoundFromPB(&resp), nil
}

// TenantBarrierRecoveryOfficerRegister enrolls a holder in a tenant
// barrier's recovery domain.
func (t *Transport) TenantBarrierRecoveryOfficerRegister(ctx context.Context, req *transport.TenantOfficerRegisterRequest) (*transport.OfficerRegisterResponse, error) {
	if err := tenantHolderRequest("TenantBarrierRecoveryOfficerRegister", req == nil); err != nil {
		return nil, err
	}
	in, err := holderconv.TenantRegisterToPB(req)
	if err != nil {
		return nil, err
	}
	var resp pb.TenantBarrierOfficerRegisterResponse
	if err := t.callPB(ctx, "tenant.BarrierRecoveryOfficerRegister", in, &resp); err != nil {
		return nil, err
	}
	return holderconv.TenantRegisterFromPB(&resp), nil
}

// TenantBarrierRecoveryOfficerList lists a tenant barrier's recovery holders.
func (t *Transport) TenantBarrierRecoveryOfficerList(ctx context.Context, tenantID string) ([]*transport.OfficerStatus, error) {
	var resp pb.TenantBarrierOfficerListResponse
	if err := t.callPB(ctx, "tenant.BarrierRecoveryOfficerList", &pb.TenantBarrierOfficerListRequest{TenantId: tenantID}, &resp); err != nil {
		return nil, err
	}
	return holderconv.StatusesFromPB(resp.GetOfficers()), nil
}

// TenantBarrierRecoveryShareClaimBegin issues a claim nonce to a tenant
// recovery holder.
func (t *Transport) TenantBarrierRecoveryShareClaimBegin(ctx context.Context, req *transport.TenantShareClaimBeginRequest) (*transport.ShareClaimBeginResponse, error) {
	if err := tenantHolderRequest("TenantBarrierRecoveryShareClaimBegin", req == nil); err != nil {
		return nil, err
	}
	var resp pb.TenantBarrierShareClaimBeginResponse
	if err := t.callPB(ctx, "tenant.BarrierRecoveryShareClaimBegin", &pb.TenantBarrierShareClaimBeginRequest{TenantId: req.TenantID, Username: req.Username}, &resp); err != nil {
		return nil, err
	}
	return &transport.ShareClaimBeginResponse{NonceHex: resp.GetNonceHex(), ExpiresAt: time.Unix(resp.GetExpires(), 0)}, nil
}

// TenantBarrierRecoveryShareClaimComplete delivers a tenant recovery
// holder's sealed envelope exactly once.
func (t *Transport) TenantBarrierRecoveryShareClaimComplete(ctx context.Context, req *transport.TenantShareClaimCompleteRequest) (*transport.ShareClaimCompleteResponse, error) {
	if err := tenantHolderRequest("TenantBarrierRecoveryShareClaimComplete", req == nil); err != nil {
		return nil, err
	}
	var resp pb.TenantBarrierShareClaimCompleteResponse
	in := &pb.TenantBarrierShareClaimCompleteRequest{TenantId: req.TenantID, Username: req.Username, NonceHex: req.NonceHex, Signature: req.Signature}
	if err := t.callPB(ctx, "tenant.BarrierRecoveryShareClaimComplete", in, &resp); err != nil {
		return nil, err
	}
	return &transport.ShareClaimCompleteResponse{ShareIndex: int(resp.GetShareIndex()), Envelope: resp.GetEnvelope()}, nil
}

// TenantBarrierRecoveryGenerate splits a fresh recovery key for a tenant
// barrier over its recovery holders.
func (t *Transport) TenantBarrierRecoveryGenerate(ctx context.Context, req *transport.TenantRecoveryGenerateRequest) (*transport.BarrierRecoveryKeysResponse, error) {
	if err := tenantHolderRequest("TenantBarrierRecoveryGenerate", req == nil); err != nil {
		return nil, err
	}
	in, err := holderconv.TenantRecoveryGenerateToPB(req)
	if err != nil {
		return nil, &transport.RequestError{Method: "TenantBarrierRecoveryGenerate", Err: err}
	}
	var resp pb.BarrierRecoveryKeysResponse
	if err := t.callPB(ctx, "tenant.BarrierRecoveryGenerate", in, &resp); err != nil {
		return nil, err
	}
	return holderconv.RecoveryKeysFromPB(&resp), nil
}
