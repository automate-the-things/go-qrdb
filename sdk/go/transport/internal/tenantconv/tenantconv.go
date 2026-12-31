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

// Package tenantconv converts protobuf tenant messages into the
// transport-neutral tenant types. It is shared by the gRPC and Unix
// (gRPC-over-UDS) transports, which exchange the SAME protobuf types, so the
// conversion lives in exactly one place instead of being duplicated per
// transport. It is internal: only the transport implementations may import it.
package tenantconv

import (
	"time"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// UpdateRequest converts an SDK UpdateTenantRequest to its protobuf form.
// A non-nil Metadata, even an empty one, is sent as a present
// TenantMetadata message, so the server can tell "clear" from "unchanged".
func UpdateRequest(req *transport.UpdateTenantRequest) *pb.TenantUpdateRequest {
	out := &pb.TenantUpdateRequest{
		Id:            req.TenantID,
		Name:          req.Name,
		IsolationType: string(req.IsolationType),
		Description:   req.Description,
	}
	if req.Metadata != nil {
		out.Metadata = &pb.TenantMetadata{Entries: req.Metadata}
	}
	if req.Status != nil {
		s := string(*req.Status)
		out.Status = &s
	}
	if req.IsolationPolicy != nil {
		p := *req.IsolationPolicy
		out.IsolationPolicy = &p
	}
	return out
}

// ToTenantInfo converts a protobuf TenantResponse into a transport.TenantInfo.
// A nil response yields the zero value. Quotas and Entitlements are populated
// only when present on the wire; timestamps are parsed best-effort (a malformed
// timestamp leaves the corresponding field at its zero value).
func ToTenantInfo(resp *pb.TenantResponse) transport.TenantInfo {
	if resp == nil {
		return transport.TenantInfo{}
	}

	info := transport.TenantInfo{
		ID:              resp.GetId(),
		Name:            resp.GetName(),
		IsolationType:   transport.TenantIsolationType(resp.GetIsolationType()),
		VolumePool:      resp.GetVolumePool(),
		Description:     resp.GetDescription(),
		Metadata:        resp.GetMetadata(),
		Status:          transport.TenantStatus(resp.GetStatus()),
		IsolationPolicy: resp.GetIsolationPolicy(),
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

// ToTenantEnrollment converts protobuf enrollment settings into their
// transport form. A nil response yields nil. UpdatedAt is RFC 3339 on the
// wire; an absent or malformed one leaves the field zero.
func ToTenantEnrollment(resp *pb.TenantEnrollmentResponse) *transport.TenantEnrollment {
	if resp == nil {
		return nil
	}
	out := &transport.TenantEnrollment{
		TenantID:      resp.GetTenantId(),
		EKRequired:    resp.GetEkRequired(),
		EKRequiredSet: resp.GetEkRequiredSet(),
		UpdatedBy:     resp.GetUpdatedBy(),
	}
	if parsed, err := time.Parse(time.RFC3339, resp.GetUpdatedAt()); err == nil {
		out.UpdatedAt = parsed
	}
	return out
}

// ToListDeletedTenantsResponse converts a protobuf page of retired tenant ids
// into its transport form. A nil response yields an empty page. Timestamps are
// RFC 3339 on the wire; an absent or malformed one leaves the field zero.
func ToListDeletedTenantsResponse(resp *pb.TenantListDeletedResponse) *transport.ListDeletedTenantsResponse {
	out := &transport.ListDeletedTenantsResponse{Tenants: []transport.DeletedTenant{}}
	if resp == nil {
		return out
	}
	out.NextPageToken = resp.GetNextPageToken()
	for _, d := range resp.GetTenants() {
		dt := transport.DeletedTenant{
			ID:            d.GetId(),
			Name:          d.GetName(),
			IsolationType: transport.TenantIsolationType(d.GetIsolationType()),
			VolumePool:    d.GetVolumePool(),
		}
		if parsed, err := time.Parse(time.RFC3339, d.GetCreatedAt()); err == nil {
			dt.CreatedAt = parsed
		}
		if parsed, err := time.Parse(time.RFC3339, d.GetDeletedAt()); err == nil {
			dt.DeletedAt = parsed
		}
		out.Tenants = append(out.Tenants, dt)
	}
	return out
}

// ToReconcileDeletedTenantsResponse converts a protobuf deleted-tenant
// reconcile report into its transport form. A nil response yields a zero
// report.
func ToReconcileDeletedTenantsResponse(resp *pb.TenantReconcileDeletedResponse) *transport.ReconcileDeletedTenantsResponse {
	out := &transport.ReconcileDeletedTenantsResponse{}
	if resp == nil {
		return out
	}
	out.Inspected = int(resp.GetInspected())
	for _, r := range resp.GetReclaimed() {
		out.Reclaimed = append(out.Reclaimed, transport.TenantResiduePath{TenantID: r.GetTenantId(), Path: r.GetPath()})
	}
	for _, s := range resp.GetSkipped() {
		out.Skipped = append(out.Skipped, transport.TenantResiduePath{TenantID: s.GetTenantId(), Path: s.GetPath(), Reason: s.GetReason()})
	}
	for _, f := range resp.GetFailed() {
		out.Failed = append(out.Failed, transport.TenantResidueFailure{TenantID: f.GetTenantId(), Op: f.GetOp(), Path: f.GetPath(), Error: f.GetError()})
	}
	return out
}
