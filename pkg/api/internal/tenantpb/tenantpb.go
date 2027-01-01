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

// Package tenantpb converts a tenant's limits, entitlements and plan request
// between the service layer's types and the wire's, for the transports that
// serve the tenant RPCs over protobuf.
package tenantpb

import (
	"time"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// Quotas returns q on the wire, nil for a nil q. The use a record counts is
// not part of it.
func Quotas(q *quota.Quotas) *pb.TenantQuotas {
	if q == nil {
		return nil
	}
	return &pb.TenantQuotas{
		MaxDatabases:          q.MaxDatabases,
		MaxRaftGroups:         q.MaxRaftGroups,
		MaxReplicasPerGroup:   q.MaxReplicasPerGroup,
		MaxTotalReplicas:      q.MaxTotalReplicas,
		MaxCollections:        q.MaxCollections,
		MaxKeys:               q.MaxKeys,
		MaxStorageBytes:       q.MaxStorageBytes,
		MaxDatabaseSizeBytes:  q.MaxDatabaseSizeBytes,
		MaxUsers:              q.MaxUsers,
		MaxRoles:              q.MaxRoles,
		MaxCertificates:       q.MaxCertificates,
		MaxBackups:            q.MaxBackups,
		MaxVectorDims:         q.MaxVectorDims,
		MaxTsMetrics:          q.MaxTSMetrics,
		SystemBarrierQuota:    q.SystemBarrierQuota,
		MaxDedicatedWalGroups: q.MaxDedicatedWALGroups,
		MaxSqliteDatabases:    q.MaxSQLiteDatabases,
		Layers:                q.Layers,
	}
}

// Entitlements returns e on the wire, nil for a nil e.
func Entitlements(e *quota.Entitlements) *pb.TenantEntitlements {
	if e == nil {
		return nil
	}
	out := &pb.TenantEntitlements{
		AllowedIsolationModes:     e.AllowedIsolationModes,
		AllowDedicatedRaft:        e.AllowDedicatedRaft,
		AllowVolumeStorage:        e.AllowVolumeStorage,
		AllowSystemManagedBarrier: e.AllowSystemManagedBarrier,
		AllowedBarrierModes:       e.AllowedBarrierModes,
		AllowDedicatedWal:         e.AllowDedicatedWAL,
		AllowSqliteVfs:            e.AllowSQLiteVFS,
		AllowedVolumePools:        e.AllowedVolumePools,
	}
	if len(e.Layers) > 0 {
		out.Layers = make(map[string]*pb.TenantEntitlementValue, len(e.Layers))
		for name, v := range e.Layers {
			out.Layers[name] = &pb.TenantEntitlementValue{Granted: v.Granted, Names: v.Names}
		}
	}
	return out
}

// EntitlementLayers returns the layers' entitlements a request carries, nil
// when it carries none.
func EntitlementLayers(layers map[string]*pb.TenantEntitlementValue) map[string]quota.EntitlementValue {
	if len(layers) == 0 {
		return nil
	}
	out := make(map[string]quota.EntitlementValue, len(layers))
	for name, v := range layers {
		out[name] = quota.EntitlementValue{Granted: v.GetGranted(), Names: v.GetNames()}
	}
	return out
}

// PlanRequest returns r on the wire, nil for a nil r.
func PlanRequest(r *tenant.PlanRequest) *pb.TenantPlanRequest {
	if r == nil {
		return nil
	}
	return &pb.TenantPlanRequest{
		Plan:         r.Plan,
		Quotas:       Quotas(r.Quotas),
		Entitlements: Entitlements(r.Entitlements),
		RequestedAt:  r.RequestedAt.Format(time.RFC3339Nano),
	}
}
