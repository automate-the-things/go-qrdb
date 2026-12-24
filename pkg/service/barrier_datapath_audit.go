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

package service

import (
	"context"
	"log/slog"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// WarnBarriersOffDataPath logs database.BarrierOffDataPathWarning once for
// every barrier-enabled database whose owning tenant serves it from the
// tenant's own store -- a volume- or raft-isolated tenant -- rather than from
// the per-database store the barrier wraps.
//
// database.Manager.Open warns for the records it can classify alone (a
// backend: raft database), but it cannot see tenant isolation, and
// CreateForTenantWithCredentials refuses such a barrier only for new
// databases. A record written before that refusal opens sealed and fails
// closed; once unsealed it is unprotected. The composition root calls this
// once the tenant service exists, so the operator is told at boot.
//
// A database with no owning tenant, the system tenant's, or one whose tenant
// cannot be read is skipped: its isolation is unknown here, and a lookup
// failure is the tenant service's to report.
func WarnBarriersOffDataPath(ctx context.Context, dbs []database.DatabaseInfo, tenants TenantInfoLookup, logger *slog.Logger) {
	if tenants == nil || logger == nil {
		return
	}
	for _, db := range dbs {
		if db.Barrier == nil || !db.Barrier.Enabled || db.TenantID == "" || tenantid.IsSystem(db.TenantID) {
			continue
		}
		info, err := tenants.GetTenant(ctx, db.TenantID)
		if err != nil || info == nil {
			continue
		}
		servedBy, offPath := isolationBarrierDataPath[info.EffectiveIsolationType()]
		if !offPath {
			continue
		}
		logger.Warn(database.BarrierOffDataPathWarning,
			slog.String("name", db.Name),
			slog.String("tenant", db.TenantID),
			slog.String("served_by", servedBy))
	}
}
