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

package node

import (
	"context"
	"path/filepath"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// standaloneAuditPath is the audit trail file a standalone node's backup
// captures, where qrdbd keeps it; empty for a node without a data directory.
func standaloneAuditPath(dataDir string) string {
	if dataDir == "" {
		return ""
	}
	return filepath.Join(dataDir, audit.DefaultTrailFile)
}

// newStandaloneUnits returns the backup units of a data plane over stg, whose
// writes fencer holds. Each data plane has its own, so none outlives its
// store. They refuse every backup until wireStandaloneBackup.
func newStandaloneUnits(stg storage.Storage, fencer server.BackupFencer) *server.StandaloneUnits {
	units := server.NewStandaloneUnits(nil)
	units.AttachSystem(stg, fencer)
	return units
}

// wireStandaloneBackup attaches the database list and the tenant catalog of
// svcNode to units, and marks every restore through svcNode.Backup as one a
// serving node was asked for. It runs before the services are published. A
// tenant service that cannot list the recorded tenants attaches no catalog,
// and every backup and restore is refused.
func wireStandaloneBackup(svcNode *lifecycle.Node, units *server.StandaloneUnits) {
	units.AttachDatabases(server.SystemDatabaseLister(svcNode.Database))
	catalog, _ := svcNode.Tenant.(server.TenantCatalogInventory)
	units.AttachCatalog(catalog)
	svcNode.Backup = servingBackup{BackupServicer: svcNode.Backup}
}

// servingBackup is the backup service of a node that serves. The transports
// mark their restores online themselves; a caller in the node's process
// reaches the service directly, and its restore would otherwise write under a
// running node.
type servingBackup struct {
	service.BackupServicer
}

// RestoreBackup restores as a request to a serving node.
func (b servingBackup) RestoreBackup(ctx context.Context, opts service.RestoreOptions) (*service.RestoreResult, error) {
	opts.Online = true
	return b.BackupServicer.RestoreBackup(ctx, opts)
}
