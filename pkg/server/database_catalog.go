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

package server

import (
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// managerCatalog adapts a database.Manager to the DatabaseCatalog interface so
// the REST service registry can resolve any persisted database to a namespaced
// view of the shared service set. It enforces the same per-tenant ownership
// semantics as the manager's *ForTenant operations -- database.OwnedBy, under
// which every tenant, the system tenant included, sees only databases it owns.
type managerCatalog struct {
	manager *database.Manager
}

// Compile-time interface check.
var _ DatabaseCatalog = (*managerCatalog)(nil)

// newManagerCatalog creates a DatabaseCatalog backed by the given manager.
func newManagerCatalog(manager *database.Manager) *managerCatalog {
	return &managerCatalog{manager: manager}
}

// DatabaseExists reports whether a database with the given name exists and is
// accessible to the given tenant. Only *database.NotFoundError means it does
// not; any other failure, such as a catalog read refused while the leader
// changes, is returned as it is.
func (c *managerCatalog) DatabaseExists(tenantID, name string) (bool, error) {
	_, err := c.manager.GetOwned(name, tenantID)
	var notFound *database.NotFoundError
	if errors.As(err, &notFound) {
		return false, nil
	}
	return err == nil, err
}
