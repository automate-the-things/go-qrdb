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

package database

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
)

// RelocateTenantDataDirs rewrites the data directory of every record of
// tenantID's databases that lies under fromRoot to the same path under
// toRoot, and closes a database this Manager holds open from fromRoot so
// its next open uses the rewritten path. A record outside fromRoot, or with
// no data directory of its own, is left as it is.
func (m *Manager) RelocateTenantDataDirs(ctx context.Context, tenantID, fromRoot, toRoot string) error {
	if fromRoot == "" || toRoot == "" || filepath.Clean(fromRoot) == filepath.Clean(toRoot) {
		return nil
	}
	cat, err := m.catalog("relocate database")
	if err != nil {
		return err
	}
	metas, err := cat.ListTenant(ctx, tenantID)
	if err != nil {
		return fmt.Errorf("database: list the databases of tenant %s: %w", tenantID, err)
	}
	for _, meta := range metas {
		moved, ok := relocatedPath(meta.DataDir, fromRoot, toRoot)
		if !ok {
			continue
		}
		// The store root's identity record (adoptedRootsFile) follows the
		// record's DataDir: it is recorded under the new path before the
		// update, and under the old one until the update has committed,
		// so a drop finds it whichever path the catalog names (D4).
		dbDir := m.dbDir(meta.TenantID, meta.Name)
		if err := m.relocateStoreRoots(dbDir, fromRoot, toRoot, false); err != nil {
			return fmt.Errorf("database: relocate the store root records of %s of tenant %s: %w", meta.Name, tenantID, err)
		}
		if err := cat.Update(ctx, meta.TenantID, meta.Name, meta.Incarnation, func(rec *DatabaseMeta) error {
			if next, under := relocatedPath(rec.DataDir, fromRoot, toRoot); under {
				rec.DataDir = next
			}
			return nil
		}); err != nil {
			return fmt.Errorf("database: relocate %s of tenant %s to %s: %w", meta.Name, tenantID, moved, err)
		}
		if err := m.relocateStoreRoots(dbDir, fromRoot, toRoot, true); err != nil {
			return fmt.Errorf("database: forget the old store root records of %s of tenant %s: %w", meta.Name, tenantID, err)
		}
		key := keyFor(meta.TenantID, meta.Name)
		val, open := m.databases.Load(key)
		if !open {
			continue
		}
		db := val.(*Database) //nolint:errcheck // type assertion on a value this container only ever holds
		if _, under := relocatedPath(db.DataDir(), fromRoot, toRoot); !under {
			continue
		}
		if m.databases.CompareAndDelete(key, db) {
			if err := db.Close(); err != nil {
				return fmt.Errorf("database: close %s of tenant %s at its old root: %w", meta.Name, tenantID, err)
			}
		}
	}
	return nil
}

// relocatedPath returns dir rebased from fromRoot onto toRoot, and whether
// dir lies under fromRoot.
func relocatedPath(dir, fromRoot, toRoot string) (string, bool) {
	if dir == "" {
		return "", false
	}
	rel, err := filepath.Rel(filepath.Clean(fromRoot), filepath.Clean(dir))
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", false
	}
	return filepath.Join(toRoot, rel), true
}
