// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package database

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// FollowCatalogRecord brings this node in line with the catalog record of
// tenantID's database name as it is now, without waiting for an access to the
// database: the catalog watch calls it when a change to the record is
// applied on this node, so a setting another node wrote (its etcd listener
// above all) is followed as it commits.
//
// A database this node holds open is reconciled with the record exactly as
// an access revalidates it: it adopts the record's settings, takes or clears
// a drop fence, and is released when the record is gone or names another
// incarnation (release tells the EtcdObserver nil). A record this node does
// not hold open, and that no other node holds, is opened, as ListForTenant
// opens it, so a create through another node is followed too.
func (m *Manager) FollowCatalogRecord(ctx context.Context, tenantID, name string) error {
	cat, err := m.catalog("follow database record")
	if err != nil {
		return err
	}
	key := keyFor(tenantID, name)
	meta, err := cat.Get(ctx, key.tenant, key.name)
	var notFound *NotFoundError
	if err != nil && !errors.As(err, &notFound) {
		return err
	}
	recorded := err == nil
	if db, ok := m.Local(key.name, key.tenant); ok {
		released, err := m.reconcile(ctx, cat, key, db, meta, recorded)
		if err != nil || !released {
			return err
		}
	}
	if !recorded {
		return nil
	}
	if _, held := m.ownerRefusal(key, meta); held {
		return nil
	}
	_, err = m.openRecord(ctx, key, meta)
	var opening *AlreadyExistsError
	if errors.As(err, &opening) {
		// Another operation on this node held the name past the wait (a
		// create here whose record this is, say): it stores the entry
		// itself.
		return nil
	}
	if errors.As(err, &notFound) {
		// A drop held the name while this waited, and the record it read
		// is gone or names another incarnation: there is nothing to open.
		return nil
	}
	return err
}

// FollowCatalog brings this node in line with every catalog record, as
// FollowCatalogRecord does for one: the catalog watch runs it once it is
// registered and after every gap in it, when a change may have been applied
// with no event delivered. It follows every tenant the system store records
// a database of, and every tenant this node holds a database of. The latter
// covers an isolated tenant, whose records live in its home store: the
// node's watch does not see that store's writes, so this pass is the one
// that releases or updates what the tenant changed through another node.
// A tenant that fails to follow does not stop the others; their errors are
// joined.
func (m *Manager) FollowCatalog(ctx context.Context) error {
	cat, err := m.catalog("follow database catalog")
	if err != nil {
		return err
	}
	metas, err := cat.List(ctx)
	if err != nil {
		return err
	}
	tenants := make(map[string]struct{}, len(metas))
	for _, meta := range metas {
		tenants[tenantid.Normalize(meta.TenantID)] = struct{}{}
	}
	m.databases.Range(func(key, _ any) bool {
		if k, ok := key.(dbKey); ok {
			tenants[k.tenant] = struct{}{}
		}
		return true
	})
	var errs []error
	for t := range tenants {
		if _, err := m.followTenant(ctx, cat, t); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
