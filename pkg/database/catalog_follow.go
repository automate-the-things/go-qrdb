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
	"log/slog"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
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
	if err := validateRecordKey(key); err != nil {
		return err
	}
	readAt := m.settingsClock.Load()
	meta, err := cat.Get(ctx, key.tenant, key.name)
	var notFound *NotFoundError
	if err != nil && !errors.As(err, &notFound) {
		return err
	}
	recorded := err == nil
	if recorded {
		if err := validateRecordMeta(key, meta); err != nil {
			return err
		}
	}
	if db, ok := m.Local(key.name, key.tenant); ok {
		released, err := m.reconcile(ctx, cat, key, db, meta, recorded, readAt)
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
	db, err := m.openRecord(ctx, key, meta)
	if err == nil {
		// openRecord may return the database another opener stored while
		// this waited on its claim, opened from the record that opener read:
		// an older one than meta, perhaps. It is reconciled with meta, so
		// the change this follow was called for is not consumed by it.
		_, err = m.reconcile(ctx, cat, key, db, meta, true, readAt)
		return err
	}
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

// SetCatalogTenants sets the function FollowCatalog asks for the tenants
// whose catalog records live in a home of their own (isolated tenants). The
// system catalog does not list them, so without it a pass never finds an
// isolated tenant's first database on a node that holds none of its
// databases yet. nil clears it.
func (m *Manager) SetCatalogTenants(fn func() []string) {
	if fn == nil {
		m.catalogTenants.Store(nil)
		return
	}
	m.catalogTenants.Store(&fn)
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
// joined, and so are those of every record that did not open or release, so
// the watch retries the pass. A record whose tenant or name is not a valid
// one, or whose content names another database than its key, is refused
// (*InvalidCatalogRecordError): nothing is opened or released for it.
// Each tenant's follow, and the catalog read before them, runs on its own
// timeout, so a pass over many tenants reaches every one of them.
func (m *Manager) FollowCatalog(ctx context.Context) error {
	cat, err := m.catalog("follow database catalog")
	if err != nil {
		return err
	}
	lctx, cancel := context.WithTimeout(ctx, m.followTimeoutOrDefault())
	metas, err := cat.List(lctx)
	cancel()
	if err != nil {
		return err
	}
	tenants := make(map[string]struct{}, len(metas))
	var errs []error
	for _, meta := range metas {
		t := tenantid.Normalize(meta.TenantID)
		if err := tenant.ValidateTenantIDShape(t); err != nil {
			errs = append(errs, &InvalidCatalogRecordError{TenantID: t, Name: meta.Name, Err: err})
			continue
		}
		tenants[t] = struct{}{}
	}
	m.databases.Range(func(key, _ any) bool {
		if k, ok := key.(dbKey); ok {
			tenants[k.tenant] = struct{}{}
		}
		return true
	})
	// A tenant whose records live in its own home is in neither set until
	// this node holds one of its databases: List reads the system catalog
	// only. Its first database is found by asking for its records here.
	homeOnly := map[string]struct{}{}
	if fn := m.catalogTenants.Load(); fn != nil {
		for _, t := range (*fn)() {
			t = tenantid.Normalize(t)
			if _, known := tenants[t]; known || tenant.ValidateTenantIDShape(t) != nil {
				continue
			}
			tenants[t] = struct{}{}
			homeOnly[t] = struct{}{}
		}
	}
	for t := range tenants {
		// Each tenant on its own clock: a tenant whose opens wait out their
		// claims cannot use up the time of the tenants after it, so a pass
		// over many tenants reaches every one of them.
		tctx, cancel := context.WithTimeout(ctx, m.followTimeoutOrDefault())
		_, failed, err := m.followTenant(tctx, cat, t)
		cancel()
		if _, ok := homeOnly[t]; ok && err != nil {
			// Its home is not readable here (sealed, or not attached yet):
			// it holds no database on this node, so there is nothing to
			// follow until the home attaches, and the caller re-runs the
			// pass then. Returning it would retry a sealed home forever.
			m.logger.Debug("database catalog of a tenant not read; followed when its home attaches",
				slog.String("tenant", t), slog.String("error", err.Error()))
			err = nil
		}
		if err != nil {
			errs = append(errs, err)
		}
		if failed != nil {
			errs = append(errs, failed)
		}
	}
	return errors.Join(errs...)
}

// followTimeoutOrDefault is the bound of one step of a FollowCatalog pass:
// the manager's followTimeout, or catalogTimeout when that is unset.
func (m *Manager) followTimeoutOrDefault() time.Duration {
	if m.followTimeout > 0 {
		return m.followTimeout
	}
	return catalogTimeout
}

// InvalidCatalogRecordError is returned when a catalog record a follow was
// asked to act on names no valid database: its tenant is not a valid tenant
// id, its name is not a valid database name (DatabaseConfig.Validate's rule),
// or the record's content names another tenant or database than its key.
// Nothing is opened, reconciled or released for such a record: a database's
// directory is derived from its tenant and name.
type InvalidCatalogRecordError struct {
	TenantID string
	Name     string
	// Err is the tenant id's validation error, when that is what failed.
	Err error
	// Reason says what is wrong when Err is nil.
	Reason string
}

// Error returns a human-readable description.
func (e *InvalidCatalogRecordError) Error() string {
	msg := "database: catalog record " + e.TenantID + "/" + e.Name + " refused: "
	if e.Err != nil {
		return msg + e.Err.Error()
	}
	return msg + e.Reason
}

// Unwrap returns the tenant id's validation error, if any.
func (e *InvalidCatalogRecordError) Unwrap() error { return e.Err }

// validateRecordKey refuses a (tenant, name) a catalog follow must not act on:
// a tenant id of an unusable shape or a database name outside namePattern.
func validateRecordKey(key dbKey) error {
	if err := tenant.ValidateTenantIDShape(key.tenant); err != nil {
		return &InvalidCatalogRecordError{TenantID: key.tenant, Name: key.name, Err: err}
	}
	if !namePattern.MatchString(key.name) {
		return &InvalidCatalogRecordError{TenantID: key.tenant, Name: key.name, Reason: "not a valid database name"}
	}
	return nil
}

// validateRecordMeta refuses a record read under key whose content names
// another tenant or database than key, or an invalid one.
func validateRecordMeta(key dbKey, meta DatabaseMeta) error {
	if tenantid.Normalize(meta.TenantID) != key.tenant || meta.Name != key.name {
		return &InvalidCatalogRecordError{TenantID: key.tenant, Name: key.name,
			Reason: "the record names " + tenantid.Normalize(meta.TenantID) + "/" + meta.Name}
	}
	return validateRecordKey(key)
}
