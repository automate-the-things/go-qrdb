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
	"context"
	"log/slog"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// storageAccount is what the quota wrappers admit a write against.
// *quota.Accountant is a tenant's account alone; databaseAccount adds the
// account of the database the write goes to.
type storageAccount interface {
	// Reserve admits n bytes, or returns *quota.ExceededError and reserves
	// nothing. limit is the tenant's storage limit.
	Reserve(ctx context.Context, tenantID string, limit, n int64) error
	// Release takes back a reservation whose write failed.
	Release(tenantID string, n int64)
	// Sub records n bytes a delete freed.
	Sub(tenantID string, n int64)
}

// databaseAccount admits a write against the tenant's account and against the
// account of one database. A write either one refuses leaves nothing reserved
// in the other.
type databaseAccount struct {
	acct *quota.Accountant
	// database names the account, see quota.Accountant.ReserveDatabase.
	database string
	// limit is the database's size limit; the tenant's comes with each call.
	limit int64
	// tenantUnlimited leaves the tenant's account out: a tenant without a
	// storage limit has no count.
	tenantUnlimited bool
}

// Reserve implements storageAccount.
func (d databaseAccount) Reserve(ctx context.Context, tenantID string, limit, n int64) error {
	if !d.tenantUnlimited {
		if err := d.acct.Reserve(ctx, tenantID, limit, n); err != nil {
			return err
		}
	}
	if err := d.acct.ReserveDatabase(ctx, tenantID, d.database, d.limit, n); err != nil {
		if !d.tenantUnlimited {
			d.acct.Release(tenantID, n)
		}
		return err
	}
	return nil
}

// Release implements storageAccount.
func (d databaseAccount) Release(tenantID string, n int64) {
	if !d.tenantUnlimited {
		d.acct.Release(tenantID, n)
	}
	d.acct.ReleaseDatabase(tenantID, d.database, n)
}

// Sub implements storageAccount.
func (d databaseAccount) Sub(tenantID string, n int64) {
	if !d.tenantUnlimited {
		d.acct.Sub(tenantID, n)
	}
	d.acct.ReleaseDatabase(tenantID, d.database, n)
}

// storageAccountFor returns the account the writes of svcs are admitted
// against, and the tenant's storage limit that goes with it. It is nil for a
// view whose writes no limit holds.
func (r *restServiceRegistry) storageAccountFor(svcs *DatabaseServices, tenantID string, info *tenant.TenantInfo) (storageAccount, int64) {
	if svcs == nil || r.accountant == nil || info == nil || tenantID == r.systemTenant {
		return nil, 0
	}
	// Limit's one error is an unknown resource, and both are known ones.
	quotas := heldQuotas(r.tenantSvc, info)
	limit, err := quotas.Limit(quota.ResourceStorageBytes)
	tenantUnlimited := err == nil && limit == -1
	dbLimit, err := quotas.Limit(quota.ResourceDatabaseSizeBytes)
	if err == nil && dbLimit == -1 {
		if tenantUnlimited {
			return nil, 0
		}
		return r.accountant, limit
	}
	// The record only names the account here: a database without one on
	// this node is counted under its name alone, and a dropped one is
	// refused by its drop fence.
	var incarnation string
	if rec, err := r.managedDatabase(tenantID, svcs.Name); err == nil && rec.db != nil {
		incarnation = rec.db.Incarnation()
	}
	return databaseAccount{
		acct:            r.accountant,
		database:        quota.DatabaseAccount(svcs.Name, incarnation),
		limit:           dbLimit,
		tenantUnlimited: tenantUnlimited,
	}, limit
}

// databaseAccountRelease is the service.DatabaseDropHook that removes the
// account of a dropped database. It runs beside next, the hook of what else
// the database holds of the tenant's quotas.
type databaseAccountRelease struct {
	acct *quota.Accountant
	// incarnation returns the incarnation of a database, being dropped or
	// not, and "" for one without a record on this node.
	incarnation func(tenantID, db string) string
	next        service.DatabaseDropHook
}

var _ service.DatabaseDropHook = databaseAccountRelease{}

// PrepareDrop names the accounts while the database still has its record. They
// are removed once the drop has succeeded; the drop is never refused for them.
func (d databaseAccountRelease) PrepareDrop(ctx context.Context, tenantID, name string) service.DropFencedStep {
	var next service.DropFencedStep
	if d.next != nil {
		next = d.next.PrepareDrop(ctx, tenantID, name)
	}
	if tenantid.IsSystem(tenantID) {
		return next
	}
	// A view resolved without the record counted under the name alone, see
	// storageAccountFor.
	accounts := []string{quota.DatabaseAccount(name, "")}
	if incarnation := d.incarnation(tenantID, name); incarnation != "" {
		accounts = append(accounts, quota.DatabaseAccount(name, incarnation))
	}
	return func(ctx context.Context) func(context.Context) {
		var release func(context.Context)
		if next != nil {
			release = next(ctx)
		}
		return func(ctx context.Context) {
			if release != nil {
				release(ctx)
			}
			for _, account := range accounts {
				if err := d.acct.DropDatabase(ctx, tenantID, account); err != nil {
					slog.Warn("size of a dropped database not removed; the next flush removes it",
						slog.String("tenant_id", tenantID), slog.String("database", name), slog.Any("error", err))
				}
			}
		}
	}
}

// databaseIncarnation is databaseAccountRelease.incarnation over the
// registry's manager.
func (r *restServiceRegistry) databaseIncarnation(tenantID, db string) string {
	if r.dbManager == nil {
		return ""
	}
	dbase, err := r.dbManager.GetOwnedIgnoringFence(db, tenantID)
	if err != nil {
		return ""
	}
	return dbase.Incarnation()
}

// tenantAccountant returns the accountant behind a, which every database of a
// tenant shares.
func tenantAccountant(a storageAccount) *quota.Accountant {
	switch v := a.(type) {
	case databaseAccount:
		return v.acct
	case *quota.Accountant:
		return v
	default:
		return nil
	}
}
