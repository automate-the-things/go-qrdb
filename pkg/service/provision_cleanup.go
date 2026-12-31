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
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// ProvisionCleanup takes an abandoned tenant import over from the import that
// left it.
type ProvisionCleanup struct {
	// Store is the node the import wrote to.
	Store *TenantTransferStore
}

// Run takes tenantID's provision fence over from whoever holds it, an import
// or another cleanup, and stamps the claim into every store the import
// writes. From then on nothing activates the tenant, and a write the import
// still has on its way is refused where it arrives.
//
// Run removes nothing: with the claim in place it returns
// *tenant.ProvisionCleanupRefusedError, and the tenant's record, databases,
// leases and first admin stay. It returns nil for a tenant without a fence.
// Each call takes a new claim, so a call that failed can be repeated. When
// another holder took the fence, or the import finished, in the meantime it
// is *tenant.ProvisionSupersededError. When one of the stores cannot compare
// inside a write it is *tenant.ProvisionFenceUnavailableError.
//
// The caller decides that the import is abandoned, and authorises the access.
func (c *ProvisionCleanup) Run(ctx context.Context, tenantID string) error {
	err := c.Store.Tenants.ProvisionCleanupRefused(ctx, tenantID)
	if _, fenced := errors.AsType[*tenant.ProvisionCleanupRefusedError](err); !fenced {
		return err
	}
	// The stores are asked before the fence changes hands, so a refusal
	// leaves the tenant as it is.
	stamps, err := c.groupStamps(ctx, tenantID)
	if err != nil {
		return err
	}
	var stamper tenant.ProvisionStamper = &cleanupStamper{groups: stamps, catalog: c.Store.Catalog}
	return c.Store.Tenants.ProvisionCleanupRefused(context.WithValue(ctx, (*tenant.ProvisionStamper)(nil), stamper), tenantID)
}

// groupStamps returns the stamps of the system group, of the system's catalog
// store and of the tenant's home group. It refuses a store that cannot
// compare inside a write.
func (c *ProvisionCleanup) groupStamps(ctx context.Context, tenantID string) ([]stampRecord, error) {
	stamps, err := c.Store.systemStamps(ctx, tenantID)
	if err != nil || c.Store.Home == nil {
		return stamps, err
	}
	home, err := c.Store.Home(ctx, tenantID)
	if err != nil || home == nil {
		return stamps, err
	}
	if enforcer, ok := home.(guardEnforcer); !ok || !enforcer.GuardsEnforced() {
		return nil, &tenant.ProvisionFenceUnavailableError{TenantID: tenantID}
	}
	return append(stamps, stampRecord{store: home, read: func(ctx context.Context) ([]byte, error) {
		value, _, err := readMarker(ctx, home, ProvisionStampKey(tenantID))
		return value, err
	}}), nil
}

// cleanupStamper stamps one tenant's stores with the claim of a cleanup. It
// implements tenant.ProvisionStamper.
type cleanupStamper struct {
	groups  []stampRecord
	catalog tenantCatalogStamper
}

// Stamp implements tenant.ProvisionStamper. The catalog comes last: where the
// tenant's records are in a group that is stamped by then, it finds the claim
// and writes nothing. A catalog in a store of its own does its read and its
// swap in one call, so held is asked around that call. A stamp of a successor
// it replaced there is the successor's to replace again; this holder, which
// finds out right after, makes no write under its own.
func (s *cleanupStamper) Stamp(ctx context.Context, tenantID string, fence []byte, held func(context.Context) error) error {
	for _, group := range s.groups {
		if err := group.takeOver(ctx, tenantID, fence, held); err != nil {
			return err
		}
	}
	stamp := kvstore.Guard{Key: ProvisionStampKey(tenantID), Value: fence}
	for {
		if err := held(ctx); err != nil {
			return err
		}
		err := s.catalog.StampProvision(ctx, tenantID, stamp)
		if err == nil {
			return held(ctx)
		}
		// Another holder stamped the catalog in between. While the fence
		// is held that can only be one it was taken from.
		if _, lost := errors.AsType[*tenant.ProvisionSupersededError](err); !lost {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}
