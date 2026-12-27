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
	"errors"
	"sort"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// errStrategyUnknown refuses a backup while a tenant with recovery keys does
// not say how its barrier is sealed.
var errStrategyUnknown = errors.New("server: the sealing strategy of the tenant's barrier cannot be read")

// RaftTenantKeyrings gives a raft backup the keyrings it carries: for each
// system-managed tenant whose holders hold recovery keys, the root key of
// its barrier sealed under the tenant's own recovery keys. The record of a
// system-managed barrier in the volume pool is sealed under the node's
// system barrier, which a node that lost its disk cannot open. Nothing that
// is sealed under the operator's key or the system barrier is given.
//
// A tenant without recovery keys and a tenant that seals its barrier itself
// have no such keyring and are left out. A tenant that has one the node
// cannot read, because the tenant is sealed for example, refuses the backup.
//
// It checks no permission: it is called for a backup whose caller was
// authorised to take it.
type RaftTenantKeyrings struct {
	// Barriers holds the node's tenant barriers. A nil registry has no
	// tenants.
	Barriers *seal.BarrierRegistry
}

// RaftTenantKeyrings implements service.RaftTenantKeyringSource. The
// keyrings are ordered by tenant.
func (r RaftTenantKeyrings) RaftTenantKeyrings(ctx context.Context) ([]service.RaftTenantKeyring, error) {
	if r.Barriers == nil {
		return nil, nil
	}
	ids := r.Barriers.ListTenants()
	sort.Strings(ids)
	var out []service.RaftTenantKeyring
	for _, id := range ids {
		tb, err := r.Barriers.Tenant(id)
		if errors.Is(err, seal.ErrTenantNotFound) {
			continue // removed since the tenants were listed
		}
		var keyring []byte
		if err == nil {
			keyring, err = recoveryKeyringOf(ctx, tb)
		}
		if err != nil {
			return nil, &service.BackupTenantKeyUnavailableError{TenantID: id, Err: err}
		}
		if keyring != nil {
			out = append(out, service.RaftTenantKeyring{TenantID: id, Keyring: keyring})
		}
	}
	return out, nil
}

// recoveryKeyringOf returns the recovery keyring of a system-managed tenant,
// and nil for a tenant that has none to carry.
func recoveryKeyringOf(ctx context.Context, tb *seal.TenantBarrier) ([]byte, error) {
	strategy := tb.Status().Strategy
	if strategy != "" && strategy != seal.StrategySystemBarrier {
		return nil, nil
	}
	has, err := tb.Barrier().HasRecoveryKeys(ctx)
	if err != nil || !has {
		return nil, err
	}
	if strategy == "" {
		return nil, errStrategyUnknown
	}
	return tb.Barrier().ExportRecoveryKeyring(ctx)
}
