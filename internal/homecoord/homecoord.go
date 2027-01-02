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

// Package homecoord carries the barrier coordination and home errors the
// standalone tenant home needs between pkg/seal, pkg/tenant and
// pkg/server/lifecycle, inside the module only: none of them is part of
// the public API of those packages, which the tenant-isolated-by-default
// row does not extend.
package homecoord

import (
	"context"
	"errors"
	"fmt"

	"github.com/jeremyhahn/go-qrdb/internal/sealhook"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// ErrHomeUnavailable marks a failure of a home store's availability (a home
// whose close has begun) rather than a refusal of the operation itself: the
// same operation can succeed on the home's next open.
var ErrHomeUnavailable = errors.New("tenant: home is unavailable")

// ErrHomeStoreStale is returned by an operation on a home store handed out
// for an earlier incarnation of the tenant: the tenant was removed and
// another registered under its ID, whose home the store never reaches. It
// matches seal.ErrTenantNotFound, the error a public caller tests for.
var ErrHomeStoreStale = fmt.Errorf("%w: the home store was handed out for an earlier incarnation of the tenant", seal.ErrTenantNotFound)

// OnSealingUnlessBegun registers fn on b as b.OnSealing does and reports
// true, unless a seal of b has already taken its observers and not yet
// sealed the barrier: that seal would not call fn, so fn is not registered
// and it reports false. A caller that opens something over b once fn is
// registered thus either has fn called by every seal that has not yet
// sealed b, or learns the seal has begun and opens nothing.
func OnSealingUnlessBegun(b *seal.StorageBarrier, fn func(context.Context) error) bool {
	return sealhook.OnSealingUnlessBegun(b, fn)
}

// SameIncarnation reports whether t and other serve one incarnation of one
// tenant: they are the same barrier, or one replaced the other through
// seal.BarrierRegistry.ReplaceTenantBarrier (an encryption migration) or a
// volume-pool move's reattach. A tenant removed and registered again under
// the same ID is a new incarnation, so a handle bound to the first never
// reaches the second.
func SameIncarnation(t, other *seal.TenantBarrier) bool {
	return sealhook.SameIncarnation(t, other)
}

// KeepBootstrapRecords makes keeper the keeper of the bootstrap record of
// every tenant barrier registry holds now or later: each init and re-wrap
// writes the record, and each unseal checks it before the barrier serves. A
// tenant already open is checked at once and sealed when its record is
// refused.
func KeepBootstrapRecords(registry *seal.BarrierRegistry, keeper sealhook.BootstrapRecordKeeper) {
	sealhook.KeepBootstrapRecords(registry, keeper)
}

// ForgetBootstrapRecord deletes the bootstrap record stored beside the sealed
// root key at rootKeyPath, for a caller that replaces that key without opening
// a barrier. The next unseal writes the new key's record.
func ForgetBootstrapRecord(ctx context.Context, backend seal.StorageBackend, rootKeyPath string) error {
	return sealhook.ForgetBootstrapRecord(ctx, backend, rootKeyPath)
}

// SetHomeServices makes source the standalone homes of registry's tenants on
// this node. It lives as long as the registry does: a source whose homes were
// closed keeps refusing, so a tenant's data never goes to another store.
func SetHomeServices(registry *seal.BarrierRegistry, source any) {
	sealhook.SetHomeServices(registry, source)
}

// HomeServices returns the source SetHomeServices set on registry, or nil:
// the node keeps its tenants' homes elsewhere, or has none.
func HomeServices(registry *seal.BarrierRegistry) any {
	return sealhook.HomeServices(registry)
}
