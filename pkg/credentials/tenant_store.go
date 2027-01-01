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

package credentials

import (
	"context"
	"errors"
	"fmt"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

var (
	// ErrTenantBarriersUnbound is returned by TenantStore for a tenant caller
	// when no barrier registry is bound: there is no tenant barrier to keep
	// the tenant's credential store under.
	ErrTenantBarriersUnbound = errors.New("credentials: tenant barriers are not bound")

	// ErrNoTenantBarrier is returned by TenantStore for a tenant with no
	// dedicated barrier (an unknown tenant, or one on the shared system
	// barrier). The node-wide store is the system tenant's, so such a tenant
	// is refused rather than given it. It wraps seal.ErrTenantNotFound.
	ErrNoTenantBarrier = errors.New("credentials: tenant has no dedicated barrier")

	// ErrTenantBarrierSealed is returned by TenantStore when the tenant's
	// barrier is sealed. It wraps seal.ErrBarrierSealed.
	ErrTenantBarrierSealed = errors.New("credentials: tenant barrier is sealed")

	// ErrTenantHomesUnbound is returned by TenantStore when no tenant home
	// store source is attached. The tenant barrier is node-local: a store kept
	// under it outside the tenant's home would hold a different policy, value
	// and claim on every node.
	ErrTenantHomesUnbound = errors.New("credentials: tenant home stores are not attached")
)

// TenantHomeStoreError is returned by TenantStore when the tenant's home
// store cannot be opened or bound as a credential store. Err is the cause.
type TenantHomeStoreError struct {
	TenantID string
	Err      error
}

// Error implements error.
func (e *TenantHomeStoreError) Error() string {
	return fmt.Sprintf("credentials: tenant %q home store: %v", e.TenantID, e.Err)
}

// Unwrap returns the cause.
func (e *TenantHomeStoreError) Unwrap() error { return e.Err }

// TenantBarriers is the view of the barrier registry TenantStore needs.
// *seal.BarrierRegistry implements it.
type TenantBarriers interface {
	GetTenant(tenantID string) (*seal.TenantBarrier, error)
}

// TenantStore derives tenantID's credential store from the system service.
// It is the one place the tenant credential isolation rule lives:
//
//   - the system tenant ("" or "system") gets system itself;
//   - any other tenant needs a dedicated barrier in barriers
//     (ErrTenantBarriersUnbound when none is bound, ErrNoTenantBarrier when
//     the tenant has none), unsealed (ErrTenantBarrierSealed);
//   - its store lives in its own home store from homes
//     (ErrTenantHomesUnbound, *TenantHomeStoreError), under its own barrier,
//     built as system.ForTenant builds it.
//
// Unlike ForTenant, it does not migrate the tenant barrier's old
// credentials/ records on the way: the returned store migrates on the first
// operation that needs it, and that operation owns the migration's error.
// Where the migration falls depends on the operation:
//
//   - the four lifecycle mutations (SoftDeleteCredential,
//     UndeleteCredential, DestroyCredentialVersions, SetCredentialMetadata)
//     run their strategy, lifecycle-gate and input checks first, so a call
//     those checks refuse writes nothing; a failed migration then returns
//     an *OperationError with Op "migrate" and applies nothing;
//   - StoreCredential and DescribeCredential migrate before they validate
//     the name, so an invalid name on a tenant with records pending still
//     migrates them; their failed migration is likewise an *OperationError
//     with Op "migrate";
//   - ListMigrationConflicts and ResolveMigrationConflict call migrateLocked
//     directly and return its errors unwrapped.
//
// A tenant never falls back to the system store.
func TenantStore(
	ctx context.Context,
	barriers TenantBarriers,
	homes tenant.HomeStoreSource,
	system *CredentialService,
	tenantID string,
) (*CredentialService, error) {
	if tenantid.IsSystem(tenantID) {
		return system, nil
	}
	if system == nil {
		return nil, ErrNilStore
	}
	if barriersUnbound(barriers) {
		return nil, fmt.Errorf("%w: tenant %q", ErrTenantBarriersUnbound, tenantID)
	}
	tb, err := barriers.GetTenant(tenantID)
	if errors.Is(err, seal.ErrTenantNotFound) {
		return nil, fmt.Errorf("%w: tenant %q: %w", ErrNoTenantBarrier, tenantID, err)
	}
	if err != nil {
		return nil, err
	}
	if tb.IsSealed() {
		return nil, fmt.Errorf("%w: tenant %q: %w", ErrTenantBarrierSealed, tenantID, seal.ErrBarrierSealed)
	}
	if homes == nil {
		return nil, fmt.Errorf("%w: tenant %q", ErrTenantHomesUnbound, tenantID)
	}
	kv, err := homes.HomeStore(ctx, tenantID)
	if err != nil {
		return nil, &TenantHomeStoreError{TenantID: tenantID, Err: err}
	}
	home, err := NewKVStore(kv)
	if err != nil {
		return nil, &TenantHomeStoreError{TenantID: tenantID, Err: err}
	}
	return system.deriveTenant(tenantID, home, tb.Barrier())
}

// barriersUnbound reports whether barriers is nil, including a nil
// *seal.BarrierRegistry passed as the interface.
func barriersUnbound(barriers TenantBarriers) bool {
	if barriers == nil {
		return true
	}
	r, ok := barriers.(*seal.BarrierRegistry)
	return ok && r == nil
}
