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

package tenant

import (
	"context"
	"errors"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/policycreates"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// policyFenceTimeout bounds the fence written after a quota commit, which
// outlives the request: the limit is stored by then.
const policyFenceTimeout = 10 * time.Second

// tenantQuotaUpdater is what each tenant service contributes to
// updateTenantQuotas.
type tenantQuotaUpdater interface {
	swapRecord(ctx context.Context, tenantID string, mutate tenantRecordMutation) (*TenantInfo, error)
	checkPolicyFence(ctx context.Context, tenantID string) error
	movePolicyFence(ctx context.Context, tenantID string) error
}

// updateTenantQuotas stores quotas on tenantID's record. An update that can
// lower max_abac_policies also moves the tenant's policy create count after
// the commit, so a policy create that read the earlier limit loses its
// batch and is held to the stored one: once the update returns, no create
// commits under the earlier limit.
//
// The count lives in the tenant's own store, which no batch spans together
// with the record. A store that cannot be reached here, a sealed home
// included, therefore refuses such an update before anything is stored.
func updateTenantQuotas(ctx context.Context, u tenantQuotaUpdater, tenantID string, quotas *quota.Quotas) (*TenantInfo, error) {
	fences := false
	replace := replaceQuotas(quotas)
	info, err := u.swapRecord(ctx, tenantID, func(info *TenantInfo) (func(error), error) {
		fences = false
		if fencesPolicies(u, info.Quotas, quotas) {
			if err := u.checkPolicyFence(ctx, tenantID); err != nil {
				return nil, err
			}
			fences = true
		}
		return replace(info)
	})
	if fences {
		// After a commit error too: the record may have landed.
		fenceCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), policyFenceTimeout)
		defer cancel()
		if ferr := u.movePolicyFence(fenceCtx, tenantID); ferr != nil {
			return nil, errors.Join(err, ferr)
		}
	}
	return info, err
}

// fencesPolicies reports whether storing next over stored can lower the
// max_abac_policies in force. A finite limit always counts, an unchanged
// one included, so that re-issuing an update whose fence failed fences. The
// system default (0) counts unless it is already in force: stored is nil or
// 0, or the operator default that stands in for it.
func fencesPolicies(u any, stored, next *quota.Quotas) bool {
	switch {
	case next.MaxABACPolicies != 0:
		return next.MaxABACPolicies > 0
	case stored == nil || stored.MaxABACPolicies == 0:
		return false
	}
	if src, ok := u.(inheritedQuotaSource); ok {
		if d := src.inheritedQuotas(); d != nil {
			return stored.MaxABACPolicies != d.MaxABACPolicies
		}
	}
	return true
}

// policyFencer moves the create count of a tenant's policies. The identity
// counter implements it: both reach the tenant's own store through the
// node's resolver.
type policyFencer interface {
	checkPolicyFence(ctx context.Context, tenantID string) error
	movePolicyFence(ctx context.Context, tenantID string) error
}

var _ policyFencer = (*resolvedIdentityCounter)(nil)

// checkPolicyFence and movePolicyFence reach the wired fencer. A service
// with none serves no tenant store, so it has no policy create to fence.
func (t *teardownSeams) checkPolicyFence(ctx context.Context, tenantID string) error {
	if f, ok := t.counter.(policyFencer); ok {
		return f.checkPolicyFence(ctx, tenantID)
	}
	return nil
}

func (t *teardownSeams) movePolicyFence(ctx context.Context, tenantID string) error {
	if f, ok := t.counter.(policyFencer); ok {
		return f.movePolicyFence(ctx, tenantID)
	}
	return nil
}

// checkPolicyFence reports whether movePolicyFence can run: the tenant's
// store resolves and its create count reads.
func (c *resolvedIdentityCounter) checkPolicyFence(ctx context.Context, tenantID string) error {
	_, _, _, err := c.policyCreates(ctx, tenantID)
	return err
}

// movePolicyFence moves tenantID's create count by one. A lost swap needs
// no second try: the count moved after it was read here, so a create that
// read the limit before this call is refused just the same.
func (c *resolvedIdentityCounter) movePolicyFence(ctx context.Context, tenantID string) error {
	store, current, next, err := c.policyCreates(ctx, tenantID)
	if err != nil || store == nil {
		return err
	}
	if current == nil {
		_, err = store.PutIfAbsent(ctx, policycreates.Key, next)
	} else {
		_, err = store.CompareAndSwap(ctx, policycreates.Key, current, next)
	}
	if err != nil {
		return &StoreError{Op: "fence-policy-quota", Err: err}
	}
	return nil
}

// policyCreates returns tenantID's store with the create count it holds and
// the one after it. The store is nil when no create is held to a quota
// there: the system tenant's, and one without the guarded batch such a
// create commits through.
func (c *resolvedIdentityCounter) policyCreates(ctx context.Context, tenantID string) (store kvstore.AtomicKVStore, current, next []byte, err error) {
	if tenantid.IsSystem(tenantID) {
		return nil, nil, nil, nil
	}
	resolved, err := c.resolver.Resolve(ctx, tenantID)
	if err != nil {
		return nil, nil, nil, err
	}
	store, ok := resolved.(kvstore.AtomicKVStore)
	if !ok || !kvstore.HasGuardedBatch(resolved) {
		return nil, nil, nil, nil
	}
	if current, err = store.Get(ctx, policycreates.Key); err != nil {
		return nil, nil, nil, &StoreError{Op: "fence-policy-quota", Err: err}
	}
	if next, err = policycreates.Next(current); err != nil {
		return nil, nil, nil, &StoreError{Op: "fence-policy-quota", Err: err}
	}
	return store, current, next, nil
}
