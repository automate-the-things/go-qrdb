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
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/policycreates"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
)

// unwritableCreatesStore refuses the single-key writes of the fence and
// serves everything else.
type unwritableCreatesStore struct {
	*kvstoretest.GuardedMemoryStore
	err error
}

func (s unwritableCreatesStore) PutIfAbsent(context.Context, string, []byte) (bool, error) {
	return false, s.err
}

// newPolicyFenceFixture wires svc's identity counter over a resolver that
// serves acme from home, and registers acme.
func newPolicyFenceFixture(t *testing.T, ctx context.Context, svc identityTeardownService, home kvstore.KVStore) *homeResolver {
	t.Helper()
	resolver := &homeResolver{homes: map[string]kvstore.KVStore{"acme": home}, svc: svc, sealed: map[string]bool{}}
	counter, err := NewIdentityCounter(resolver)
	if err != nil {
		t.Fatalf("NewIdentityCounter: %v", err)
	}
	svc.SetIdentityCounter(counter)
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	return resolver
}

func storedPolicyQuota(t *testing.T, ctx context.Context, svc TenantServicer) int64 {
	t.Helper()
	info, err := svc.GetTenant(ctx, "acme")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if info.Quotas == nil {
		return 0
	}
	return info.Quotas.MaxABACPolicies
}

// TestUpdateQuotas_MovesThePolicyCreateCount: an update that can lower
// max_abac_policies moves the tenant's policy create count, and one that
// cannot leaves the tenant's store alone.
func TestUpdateQuotas_MovesThePolicyCreateCount(t *testing.T) {
	for mode, newService := range identityTeardownModes(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := WithInternalCall(t.Context())
			svc := newService(t)
			home := kvstoretest.NewGuardedMemoryStore()
			newPolicyFenceFixture(t, ctx, svc, home)
			for _, step := range []struct {
				name  string
				limit int64
				want  string
			}{
				{"system default kept", 0, ""},
				{"finite", 4, "1"},
				{"lowered", 3, "2"},
				{"unchanged", 3, "3"},
				{"unlimited", -1, "3"},
				{"back to the system default", 0, "4"},
			} {
				if _, err := svc.UpdateQuotas(ctx, "acme", &quota.Quotas{MaxABACPolicies: step.limit}); err != nil {
					t.Fatalf("%s: UpdateQuotas: %v", step.name, err)
				}
				got, err := home.Get(ctx, policycreates.Key)
				if err != nil {
					t.Fatalf("%s: Get: %v", step.name, err)
				}
				if string(got) != step.want {
					t.Errorf("%s: create count = %q, want %q", step.name, got, step.want)
				}
			}
		})
	}
}

// TestUpdateQuotas_SealedHomeRefusesAPolicyLimit: with the tenant's home
// sealed on this node a finite max_abac_policies is refused and nothing is
// stored, while the limits that need no fence are stored.
func TestUpdateQuotas_SealedHomeRefusesAPolicyLimit(t *testing.T) {
	for mode, newService := range identityTeardownModes(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := WithInternalCall(t.Context())
			svc := newService(t)
			resolver := newPolicyFenceFixture(t, ctx, svc, kvstoretest.NewGuardedMemoryStore())
			resolver.sealed["acme"] = true
			if _, err := svc.UpdateQuotas(ctx, "acme", &quota.Quotas{MaxABACPolicies: 3, MaxKeys: 7}); !errors.Is(err, ErrTenantSealed) {
				t.Fatalf("UpdateQuotas = %v, want ErrTenantSealed", err)
			}
			if got := storedPolicyQuota(t, ctx, svc); got != 0 {
				t.Fatalf("the refused update stored max_abac_policies %d", got)
			}
			info, err := svc.UpdateQuotas(ctx, "acme", &quota.Quotas{MaxKeys: 7})
			if err != nil || info.Quotas.MaxKeys != 7 {
				t.Fatalf("max_keys on a sealed tenant = %+v, %v; want it stored", info, err)
			}
		})
	}
}

// TestUpdateQuotas_FailedFenceIsReported: an update whose fence cannot be
// written after the commit is not reported as done, and neither is one
// whose tenant holds a create count that does not read.
func TestUpdateQuotas_FailedFenceIsReported(t *testing.T) {
	errWrite := errors.New("write refused")
	for mode, newService := range identityTeardownModes(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := WithInternalCall(t.Context())
			svc := newService(t)
			home := unwritableCreatesStore{kvstoretest.NewGuardedMemoryStore(), errWrite}
			newPolicyFenceFixture(t, ctx, svc, home)
			if _, err := svc.UpdateQuotas(ctx, "acme", &quota.Quotas{MaxABACPolicies: 3}); !errors.Is(err, errWrite) {
				t.Fatalf("UpdateQuotas = %v, want the fence's write error", err)
			}

			if err := home.Put(ctx, policycreates.Key, []byte("many")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			var storeErr *StoreError
			if _, err := svc.UpdateQuotas(ctx, "acme", &quota.Quotas{MaxABACPolicies: 2}); !errors.As(err, &storeErr) {
				t.Fatalf("UpdateQuotas over a corrupt create count = %v, want *StoreError", err)
			}
			if got := storedPolicyQuota(t, ctx, svc); got != 3 {
				t.Fatalf("max_abac_policies = %d, want the 3 stored before", got)
			}
		})
	}
}
