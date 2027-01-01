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

package lifecycle

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// oneStore serves every tenant from one store.
type oneStore struct{ kvstore.KVStore }

func (s oneStore) Resolve(context.Context, string) (kvstore.KVStore, error) { return s.KVStore, nil }

func quotaTestPolicy(name string) *abac.Policy {
	return &abac.Policy{
		APIVersion: "abac.qrdb.io/v1",
		Kind:       abac.PolicyKind,
		Metadata:   abac.PolicyMetadata{Name: name},
		Spec: abac.PolicySpec{
			Subjects: abac.SubjectSelector{Roles: []string{"auditor"}},
			Rules: []abac.Rule{{
				Name: "deny-secrets", Effect: abac.EffectDeny,
				Actions: []string{"read"}, Resources: []string{"/secrets/**"},
			}},
		},
	}
}

// TestBuildPolicyService_HoldsTenantQuota pins the wiring: the
// max_abac_policies an administrator sets through the node's tenant service
// is the one the node's policy service refuses beyond, and a node without a
// tenant service refuses nothing.
func TestBuildPolicyService_HoldsTenantQuota(t *testing.T) {
	tenants, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	admin := tenant.WithInternalCall(t.Context())
	if _, err := tenants.CreateTenant(admin, "acme", "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := tenants.UpdateQuotas(admin, "acme", &quota.Quotas{MaxABACPolicies: 1}); err != nil {
		t.Fatalf("UpdateQuotas: %v", err)
	}
	ctx := tenant.WithTenantID(t.Context(), "acme")

	held, err := buildPolicyService(oneStore{kvstoretest.NewGuardedMemoryStore()}, tenants, nil)
	if err != nil {
		t.Fatalf("buildPolicyService: %v", err)
	}
	if _, err := held.CreatePolicy(ctx, quotaTestPolicy("first")); err != nil {
		t.Fatalf("first policy: %v", err)
	}
	var exceeded *quota.ExceededError
	if _, err := held.CreatePolicy(ctx, quotaTestPolicy("second")); !errors.As(err, &exceeded) || exceeded.Resource != quota.ResourceABACPolicies {
		t.Fatalf("second policy at max_abac_policies 1 = %v, want *quota.ExceededError", err)
	}

	free, err := buildPolicyService(oneStore{kvstoretest.NewGuardedMemoryStore()}, nil, nil)
	if err != nil {
		t.Fatalf("buildPolicyService without a tenant service: %v", err)
	}
	for _, name := range []string{"first", "second"} {
		if _, err := free.CreatePolicy(ctx, quotaTestPolicy(name)); err != nil {
			t.Fatalf("%s policy without a tenant service: %v", name, err)
		}
	}
}

// TestBuildPolicyService_ZeroQuotaTakesTheDefault: under a finite operator
// default, a stored max_abac_policies of 0 holds the tenant to that default
// and one of -1 is unlimited.
func TestBuildPolicyService_ZeroQuotaTakesTheDefault(t *testing.T) {
	defaults := &quota.Quotas{MaxABACPolicies: 3}
	tenants, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	admin := tenant.WithInternalCall(t.Context())
	for id, limit := range map[string]int64{"zero": 0, "unlimited": -1} {
		if _, err := tenants.CreateTenant(admin, id, id, tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
			t.Fatalf("CreateTenant(%s): %v", id, err)
		}
		if _, err := tenants.UpdateQuotas(admin, id, &quota.Quotas{MaxABACPolicies: limit}); err != nil {
			t.Fatalf("UpdateQuotas(%s): %v", id, err)
		}
		svc, err := buildPolicyService(oneStore{kvstoretest.NewGuardedMemoryStore()}, tenants, defaults)
		if err != nil {
			t.Fatalf("buildPolicyService: %v", err)
		}
		ctx := tenant.WithTenantID(t.Context(), id)
		for _, name := range []string{"p1", "p2", "p3"} {
			if _, err := svc.CreatePolicy(ctx, quotaTestPolicy(name)); err != nil {
				t.Fatalf("%s: %s: %v", id, name, err)
			}
		}
		_, err = svc.CreatePolicy(ctx, quotaTestPolicy("p4"))
		if limit == -1 {
			if err != nil {
				t.Errorf("max_abac_policies -1: fourth policy = %v, want stored", err)
			}
			continue
		}
		var exceeded *quota.ExceededError
		if !errors.As(err, &exceeded) || exceeded.Limit != 3 {
			t.Errorf("max_abac_policies 0 under a default of 3: fourth policy = %v, want *quota.ExceededError at 3", err)
		}
	}
}

// beforeBatchStore runs hook once, ahead of the first guarded batch.
type beforeBatchStore struct {
	*kvstoretest.GuardedMemoryStore
	hook func()
}

func (s *beforeBatchStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if hook := s.hook; hook != nil {
		s.hook = nil
		hook()
	}
	return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

// TestBuildPolicyService_QuotaLoweredBeforeTheCommit: a create counts three
// policies under a quota of four, and the quota is set to three before the
// create commits. The create is refused and a fourth policy is never stored.
func TestBuildPolicyService_QuotaLoweredBeforeTheCommit(t *testing.T) {
	tenants, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	store := &beforeBatchStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	resolver, err := tenant.NewStoreResolver(store, nil, tenants)
	if err != nil {
		t.Fatalf("NewStoreResolver: %v", err)
	}
	if err := wireIdentityTeardown(tenants, resolver, nil); err != nil {
		t.Fatalf("wireIdentityTeardown: %v", err)
	}
	svc, err := buildPolicyService(resolver, tenants, nil)
	if err != nil {
		t.Fatalf("buildPolicyService: %v", err)
	}
	admin := tenant.WithInternalCall(t.Context())
	if _, err := tenants.CreateTenant(admin, "acme", "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	setLimit := func(limit int64) {
		if _, err := tenants.UpdateQuotas(admin, "acme", &quota.Quotas{MaxABACPolicies: limit}); err != nil {
			t.Errorf("UpdateQuotas(%d): %v", limit, err)
		}
	}
	setLimit(4)
	ctx := tenant.WithTenantID(t.Context(), "acme")
	for _, name := range []string{"p1", "p2", "p3"} {
		if _, err := svc.CreatePolicy(ctx, quotaTestPolicy(name)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}

	store.hook = func() { setLimit(3) }
	var exceeded *quota.ExceededError
	if _, err := svc.CreatePolicy(ctx, quotaTestPolicy("p4")); !errors.As(err, &exceeded) || exceeded.Limit != 3 {
		t.Errorf("create across the update = %v, want *quota.ExceededError at 3", err)
	}
	page, err := svc.ListPolicies(ctx, "acme", "", 0)
	if err != nil {
		t.Fatalf("ListPolicies: %v", err)
	}
	if page.Total != 3 {
		t.Errorf("stored policies = %d, want 3", page.Total)
	}
}
