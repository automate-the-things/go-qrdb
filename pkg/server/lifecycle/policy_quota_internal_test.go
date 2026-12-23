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

	held, err := buildPolicyService(oneStore{kvstoretest.NewGuardedMemoryStore()}, tenants)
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

	free, err := buildPolicyService(oneStore{kvstoretest.NewGuardedMemoryStore()}, nil)
	if err != nil {
		t.Fatalf("buildPolicyService without a tenant service: %v", err)
	}
	for _, name := range []string{"first", "second"} {
		if _, err := free.CreatePolicy(ctx, quotaTestPolicy(name)); err != nil {
			t.Fatalf("%s policy without a tenant service: %v", name, err)
		}
	}
}
