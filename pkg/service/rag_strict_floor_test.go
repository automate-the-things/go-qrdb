//go:build qrdb_vector

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// strictVectorRegistry hands out one vector service whose cluster floor is
// strict, recording the tenant each call resolved.
type strictVectorRegistry struct {
	Registry
	svc   VectorService
	asked []string
}

func (r *strictVectorRegistry) VectorService(tenantID, _ string) (VectorServicer, error) {
	r.asked = append(r.asked, tenantID)
	return r.svc, nil
}

func newStrictVectorRegistry(t *testing.T) *strictVectorRegistry {
	t.Helper()
	svc, err := NewVectorService(newMockVectorStorage(), newMockLogger(), WithClusterIsolationPolicyReader(
		fixedClusterIsolationPolicyReader{policy: tenant.ClusterIsolationPolicyStrict}))
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	return &strictVectorRegistry{svc: svc}
}

// Under a strict cluster floor (a FIPS node's), the RAG pipeline's vector
// store creates its namespace for the tenant the binding resolved: the
// composition's tenant on a node without request authentication; a call
// with no tenant on an authenticated node is still refused. The binding used to resolve the tenant but
// hand the vector service the caller's bare context, so on the unauthenticated
// node the create saw no tenant and the strict floor refused it.
func TestScopedVectorStoreAdapter_StrictFloorCreatesForTheResolvedTenant(t *testing.T) {
	t.Run("unauthenticated composition", func(t *testing.T) {
		reg := newStrictVectorRegistry(t)
		b := NewRAGBinding()
		b.Bind(reg, RAGUnauthenticatedTenant(tenantid.System))
		if err := NewScopedVectorStoreAdapter(b).EnsureNamespace(context.Background(), "docs", 3, "cosine"); err != nil {
			t.Fatalf("EnsureNamespace under a strict floor on an unauthenticated node: %v", err)
		}
		if len(reg.asked) != 1 || reg.asked[0] != tenantid.System {
			t.Fatalf("resolved %v, want [%s]", reg.asked, tenantid.System)
		}
	})
	t.Run("no tenant on an authenticated composition", func(t *testing.T) {
		reg := newStrictVectorRegistry(t)
		b := NewRAGBinding()
		b.Bind(reg)
		err := NewScopedVectorStoreAdapter(b).EnsureNamespace(context.Background(), "docs", 3, "cosine")
		var required *RAGTenantRequiredError
		if !errors.As(err, &required) {
			t.Fatalf("EnsureNamespace with no tenant = %v, want *RAGTenantRequiredError", err)
		}
	})
}

// The vector service's own strict check still refuses a create whose
// context binds no tenant, and admits one that binds the system tenant by
// name (a composition that acts for it).
func TestVectorService_StrictFloorRefusesOnlyAnUnboundCreate(t *testing.T) {
	svc := newStrictVectorRegistry(t).svc
	_, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{Namespace: "docs", Dimension: 3})
	var required *TenantRequiredError
	if !errors.As(err, &required) {
		t.Fatalf("unbound create = %v, want *TenantRequiredError", err)
	}
	ctx := tenant.WithTenantID(context.Background(), tenantid.System)
	if _, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 3}); err != nil {
		t.Fatalf("create bound to the system tenant: %v", err)
	}
}
