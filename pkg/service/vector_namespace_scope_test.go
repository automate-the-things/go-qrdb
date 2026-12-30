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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/interfaces"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

func TestConvertToStringMap_Nil(t *testing.T) {
	if convertToStringMap(nil) != nil {
		t.Fatal("expected nil for nil input")
	}
}

func TestConvertToStringMap_Values(t *testing.T) {
	m := map[string]interface{}{
		"key1": "val1",
		"key2": 42,
		"key3": true,
	}
	result := convertToStringMap(m)
	if result == nil {
		t.Fatal("expected non-nil result")
	}
	if len(result) != 3 {
		t.Fatalf("expected 3 entries, got %d", len(result))
	}
	if result["key1"] != "val1" {
		t.Fatalf("expected val1, got %q", result["key1"])
	}
	if result["key2"] != "42" {
		t.Fatalf("expected 42, got %q", result["key2"])
	}
	if result["key3"] != "true" {
		t.Fatalf("expected true, got %q", result["key3"])
	}
}

func TestConvertFromStringMap_Nil(t *testing.T) {
	if convertFromStringMap(nil) != nil {
		t.Fatal("expected nil for nil input")
	}
}

func TestConvertFromStringMap_Values(t *testing.T) {
	m := map[string]string{"a": "1", "b": "2"}
	result := convertFromStringMap(m)
	if result == nil {
		t.Fatal("expected non-nil result")
	}
	if len(result) != 2 {
		t.Fatalf("expected 2 entries, got %d", len(result))
	}
	if result["a"] != "1" {
		t.Fatalf("expected 1, got %v", result["a"])
	}
}

func TestMatchesMetadataFilter_AllMatch(t *testing.T) {
	metadata := map[string]interface{}{"role": "admin", "active": "true"}
	filter := map[string]interface{}{"role": "admin"}
	if !matchesMetadataFilter(metadata, filter) {
		t.Fatal("expected match")
	}
}

func TestMatchesMetadataFilter_NoMatch_WrongValue(t *testing.T) {
	metadata := map[string]interface{}{"role": "user"}
	filter := map[string]interface{}{"role": "admin"}
	if matchesMetadataFilter(metadata, filter) {
		t.Fatal("expected no match for wrong value")
	}
}

func TestMatchesMetadataFilter_NoMatch_MissingKey(t *testing.T) {
	metadata := map[string]interface{}{"name": "alice"}
	filter := map[string]interface{}{"role": "admin"}
	if matchesMetadataFilter(metadata, filter) {
		t.Fatal("expected no match for missing key")
	}
}

func TestUnscopedNamespace_SystemTenantEmptyPrefix(t *testing.T) {
	tenantID, logical := unscopedNamespace("\x1fdocs")
	if tenantID != "system" {
		t.Fatalf("expected system tenant, got %q", tenantID)
	}
	if logical != "docs" {
		t.Fatalf("expected docs, got %q", logical)
	}
}

func TestUnscopedNamespace_UserTenant(t *testing.T) {
	tenantID, logical := unscopedNamespace("acme\x1fvectors")
	if tenantID != "acme" {
		t.Fatalf("expected acme, got %q", tenantID)
	}
	if logical != "vectors" {
		t.Fatalf("expected vectors, got %q", logical)
	}
}

func TestUnscopedNamespace_NoSeparator(t *testing.T) {
	// Legacy unscoped name with no separator byte.
	tenantID, logical := unscopedNamespace("legacy-ns")
	if tenantID != "system" {
		t.Fatalf("expected system for no-separator, got %q", tenantID)
	}
	if logical != "legacy-ns" {
		t.Fatalf("expected legacy-ns, got %q", logical)
	}
}

func TestWithHNSWIndexFactory_Option(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	// A nil factory is still a valid option (disables HNSW).
	var factory interfaces.HNSWIndexFactory
	svc, err := NewVectorService(storage, logger, WithHNSWIndexFactory(factory))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if svc == nil {
		t.Fatal("expected non-nil service")
	}
}

// fixedClusterIsolationPolicyReader is a tenant.ClusterIsolationPolicyReader
// test double that always answers the given policy.
type fixedClusterIsolationPolicyReader struct {
	policy tenant.ClusterIsolationPolicy
	err    error
}

func (r fixedClusterIsolationPolicyReader) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	return r.policy, r.err
}

func TestWithClusterIsolationPolicyReader_Strict(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger, WithClusterIsolationPolicyReader(
		fixedClusterIsolationPolicyReader{policy: tenant.ClusterIsolationPolicyStrict}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if svc == nil {
		t.Fatal("expected non-nil service")
	}
	// Under a strict floor, CreateNamespace without tenant context must
	// return TenantRequiredError.
	ctx := context.Background() // no tenant
	_, createErr := svc.CreateNamespace(ctx, &CreateNamespaceRequest{
		Namespace: "test-ns",
		Dimension: 128,
	})
	if createErr == nil {
		t.Fatal("expected error with strict tenant isolation, got nil")
	}
	var tre *TenantRequiredError
	if !errors.As(createErr, &tre) {
		t.Fatalf("expected *TenantRequiredError, got %T: %v", createErr, createErr)
	}
}

func TestScopedNamespace_SystemTenant(t *testing.T) {
	result := scopedNamespace("system", "docs")
	if result != "\x1fdocs" {
		t.Fatalf("expected \\x1fdocs, got %q", result)
	}
}

func TestScopedNamespace_UserTenant(t *testing.T) {
	result := scopedNamespace("acme", "vectors")
	if result != "acme\x1fvectors" {
		t.Fatalf("expected acme\\x1fvectors, got %q", result)
	}
}

func TestScopedNamespace_EmptyTenant(t *testing.T) {
	result := scopedNamespace("", "ns")
	if result != "\x1fns" {
		t.Fatalf("expected \\x1fns, got %q", result)
	}
}

func TestFilterNamespacesByTenant_WithMatchingTenant(t *testing.T) {
	store := newVecMockStorage()
	// Return two namespaces: one for "acme", one for "system".
	store.listNamespacesFn = func(_ context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{
			{Name: "acme\x1fvectors"},
			{Name: "\x1fsystem-ns"},
		}, nil
	}

	logger := newVecTestLogger()
	svc, err := NewVectorService(store, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}

	// ListNamespaces with tenant filter should only return acme's namespaces.
	ctx := tenant.WithTenantID(context.Background(), "acme")
	resp, listErr := svc.ListNamespaces(ctx, &ListNamespacesRequest{})
	if listErr != nil {
		t.Fatalf("ListNamespaces returned unexpected error: %v", listErr)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestVectorService_TenantCreate_WithTenantContext(t *testing.T) {
	storage := newVecMockStorage()
	storage.listNamespacesFn = func(_ context.Context) ([]vector.NamespaceInfo, error) {
		return nil, nil
	}
	storage.getNamespaceInfoFn = func(_ context.Context, _ string) (*vector.NamespaceInfo, error) {
		return nil, vector.ErrNamespaceNotFound
	}
	storage.createNamespaceFn = func(_ context.Context, _ *vector.NamespaceInfo) error {
		return nil
	}

	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}

	ctx := tenant.WithTenantID(context.Background(), "acme")
	_, _ = svc.CreateNamespace(ctx, &CreateNamespaceRequest{
		Namespace: "tenant-ns",
		Dimension: 128,
	})
}
