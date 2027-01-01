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

//go:build qrdb_vector

package service

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/interfaces"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// =============================================================================
// GAP 1: Tenant-partition namespace keys
// =============================================================================

// TestScopedNamespace_Format verifies the scoped key format.
func TestScopedNamespace_Format(t *testing.T) {
	tests := []struct {
		name     string
		tenantID string
		logical  string
		want     string
	}{
		{"explicit tenant", "alice", "docs", "alice\x1fdocs"},
		{"explicit tenant", "bob", "docs", "bob\x1fdocs"},
		{"system tenant", tenantid.System, "docs", "\x1fdocs"},
		{"empty string tenant", "", "docs", "\x1fdocs"},
	}
	for _, tc := range tests {
		t.Run(tc.name+" "+tc.tenantID, func(t *testing.T) {
			got := scopedNamespace(tc.tenantID, tc.logical)
			assert.Equal(t, tc.want, got)
		})
	}
}

// TestUnscopedNamespace_Roundtrip verifies scopedNamespace and unscopedNamespace
// are mutual inverses for valid inputs.
func TestUnscopedNamespace_Roundtrip(t *testing.T) {
	cases := []struct {
		tenantID string
		logical  string
	}{
		{"alice", "docs"},
		{"bob", "my-vectors"},
		{tenantid.System, "global"},
		{"", "legacy"},
	}
	for _, tc := range cases {
		physical := scopedNamespace(tc.tenantID, tc.logical)
		gotTenant, gotLogical := unscopedNamespace(physical)
		expectedTenant := tc.tenantID
		if expectedTenant == "" {
			expectedTenant = tenantid.System
		}
		assert.Equal(t, expectedTenant, gotTenant, "tenant mismatch for %q/%q", tc.tenantID, tc.logical)
		assert.Equal(t, tc.logical, gotLogical, "logical mismatch for %q/%q", tc.tenantID, tc.logical)
	}
}

// TestTwoTenantsCreateSameLogicalNamespace verifies that two tenants creating
// the same logical namespace name get independent, non-colliding storage keys.
func TestTwoTenantsCreateSameLogicalNamespace(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctxA := tenant.WithTenantID(context.Background(), "tenant-a")
	ctxB := tenant.WithTenantID(context.Background(), "tenant-b")

	// Both tenants create a namespace with the same logical name.
	respA, err := svc.CreateNamespace(ctxA, &CreateNamespaceRequest{
		Namespace: "docs",
		Dimension: 3,
	})
	require.NoError(t, err)
	assert.Equal(t, "docs", respA.Namespace) // response shows logical name

	respB, err := svc.CreateNamespace(ctxB, &CreateNamespaceRequest{
		Namespace: "docs",
		Dimension: 3,
	})
	require.NoError(t, err)
	assert.Equal(t, "docs", respB.Namespace)

	// Insert a vector for tenant-a only.
	_, err = svc.UpsertVector(ctxA, &UpsertVectorRequest{
		Namespace: "docs",
		ID:        1,
		Vector:    []float32{1.0, 0.0, 0.0},
	})
	require.NoError(t, err)

	// Tenant-a's vector is visible to tenant-a.
	vecA, err := svc.GetVector(ctxA, &GetVectorRequest{
		Namespace:     "docs",
		ID:            1,
		IncludeVector: true,
	})
	require.NoError(t, err)
	assert.True(t, vecA.Found)

	// Tenant-b cannot see tenant-a's vector (different scoped key).
	_, err = svc.GetVector(ctxB, &GetVectorRequest{
		Namespace: "docs",
		ID:        1,
	})
	require.Error(t, err, "tenant-b must not find tenant-a's vector")
}

// TestListNamespacesReturnsOnlyCallersTenant verifies ListNamespaces filters by
// the calling tenant and returns logical (unscoped) names.
func TestListNamespacesReturnsOnlyCallersTenant(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()

	// Pre-populate storage with scoped namespaces for two different tenants.
	scopedA1 := scopedNamespace("tenant-a", "ns1")
	scopedA2 := scopedNamespace("tenant-a", "ns2")
	scopedB1 := scopedNamespace("tenant-b", "ns1")

	for _, ns := range []string{scopedA1, scopedA2, scopedB1} {
		require.NoError(t, storage.CreateNamespace(context.Background(), &vector.NamespaceInfo{
			Name:      ns,
			Dimension: 3,
		}))
	}

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctxA := tenant.WithTenantID(context.Background(), "tenant-a")
	respA, err := svc.ListNamespaces(ctxA, &ListNamespacesRequest{})
	require.NoError(t, err)
	assert.Equal(t, 2, respA.TotalCount, "tenant-a should see exactly 2 namespaces")

	// All returned namespaces belong to tenant-a and use logical names.
	for _, ns := range respA.Namespaces {
		assert.NotContains(t, ns.Namespace, "\x1f", "response must use logical name, not scoped key")
		assert.True(t, ns.Namespace == "ns1" || ns.Namespace == "ns2")
	}

	ctxB := tenant.WithTenantID(context.Background(), "tenant-b")
	respB, err := svc.ListNamespaces(ctxB, &ListNamespacesRequest{})
	require.NoError(t, err)
	assert.Equal(t, 1, respB.TotalCount, "tenant-b should see exactly 1 namespace")
}

// =============================================================================
// GAP 2: Strict-mode gating
// =============================================================================

// TestStrictTenantIsolation_RejectsEmptyTenant verifies that when strict mode
// is enabled, CreateNamespace rejects requests from the system tenant (i.e.
// requests without an explicit tenant in context).
func TestStrictTenantIsolation_RejectsEmptyTenant(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()

	svc, err := NewVectorService(storage, logger, WithClusterIsolationPolicyReader(
		fixedClusterIsolationPolicyReader{policy: tenant.ClusterIsolationPolicyStrict}))
	require.NoError(t, err)

	// No tenant in context → FromContext returns SystemTenantID → rejected.
	_, err = svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "docs",
		Dimension: 3,
	})
	require.Error(t, err, "strict mode must reject system-tenant creates")

	tenantErr := requireErrorAs[*TenantRequiredError](t, err)
	assert.Equal(t, "CreateNamespace", tenantErr.Op)
}

// TestStrictTenantIsolation_AllowsExplicitTenant verifies that strict mode
// permits creates when an explicit tenant is bound in the context.
func TestStrictTenantIsolation_AllowsExplicitTenant(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()

	svc, err := NewVectorService(storage, logger, WithClusterIsolationPolicyReader(
		fixedClusterIsolationPolicyReader{policy: tenant.ClusterIsolationPolicyStrict}))
	require.NoError(t, err)

	ctx := tenant.WithTenantID(context.Background(), "acme-corp")
	resp, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{
		Namespace: "docs",
		Dimension: 3,
	})
	require.NoError(t, err)
	assert.Equal(t, "docs", resp.Namespace)
}

// TestStrictTenantIsolation_DisabledAllowsSystemTenant verifies that when strict
// mode is disabled (default), the system tenant can create namespaces.
// dimensionLimits answers each tenant's own vector_dims limit.
type dimensionLimits map[string]*int64

func (l dimensionLimits) Quotas(_ context.Context, tenantID string) (*quota.Quotas, error) {
	return &quota.Quotas{MaxVectorDims: l[tenantID]}, nil
}

// TestCreateNamespace_DimensionAboveTheLimitRefused: a namespace is created up
// to its tenant's vector_dims limit and refused above it, before anything is
// stored. Zero allows none, -1 and absent any, and the system tenant has no
// limit.
func TestCreateNamespace_DimensionAboveTheLimitRefused(t *testing.T) {
	zero, eight, unlimited := int64(0), int64(8), int64(-1)
	checker, err := quota.NewService(dimensionLimits{
		"none": &zero, "eight": &eight, "any": &unlimited, tenantid.System: &zero,
	}, nil)
	require.NoError(t, err)
	checker.RegisterCounter(quota.ResourceVectorDims, func(context.Context, string) (int64, error) { return 0, nil })

	tests := []struct {
		tenant    string
		dimension uint32
		limit     int64 // the limit that refuses; -1 when the create succeeds
	}{
		{"eight", 8, -1},
		{"eight", 9, 8},
		{"none", 1, 0},
		{"any", 4096, -1},
		{"default", 4096, -1},
		{tenantid.System, 4096, -1},
	}
	for _, tc := range tests {
		t.Run(fmt.Sprintf("%s/%d", tc.tenant, tc.dimension), func(t *testing.T) {
			svc, err := NewVectorService(newMockVectorStorage(), newMockLogger())
			require.NoError(t, err)
			svc.(*vectorService).SetVectorDimensionChecker(checker)
			ctx := tenant.WithTenantID(t.Context(), tc.tenant)

			_, err = svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: tc.dimension})
			listed, listErr := svc.ListNamespaces(ctx, &ListNamespacesRequest{})
			require.NoError(t, listErr)
			if tc.limit < 0 {
				require.NoError(t, err)
				assert.Len(t, listed.Namespaces, 1)
				return
			}
			exceeded := requireErrorAs[*quota.ExceededError](t, err)
			assert.Equal(t, quota.ResourceVectorDims, exceeded.Resource)
			assert.Equal(t, tc.limit, exceeded.Limit)
			assert.Empty(t, listed.Namespaces)

			svc.(*vectorService).SetVectorDimensionChecker(nil)
			_, err = svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: tc.dimension})
			require.NoError(t, err, "without a checker no limit holds")
		})
	}
}

func TestStrictTenantIsolation_DisabledAllowsSystemTenant(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	resp, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "docs",
		Dimension: 3,
	})
	require.NoError(t, err)
	assert.Equal(t, "docs", resp.Namespace)
}

// TestCreateNamespaceStampsTenantID verifies that the TenantID field in the
// persisted NamespaceInfo is stamped from the calling context.
func TestCreateNamespaceStampsTenantID(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()

	var captured *vector.NamespaceInfo
	storage.createNamespaceFn = func(ctx context.Context, info *vector.NamespaceInfo) error {
		captured = info
		return nil
	}

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctx := tenant.WithTenantID(context.Background(), "my-tenant")
	_, err = svc.CreateNamespace(ctx, &CreateNamespaceRequest{
		Namespace: "vectors",
		Dimension: 4,
	})
	require.NoError(t, err)

	require.NotNil(t, captured)
	assert.Equal(t, "my-tenant", captured.TenantID)
	assert.Equal(t, scopedNamespace("my-tenant", "vectors"), captured.Name)
}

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

// metadataRecord is the one stored vector the interleave tests update; the
// storage double reads it on GetVector and replaces it on every write.
type metadataRecord struct {
	mu   sync.Mutex
	meta map[string]string
}

func (r *metadataRecord) get() map[string]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return maps.Clone(r.meta)
}

func (r *metadataRecord) set(m map[string]string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.meta = maps.Clone(m)
}

// newMetadataInterleaveSvc builds a standalone or raft vector service over
// one stored vector. Its first GetVector closes entered, reports whether
// writeMu was held, and waits for release.
func newMetadataInterleaveSvc(t *testing.T, raft bool) (svc *vectorService, rec *metadataRecord, entered chan bool, release chan struct{}) {
	t.Helper()
	const ns = "um-atomic-ns"
	base, store := newVecSvcWithNamespace(t, ns, 2)
	rec = &metadataRecord{meta: map[string]string{}}
	entered, release = make(chan bool, 1), make(chan struct{})
	var armed atomic.Bool
	armed.Store(true)
	store.getVectorFn = func(_ context.Context, _ string, id uint64) (*vector.VectorValue, error) {
		if armed.CompareAndSwap(true, false) {
			// TryLock fails only if the reader already holds writeMu.
			held := !svc.writeMu.TryLock()
			if !held {
				svc.writeMu.Unlock()
			}
			entered <- held
			<-release
		}
		return &vector.VectorValue{ID: id, Embedding: []float32{1, 2}, Metadata: rec.get(), Version: 1}, nil
	}
	store.upsertVectorFn = func(_ context.Context, _ string, v *vector.VectorValue) error {
		rec.set(v.Metadata)
		return nil
	}
	if !raft {
		svc = base.(*vectorService)
		return svc, rec, entered, release
	}
	// The raft double applies each upsert proposal to the record, as the
	// state machine would.
	node := &mockRaftNode{syncProposeFn: func(_ context.Context, _ uint64, data []byte) error {
		cmd, err := statemachine.DecodeVectorCommand(data)
		if err != nil {
			return err
		}
		m := make(map[string]string, len(cmd.Metadata))
		for k, v := range cmd.Metadata {
			m[k] = fmt.Sprint(v)
		}
		rec.set(m)
		return nil
	}}
	rs, err := NewVectorService(store, newVecTestLogger(), WithRaftNode(node), WithNodeID("test-node"))
	require.NoError(t, err)
	svc = rs.(*vectorService)
	return svc, rec, entered, release
}

// UpdateMetadata reads the stored vector and writes its new metadata as one
// step under writeMu: a second update that starts while the first is
// between its read and its write waits, and neither change is lost.
func TestVectorService_UpdateMetadata_AtomicReadModifyWrite(t *testing.T) {
	for _, mode := range []struct {
		name string
		raft bool
	}{{"standalone", false}, {"raft", true}} {
		t.Run(mode.name, func(t *testing.T) {
			svc, rec, entered, release := newMetadataInterleaveSvc(t, mode.raft)
			ctx := context.Background()
			update := func(key string) chan error {
				done := make(chan error, 1)
				go func() {
					_, err := svc.UpdateMetadata(ctx, &UpdateVectorMetadataRequest{
						Namespace: "um-atomic-ns", ID: 9, MergeMetadata: true,
						Metadata: map[string]interface{}{key: "1"},
					})
					done <- err
				}()
				return done
			}

			first := update("a")
			require.True(t, <-entered, "UpdateMetadata read the stored vector without holding writeMu")
			second := update("b")
			close(release)
			require.NoError(t, <-first)
			require.NoError(t, <-second)
			require.Equal(t, map[string]string{"a": "1", "b": "1"}, rec.get())
		})
	}
}

// An UpsertVector that starts while UpdateMetadata is between its read and
// its write lands after it, so the metadata update cannot overwrite it with
// the embedding it read before.
func TestVectorService_UpdateMetadata_UpsertWaitsForIt(t *testing.T) {
	for _, mode := range []struct {
		name string
		raft bool
	}{{"standalone", false}, {"raft", true}} {
		t.Run(mode.name, func(t *testing.T) {
			svc, rec, entered, release := newMetadataInterleaveSvc(t, mode.raft)
			ctx := context.Background()
			updated := make(chan error, 1)
			go func() {
				_, err := svc.UpdateMetadata(ctx, &UpdateVectorMetadataRequest{
					Namespace: "um-atomic-ns", ID: 9, Metadata: map[string]interface{}{"a": "1"},
				})
				updated <- err
			}()
			require.True(t, <-entered, "UpdateMetadata read the stored vector without holding writeMu")
			upserted := make(chan error, 1)
			go func() {
				_, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
					Namespace: "um-atomic-ns", ID: 9, Vector: []float32{3, 4},
					Metadata: map[string]interface{}{"u": "1"},
				})
				upserted <- err
			}()
			close(release)
			require.NoError(t, <-updated)
			require.NoError(t, <-upserted)
			require.Equal(t, map[string]string{"u": "1"}, rec.get(), "the upsert landed before the metadata update's write")
		})
	}
}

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

// mockLogger implements interfaces.Logger for testing.
type mockLogger struct {
	fields map[string]interface{}
}

func newMockLogger() *mockLogger {
	return &mockLogger{
		fields: make(map[string]interface{}),
	}
}

func (l *mockLogger) Debug(msg string, args ...any)                              {}
func (l *mockLogger) Debugf(format string, args ...interface{})                  {}
func (l *mockLogger) Info(msg string, args ...any)                               {}
func (l *mockLogger) Infof(format string, args ...interface{})                   {}
func (l *mockLogger) Warn(msg string, args ...any)                               {}
func (l *mockLogger) Warnf(format string, args ...interface{})                   {}
func (l *mockLogger) Error(msg string, args ...any)                              {}
func (l *mockLogger) Errorf(format string, args ...interface{})                  {}
func (l *mockLogger) Fatal(msg string)                                           {}
func (l *mockLogger) Fatalf(format string, args ...interface{})                  {}
func (l *mockLogger) WithField(key string, value interface{}) interfaces.Logger  { return l }
func (l *mockLogger) WithFields(fields map[string]interface{}) interfaces.Logger { return l }
func (l *mockLogger) WithError(err error) interfaces.Logger                      { return l }
