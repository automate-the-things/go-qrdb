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
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/interfaces"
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

// newPorterVectorService is a vector service over a fresh mock store, as
// the backup provider sees it.
func newPorterVectorService(t *testing.T) (VectorService, TenantVectorPorter, *mockVectorStorage) {
	t.Helper()
	st := newMockVectorStorage()
	svc, err := NewVectorService(st, newMockLogger())
	require.NoError(t, err)
	porter, ok := svc.(TenantVectorPorter)
	require.True(t, ok, "the vector service carries tenant vector parts")
	return svc, porter, st
}

func porterCreate(t *testing.T, svc VectorService, tenantID, ns string, ids ...uint64) {
	t.Helper()
	ctx := tenant.WithTenantID(context.Background(), tenantID)
	_, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: ns, Dimension: 3})
	require.NoError(t, err)
	for _, id := range ids {
		_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: ns, ID: id, Vector: []float32{float32(id), 0, 1}})
		require.NoError(t, err)
	}
}

func porterNamespaces(t *testing.T, svc VectorService, tenantID string) []string {
	t.Helper()
	resp, err := svc.ListNamespaces(tenant.WithTenantID(context.Background(), tenantID), &ListNamespacesRequest{})
	require.NoError(t, err)
	var names []string
	for _, ns := range resp.Namespaces {
		names = append(names, ns.Namespace)
	}
	return names
}

// A tenant's vector part holds only its own namespaces, under their
// logical names and in name order, and imports back under the tenant on
// another node, where the other tenants see none of it.
func TestVectorService_TenantVectorPartRoundTrip(t *testing.T) {
	src, porter, _ := newPorterVectorService(t)
	porterCreate(t, src, "tenant-a", "notes", 7)
	porterCreate(t, src, "tenant-a", "docs", 1, 2)
	porterCreate(t, src, "tenant-b", "docs", 9)
	porterCreate(t, src, tenantid.System, "global", 3)

	part, err := porter.ExportTenantVectors(context.Background(), "tenant-a")
	require.NoError(t, err)
	var nss []vectorUnitNamespace
	require.NoError(t, json.Unmarshal(part, &nss))
	require.Len(t, nss, 2)
	assert.Equal(t, "docs", nss[0].Info.Name)
	assert.Equal(t, "notes", nss[1].Info.Name)
	assert.Len(t, nss[0].Vectors, 2)
	assert.Len(t, nss[1].Vectors, 1)

	none, err := porter.ExportTenantVectors(context.Background(), "tenant-c")
	require.NoError(t, err)
	assert.Nil(t, none, "a tenant without namespaces has no vector part")

	multi, ok := src.(TenantVectorsExporter)
	require.True(t, ok)
	parts, err := multi.ExportTenantsVectors(context.Background(), []string{"tenant-b", tenantid.System})
	require.NoError(t, err)
	require.Len(t, parts, 2)
	var bNss, sysNss []vectorUnitNamespace
	require.NoError(t, json.Unmarshal(parts[0], &bNss))
	require.NoError(t, json.Unmarshal(parts[1], &sysNss))
	require.Len(t, bNss, 1)
	require.Len(t, sysNss, 1)
	assert.Equal(t, uint64(9), bNss[0].Vectors[0].ID)
	assert.Equal(t, "global", sysNss[0].Info.Name)

	dst, dstPorter, _ := newPorterVectorService(t)
	revert, err := dstPorter.ImportTenantVectors(context.Background(), "tenant-a", part)
	require.NoError(t, err)
	require.NotNil(t, revert)
	assert.ElementsMatch(t, []string{"docs", "notes"}, porterNamespaces(t, dst, "tenant-a"))
	assert.Empty(t, porterNamespaces(t, dst, "tenant-b"), "the import lands under its own tenant only")
	got, err := dst.GetVector(tenant.WithTenantID(context.Background(), "tenant-a"),
		&GetVectorRequest{Namespace: "docs", ID: 2, IncludeVector: true})
	require.NoError(t, err)
	require.True(t, got.Found)
	assert.Equal(t, []float32{2, 0, 1}, got.Vector)

	// A second import of the same part meets the namespaces it made.
	_, err = dstPorter.ImportTenantVectors(context.Background(), "tenant-a", part)
	nsErr := requireErrorAs[*NamespaceExistsError](t, err)
	assert.Equal(t, "docs", nsErr.Namespace)
	assert.ElementsMatch(t, []string{"docs", "notes"}, porterNamespaces(t, dst, "tenant-a"))

	// revert takes the imported namespaces back out.
	require.NoError(t, revert(context.Background()))
	assert.Empty(t, porterNamespaces(t, dst, "tenant-a"))
}

// An import that meets a namespace the target holds part way through
// leaves none of the namespaces it created before it.
func TestVectorService_ImportTenantVectorsRefusalLeavesNothing(t *testing.T) {
	src, porter, _ := newPorterVectorService(t)
	porterCreate(t, src, "tenant-a", "docs", 1)
	porterCreate(t, src, "tenant-a", "notes", 2)
	part, err := porter.ExportTenantVectors(context.Background(), "tenant-a")
	require.NoError(t, err)

	dst, dstPorter, st := newPorterVectorService(t)
	porterCreate(t, dst, "tenant-a", "notes", 5)
	revert, err := dstPorter.ImportTenantVectors(context.Background(), "tenant-a", part)
	nsErr := requireErrorAs[*NamespaceExistsError](t, err)
	assert.Equal(t, "notes", nsErr.Namespace)
	assert.Nil(t, revert)
	assert.Equal(t, []string{"notes"}, porterNamespaces(t, dst, "tenant-a"),
		"the docs namespace the import created is taken back out")
	stored, err := st.ListNamespaces(context.Background())
	require.NoError(t, err)
	for _, info := range stored {
		assert.NotEqual(t, scopedNamespace("tenant-a", "docs"), info.Name, "no docs namespace is left in the store")
	}
	got, err := dst.GetVector(tenant.WithTenantID(context.Background(), "tenant-a"),
		&GetVectorRequest{Namespace: "notes", ID: 5})
	require.NoError(t, err)
	assert.True(t, got.Found, "the namespace the target held keeps its vectors")
}

// An empty part imports nothing; an undecodable part or one naming an
// unknown geometry is refused, and a closed service refuses both ways.
func TestVectorService_TenantVectorPartRefusals(t *testing.T) {
	svc, porter, _ := newPorterVectorService(t)

	revert, err := porter.ImportTenantVectors(context.Background(), "tenant-a", nil)
	require.NoError(t, err)
	require.NoError(t, revert(context.Background()))

	_, err = porter.ImportTenantVectors(context.Background(), "tenant-a", []byte("{not json"))
	require.ErrorContains(t, err, "decode vector part")

	bad, err := json.Marshal([]map[string]any{{"info": map[string]any{"name": "docs", "dimension": 3, "DistanceMetric": "bogus"}}})
	require.NoError(t, err)
	_, err = porter.ImportTenantVectors(context.Background(), "tenant-a", bad)
	geoErr := requireErrorAs[*UnsupportedNamespaceGeometryError](t, err)
	assert.Equal(t, "docs", geoErr.Namespace)
	assert.Empty(t, porterNamespaces(t, svc, "tenant-a"))

	porterCreate(t, svc, "tenant-a", "docs", 1)
	part, err := porter.ExportTenantVectors(context.Background(), "tenant-a")
	require.NoError(t, err)

	closer, ok := svc.(io.Closer)
	require.True(t, ok)
	require.NoError(t, closer.Close())
	_, err = porter.ExportTenantVectors(context.Background(), "tenant-a")
	requireErrorAs[*VectorServiceClosedError](t, err)
	_, err = porter.ImportTenantVectors(context.Background(), "tenant-b", part)
	requireErrorAs[*VectorServiceClosedError](t, err)
}

// vectorPartJSON is a vector part holding nss.
func vectorPartJSON(t *testing.T, nss ...vectorUnitNamespace) []byte {
	t.Helper()
	part, err := json.Marshal(nss)
	require.NoError(t, err)
	return part
}

// partNamespace is a namespace of a vector part, with a vector per ID.
func partNamespace(name string, ids ...uint64) vectorUnitNamespace {
	ns := vectorUnitNamespace{Info: vector.NamespaceInfo{Name: name, Dimension: 1, DistanceMetric: "L2", IndexType: "HNSW", CreatedAt: 5, UpdatedAt: 6}}
	for _, id := range ids {
		ns.Vectors = append(ns.Vectors, &vector.VectorValue{ID: id, Embedding: []float32{float32(id)}, Version: 1, CreatedAt: 7, UpdatedAt: 8})
	}
	return ns
}

// seedNamespace puts a record in st as no request could.
func seedNamespace(st *mockVectorStorage, info vector.NamespaceInfo, vecs ...*vector.VectorValue) {
	held := map[uint64]*vector.VectorValue{}
	for _, vec := range vecs {
		held[vec.ID] = vec
	}
	st.namespaces[info.Name], st.vectors[info.Name] = &mockNamespaceData{info: &info}, held
}

// An export that would lack a vector, or change one, fails: so does one that
// cannot tell whose a stored namespace is, whichever tenant is exported.
func TestVectorService_ExportTenantVectorsRefusals(t *testing.T) {
	errStore := errors.New("injected store fault")
	key := scopedNamespace("tenant-a", "docs")
	for name, tc := range map[string]struct {
		tenant string
		set    func(st *mockVectorStorage, cancel func())
		want   error
		text   string
	}{
		"no tenant":               {tenant: "", text: "not a tenant ID"},
		"tenant with a separator": {tenant: "tenant-a" + namespaceSep + "x", text: "not a tenant ID"},
		"namespace of no tenant":  {tenant: "tenant-a", set: func(st *mockVectorStorage, _ func()) { seedNamespace(st, vector.NamespaceInfo{Name: "docs"}) }, text: "cannot be told"},
		"second spelling of a key": {tenant: "tenant-a", set: func(st *mockVectorStorage, _ func()) {
			seedNamespace(st, vector.NamespaceInfo{Name: tenantid.System + namespaceSep + "docs"})
		}, text: "cannot be told"},
		"record of another tenant": {tenant: "tenant-c", set: func(st *mockVectorStorage, _ func()) {
			seedNamespace(st, vector.NamespaceInfo{Name: key, TenantID: "tenant-b"})
		}, text: "cannot be told"},
		"list": {tenant: "tenant-a", set: func(st *mockVectorStorage, _ func()) {
			st.listNamespacesFn = func(context.Context) ([]vector.NamespaceInfo, error) { return nil, errStore }
		}, want: errStore, text: "list vector namespaces"},
		"scan": {tenant: "tenant-a", set: func(st *mockVectorStorage, _ func()) {
			seedNamespace(st, vector.NamespaceInfo{Name: key})
			st.scanNamespaceFn = func(context.Context, string, *vector.ScanOptions) ([]*vector.VectorValue, error) {
				return nil, errStore
			}
		}, want: errStore, text: `read vector namespace "docs"`},
		"cancelled": {tenant: "tenant-a", set: func(st *mockVectorStorage, cancel func()) {
			seedNamespace(st, vector.NamespaceInfo{Name: key})
			cancel()
		}, want: context.Canceled},
		"unknown geometry": {tenant: "tenant-a", set: func(st *mockVectorStorage, _ func()) {
			seedNamespace(st, vector.NamespaceInfo{Name: key, IndexType: "bogus"})
		}, text: "bogus"},
		"label not text": {tenant: "tenant-a", set: func(st *mockVectorStorage, _ func()) {
			seedNamespace(st, vector.NamespaceInfo{Name: key, Labels: map[string]string{"k": "\xff"}})
		}, text: "not UTF-8"},
		"metadata not text": {tenant: "tenant-a", set: func(st *mockVectorStorage, _ func()) {
			seedNamespace(st, vector.NamespaceInfo{Name: key}, &vector.VectorValue{ID: 4, Metadata: map[string]string{"\xff": "v"}})
		}, text: "vector 4 holds metadata that is not UTF-8"},
		"embedding not a number": {tenant: "tenant-a", set: func(st *mockVectorStorage, _ func()) {
			seedNamespace(st, vector.NamespaceInfo{Name: key}, &vector.VectorValue{ID: 4, Embedding: []float32{float32(math.NaN())}})
		}, text: "encode vector part"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			_, porter, st := newPorterVectorService(t)
			if tc.set != nil {
				tc.set(st, cancel)
			}
			part, err := porter.ExportTenantVectors(ctx, tc.tenant)
			require.ErrorContains(t, err, tc.text)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
			}
			assert.Nil(t, part)
		})
	}
}

// A part that cannot go in whole is refused before the first write.
func TestVectorService_ImportTenantVectorsChecksBeforeItWrites(t *testing.T) {
	errStore := errors.New("injected store fault")
	good := partNamespace("a", 1)
	with := func(edit func(ns *vectorUnitNamespace)) []vectorUnitNamespace {
		ns := partNamespace("docs", 1, 2)
		edit(&ns)
		return []vectorUnitNamespace{good, ns}
	}
	for name, tc := range map[string]struct {
		tenant string
		nss    []vectorUnitNamespace
		lookup error
		text   string
	}{
		"no tenant":               {nss: with(func(*vectorUnitNamespace) {}), text: "not a tenant ID"},
		"tenant with a separator": {tenant: "a" + namespaceSep, nss: with(func(*vectorUnitNamespace) {}), text: "not a tenant ID"},
		"no name":                 {tenant: "tenant-a", nss: with(func(ns *vectorUnitNamespace) { ns.Info.Name = "" }), text: "has no name"},
		"named twice":             {tenant: "tenant-a", nss: []vectorUnitNamespace{good, good}, text: `namespace "a" twice`},
		"another tenant's":        {tenant: "tenant-a", nss: with(func(ns *vectorUnitNamespace) { ns.Info.TenantID = "tenant-b" }), text: `names tenant "tenant-b"`},
		"no vector":               {tenant: "tenant-a", nss: with(func(ns *vectorUnitNamespace) { ns.Vectors[1] = nil }), text: "without an ID"},
		"no ID":                   {tenant: "tenant-a", nss: with(func(ns *vectorUnitNamespace) { ns.Vectors[1].ID = 0 }), text: "without an ID"},
		"ID twice":                {tenant: "tenant-a", nss: with(func(ns *vectorUnitNamespace) { ns.Vectors[1].ID = 1 }), text: "vector 1 twice"},
		"target not read":         {tenant: "tenant-a", nss: []vectorUnitNamespace{good}, lookup: errStore, text: `look for vector namespace "a"`},
	} {
		t.Run(name, func(t *testing.T) {
			_, porter, st := newPorterVectorService(t)
			st.createNamespaceFn = func(context.Context, *vector.NamespaceInfo) error {
				t.Error("a refused part reached the store")
				return errStore
			}
			if tc.lookup != nil {
				st.getNamespaceInfoFn = func(context.Context, string) (*vector.NamespaceInfo, error) { return nil, tc.lookup }
			}
			revert, err := porter.ImportTenantVectors(context.Background(), tc.tenant, vectorPartJSON(t, tc.nss...))
			require.ErrorContains(t, err, tc.text)
			if tc.lookup != nil {
				require.ErrorIs(t, err, tc.lookup)
			}
			assert.Nil(t, revert)
		})
	}
}

// A store written through Raft takes no part beside its log, and gives none.
func TestVectorService_TenantVectorPartRefusesRaft(t *testing.T) {
	svc, err := NewVectorService(newMockVectorStorage(), newMockLogger(), WithRaftNode(&mockRaftNode{}))
	require.NoError(t, err)
	porter := svc.(TenantVectorPorter)
	_, err = porter.ExportTenantVectors(context.Background(), "tenant-a")
	require.ErrorIs(t, err, errVectorPartRaft)
	_, err = porter.ImportTenantVectors(context.Background(), "tenant-a", vectorPartJSON(t, partNamespace("docs", 1)))
	require.ErrorIs(t, err, errVectorPartRaft)
}

// An import that fails on the way leaves nothing, also when its context is
// done, and when the write that failed is in all the same.
func TestVectorService_ImportTenantVectorsFaultLeavesNothing(t *testing.T) {
	errStore, errUndo := errors.New("injected store fault"), errors.New("injected undo fault")
	for name, tc := range map[string]struct {
		set   func(st *mockVectorStorage, cancel func())
		want  []error
		text  string
		stays []string
	}{
		"create applied all the same": {set: func(st *mockVectorStorage, _ func()) {
			var create func(ctx context.Context, info *vector.NamespaceInfo) error
			create = func(ctx context.Context, info *vector.NamespaceInfo) error {
				st.createNamespaceFn = nil
				err := st.CreateNamespace(ctx, info)
				if info.Name == scopedNamespace("tenant-a", "notes") {
					return errors.Join(errStore, err)
				}
				st.createNamespaceFn = create
				return err
			}
			st.createNamespaceFn = create
		}, want: []error{errStore}, text: `create vector namespace "notes"`},
		"taken by another create": {set: func(st *mockVectorStorage, _ func()) {
			st.createNamespaceFn = func(_ context.Context, info *vector.NamespaceInfo) error {
				seedNamespace(st, vector.NamespaceInfo{Name: info.Name})
				return vector.ErrNamespaceExists
			}
		}, text: "docs", stays: []string{"docs"}},
		"vectors": {set: func(st *mockVectorStorage, _ func()) {
			st.batchUpsertVectorsFn = func(ctx context.Context, ns string, vecs []*vector.VectorValue) error {
				st.batchUpsertVectorsFn = nil
				return errors.Join(errStore, st.BatchUpsertVectors(ctx, ns, vecs[:1]))
			}
		}, want: []error{errStore}, text: `write vector namespace "docs"`},
		"read back": {set: func(st *mockVectorStorage, _ func()) {
			st.batchUpsertVectorsFn = func(ctx context.Context, ns string, vecs []*vector.VectorValue) error {
				st.batchUpsertVectorsFn = nil
				st.getNamespaceInfoFn = func(context.Context, string) (*vector.NamespaceInfo, error) {
					st.getNamespaceInfoFn = nil
					return nil, errStore
				}
				return st.BatchUpsertVectors(ctx, ns, vecs)
			}
		}, want: []error{errStore}, text: `write vector namespace "docs"`},
		"cancelled": {set: func(st *mockVectorStorage, cancel func()) {
			st.batchUpsertVectorsFn = func(ctx context.Context, ns string, vecs []*vector.VectorValue) error {
				st.batchUpsertVectorsFn = nil
				cancel()
				return st.BatchUpsertVectors(ctx, ns, vecs)
			}
			st.deleteNamespaceFn = func(ctx context.Context, ns string) error {
				if _, bounded := ctx.Deadline(); !bounded || ctx.Err() != nil {
					return errUndo
				}
				st.deleteNamespaceFn = nil
				return st.DeleteNamespace(ctx, ns)
			}
		}, want: []error{context.Canceled}, text: `write vector namespace "notes"`},
		"index": {set: func(st *mockVectorStorage, cancel func()) {
			st.scanNamespaceFn = func(context.Context, string, *vector.ScanOptions) ([]*vector.VectorValue, error) {
				st.scanNamespaceFn = nil
				cancel()
				return nil, errStore
			}
			var remove func(ctx context.Context, ns string) error
			remove = func(ctx context.Context, ns string) error {
				if _, bounded := ctx.Deadline(); !bounded || ctx.Err() != nil {
					return errUndo
				}
				st.deleteNamespaceFn = nil
				defer func() { st.deleteNamespaceFn = remove }()
				return st.DeleteNamespace(ctx, ns)
			}
			st.deleteNamespaceFn = remove
		}, want: []error{errStore}, text: `"docs": build its index`},
		"index, not taken back": {set: func(st *mockVectorStorage, _ func()) {
			st.scanNamespaceFn = func(context.Context, string, *vector.ScanOptions) ([]*vector.VectorValue, error) {
				st.scanNamespaceFn = nil
				return nil, errStore
			}
			st.deleteNamespaceFn = func(context.Context, string) error { return errUndo }
		}, want: []error{errStore, errUndo}, text: "take the imported vectors back", stays: []string{"docs", "notes"}},
		"vectors, not taken back": {set: func(st *mockVectorStorage, _ func()) {
			st.batchUpsertVectorsFn = func(context.Context, string, []*vector.VectorValue) error { return errStore }
			st.scanNamespaceFn = func(context.Context, string, *vector.ScanOptions) ([]*vector.VectorValue, error) { return nil, errUndo }
		}, want: []error{errStore, errUndo}, text: "take the imported vectors back", stays: []string{"docs"}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			svc, porter, st := newPorterVectorService(t)
			tc.set(st, cancel)
			revert, err := porter.ImportTenantVectors(ctx, "tenant-a", vectorPartJSON(t, partNamespace("docs", 1, 2), partNamespace("notes", 3)))
			require.ErrorContains(t, err, tc.text)
			for _, want := range tc.want {
				require.ErrorIs(t, err, want)
			}
			assert.Nil(t, revert)
			assert.ElementsMatch(t, tc.stays, porterNamespaces(t, svc, "tenant-a"))
			if tc.stays == nil {
				assert.Empty(t, svc.(*vectorService).hnswIndexes, "an index is left")
			}
		})
	}
}

// A revert takes out what the import wrote, and nothing written since.
func TestVectorService_RevertKeepsLaterWrites(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "tenant-a")
	key := scopedNamespace("tenant-a", "docs")
	upsert := func(t *testing.T, svc VectorService, id uint64) {
		_, err := svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: id, Vector: []float32{9}})
		require.NoError(t, err)
	}
	remove := func(t *testing.T, svc VectorService) {
		_, err := svc.DeleteNamespace(ctx, &DeleteNamespaceRequest{Namespace: "docs"})
		require.NoError(t, err)
	}
	for name, tc := range map[string]struct {
		write func(t *testing.T, svc VectorService, st *mockVectorStorage)
		there bool
		left  []uint64
	}{
		"nothing written": {write: func(*testing.T, VectorService, *mockVectorStorage) {}},
		"vector added":    {write: func(t *testing.T, svc VectorService, _ *mockVectorStorage) { upsert(t, svc, 9) }, there: true, left: []uint64{9}},
		"vector replaced": {write: func(t *testing.T, svc VectorService, _ *mockVectorStorage) { upsert(t, svc, 2) }, there: true, left: []uint64{2}},
		"namespace changed": {write: func(t *testing.T, _ VectorService, st *mockVectorStorage) {
			require.NoError(t, st.UpdateNamespace(ctx, key, &vector.NamespaceUpdate{UpdatedAt: 1}))
		}, there: true},
		"namespace removed": {write: func(t *testing.T, svc VectorService, _ *mockVectorStorage) { remove(t, svc) }},
		"namespace created again": {write: func(t *testing.T, svc VectorService, st *mockVectorStorage) {
			remove(t, svc)
			seedNamespace(st, vector.NamespaceInfo{Name: key, TenantID: "tenant-a", CreatedAt: 1})
		}, there: true},
	} {
		t.Run(name, func(t *testing.T) {
			svc, porter, st := newPorterVectorService(t)
			// The store hands out its own record, as Pebble's may.
			st.getNamespaceInfoFn = func(_ context.Context, ns string) (*vector.NamespaceInfo, error) {
				if held := st.namespaces[ns]; held != nil {
					return held.info, nil
				}
				return nil, vector.ErrNamespaceNotFound
			}
			revert, err := porter.ImportTenantVectors(context.Background(), "tenant-a", vectorPartJSON(t, partNamespace("docs", 1, 2)))
			require.NoError(t, err)
			tc.write(t, svc, st)
			require.NoError(t, revert(context.Background()))
			assert.Equal(t, tc.there, len(porterNamespaces(t, svc, "tenant-a")) == 1)
			assert.ElementsMatch(t, tc.left, slices.Collect(maps.Keys(st.vectors[key])))
			assert.NotContains(t, svc.(*vectorService).hnswIndexes, key, "the index still holds the vectors taken back")
		})
	}

	svc, porter, st := newPorterVectorService(t)
	revert, err := porter.ImportTenantVectors(context.Background(), "tenant-a", vectorPartJSON(t, partNamespace("docs", 1)))
	require.NoError(t, err)
	require.NoError(t, svc.(io.Closer).Close())
	requireErrorAs[*VectorServiceClosedError](t, revert(context.Background()))
	assert.Len(t, st.namespaces, 1, "a closed service wrote its store")
}

// The two spellings of the system tenant are one owner, and an owner left out
// is never another tenant's.
func TestVectorService_TenantOwns(t *testing.T) {
	assert.True(t, tenantOwns(tenantid.System, ""))
	assert.True(t, tenantOwns("", tenantid.System))
	assert.True(t, tenantOwns("tenant-a", "tenant-a"))
	assert.False(t, tenantOwns("tenant-a", ""))
	assert.False(t, tenantOwns("tenant-a", tenantid.System))
	assert.False(t, tenantOwns("tenant-a", "tenant-b"))
}

// A revert takes a stored vector for the import's own only when every field is
// the one imported.
func TestVectorService_RevertKeepsVectorThatDiffersInOneField(t *testing.T) {
	key := scopedNamespace("tenant-a", "docs")
	for name, tc := range map[string]struct {
		change func(vec *vector.VectorValue)
		stays  bool
	}{
		"none":       {change: func(*vector.VectorValue) {}},
		"embedding":  {change: func(vec *vector.VectorValue) { vec.Embedding = []float32{9} }, stays: true},
		"metadata":   {change: func(vec *vector.VectorValue) { vec.Metadata = map[string]string{"k": "v"} }, stays: true},
		"version":    {change: func(vec *vector.VectorValue) { vec.Version++ }, stays: true},
		"created at": {change: func(vec *vector.VectorValue) { vec.CreatedAt++ }, stays: true},
		"updated at": {change: func(vec *vector.VectorValue) { vec.UpdatedAt++ }, stays: true},
	} {
		t.Run(name, func(t *testing.T) {
			_, porter, st := newPorterVectorService(t)
			revert, err := porter.ImportTenantVectors(context.Background(), "tenant-a", vectorPartJSON(t, partNamespace("docs", 1)))
			require.NoError(t, err)
			written := *st.vectors[key][1]
			tc.change(&written)
			st.vectors[key][1] = &written
			require.NoError(t, revert(context.Background()))
			assert.Equal(t, tc.stays, st.vectors[key][1] != nil)
		})
	}
}

// undeletableVectors is a store that deletes no vector.
type undeletableVectors struct {
	*mockVectorStorage
	err error
}

func (s undeletableVectors) BatchDeleteVectors(context.Context, string, []uint64) error { return s.err }

// A revert that cannot take a vector out says so, names the namespace, and
// still takes out what it can.
func TestVectorService_RevertReportsWhatItLeaves(t *testing.T) {
	st := undeletableVectors{newMockVectorStorage(), errors.New("injected store fault")}
	svc, err := NewVectorService(st, newMockLogger())
	require.NoError(t, err)
	revert, err := svc.(TenantVectorPorter).ImportTenantVectors(context.Background(), "tenant-a", vectorPartJSON(t, partNamespace("docs", 1), partNamespace("empty")))
	require.NoError(t, err)
	err = revert(context.Background())
	require.ErrorIs(t, err, st.err)
	require.ErrorContains(t, err, `vector namespace "docs"`)
	assert.Equal(t, []string{"docs"}, porterNamespaces(t, svc, "tenant-a"))
}

// An export reads, and an import writes, with every request kept out. A part
// carries no count of the store it came from, names its tenant once it is
// stored, goes in by bounded batches, and is ordered by name and ID.
func TestVectorService_TenantVectorPartIsOnePoint(t *testing.T) {
	const vectors = vectorUnitBatch + 5
	keptOut := func(svc VectorService) {
		if mu := &svc.(*vectorService).mu; mu.TryRLock() {
			mu.RUnlock()
			t.Error("a request can reach the store inside an export or import")
		}
	}
	from, fromPorter, fromStore := newPorterVectorService(t)
	names := []string{"a", "b", "c", "d", "e", "f"}
	for _, name := range names {
		seedNamespace(fromStore, vector.NamespaceInfo{
			Name: scopedNamespace("tenant-a", name), Dimension: 1, DistanceMetric: "L2", IndexType: "HNSW", StorageBytes: 9,
		}, partNamespace("", 1, 2, 3, 4, 5, 6, 7, 8).Vectors...)
	}
	for id := uint64(9); id <= vectors; id++ {
		key := scopedNamespace("tenant-a", "a")
		fromStore.vectors[key][id] = &vector.VectorValue{ID: id, Embedding: []float32{1}}
	}
	fromStore.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		keptOut(from)
		var out []vector.NamespaceInfo
		for _, name := range names {
			out = append([]vector.NamespaceInfo{*fromStore.namespaces[scopedNamespace("tenant-a", name)].info}, out...)
			out[0].VectorCount = 7
		}
		return out, nil
	}
	part, err := fromPorter.ExportTenantVectors(context.Background(), "tenant-a")
	require.NoError(t, err)
	var nss []vectorUnitNamespace
	require.NoError(t, json.Unmarshal(part, &nss))
	require.Len(t, nss, len(names))
	for i, ns := range nss {
		assert.Equal(t, names[i], ns.Info.Name)
		assert.Zero(t, ns.Info.VectorCount)
		assert.Zero(t, ns.Info.StorageBytes)
		assert.True(t, slices.IsSortedFunc(ns.Vectors, func(a, b *vector.VectorValue) int { return cmp.Compare(a.ID, b.ID) }))
		nss[i].Info.VectorCount, nss[i].Info.StorageBytes = 7, 9
	}

	to, toPorter, toStore := newPorterVectorService(t)
	var create func(ctx context.Context, info *vector.NamespaceInfo) error
	create = func(ctx context.Context, info *vector.NamespaceInfo) error {
		keptOut(to)
		assert.Equal(t, "tenant-a", info.TenantID)
		assert.Zero(t, info.VectorCount)
		assert.Zero(t, info.StorageBytes)
		toStore.createNamespaceFn = nil
		defer func() { toStore.createNamespaceFn = create }()
		return toStore.CreateNamespace(ctx, info)
	}
	toStore.createNamespaceFn = create
	var batches []int
	var upsert func(ctx context.Context, ns string, vecs []*vector.VectorValue) error
	upsert = func(ctx context.Context, ns string, vecs []*vector.VectorValue) error {
		batches = append(batches, len(vecs))
		toStore.batchUpsertVectorsFn = nil
		defer func() { toStore.batchUpsertVectorsFn = upsert }()
		return toStore.BatchUpsertVectors(ctx, ns, vecs)
	}
	toStore.batchUpsertVectorsFn = upsert
	// The mock knows no pages, and an index build walks a store by pages.
	toStore.scanNamespaceFn = func(context.Context, string, *vector.ScanOptions) ([]*vector.VectorValue, error) { return nil, nil }
	_, err = toPorter.ImportTenantVectors(context.Background(), "tenant-a", vectorPartJSON(t, nss...))
	require.NoError(t, err)
	assert.Equal(t, []int{vectorUnitBatch, 5, 8, 8, 8, 8, 8}, batches)
}

// An index left by a namespace that is gone does not answer for the one
// imported under its name.
func TestVectorService_ImportTenantVectorsDropsStaleIndex(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "tenant-a")
	svc, porter, st := newPorterVectorService(t)
	_, err := porter.ImportTenantVectors(ctx, "tenant-a", vectorPartJSON(t, partNamespace("docs", 1)))
	require.NoError(t, err)
	require.NoError(t, st.DeleteNamespace(ctx, scopedNamespace("tenant-a", "docs")))
	_, err = porter.ImportTenantVectors(ctx, "tenant-a", vectorPartJSON(t, partNamespace("docs", 42)))
	require.NoError(t, err)
	found, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{1}, K: 5})
	require.NoError(t, err)
	require.Len(t, found.Results, 1)
	assert.Equal(t, uint64(42), found.Results[0].ID)
}

// An import and its revert count as the creates and deletes they are, and the
// tenant's vector total follows them.
func TestVectorService_TenantVectorPartMetrics(t *testing.T) {
	reg := isolatedRegistry(t)
	ctx := tenant.WithTenantID(context.Background(), "tenant-a")
	svc, porter, _ := newPorterVectorService(t)
	want := func(created, deleted, total float64) {
		t.Helper()
		assert.Equal(t, created, gatherGaugeVec(t, reg, "qrdb_vector_namespaces_created_total").GetMetric()[0].GetCounter().GetValue())
		assert.Equal(t, deleted, gatherGaugeVec(t, reg, "qrdb_vector_namespaces_deleted_total").GetMetric()[0].GetCounter().GetValue())
		got := 0.0
		for _, m := range gatherGaugeVec(t, reg, "qrdb_vector_vector_count").GetMetric() {
			assert.Equal(t, "tenant-a", labelValue(m, "tenant"))
			got += m.GetGauge().GetValue()
		}
		assert.Equal(t, total, got)
	}
	revert, err := porter.ImportTenantVectors(ctx, "tenant-a", vectorPartJSON(t, partNamespace("docs", 1, 2), partNamespace("notes", 3)))
	require.NoError(t, err)
	want(2, 0, 3)
	_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 9, Vector: []float32{9}})
	require.NoError(t, err)
	require.NoError(t, revert(ctx))
	want(2, 1, 1)
}

// An import over the store a node runs on brings back every field, serves a
// search from the imported vectors, writes in bounded batches, and is taken
// back with its metadata index.
func TestVectorService_TenantVectorPartOverPebble(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "tenant-a")
	open := func() (*vectorService, *vector.PebbleVectorStorage) {
		cfg := vector.DefaultConfig(t.TempDir())
		cfg.CacheSize, cfg.MemTableSize = 1<<20, 1<<20
		st, err := vector.NewPebbleVectorStorage(cfg, newMockLogger())
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, st.Close()) })
		svc, err := NewVectorService(st, newMockLogger())
		require.NoError(t, err)
		return svc.(*vectorService), st
	}
	ns := partNamespace("docs")
	ns.Info.TenantID, ns.Info.OwnerUserID = "tenant-a", "owner"
	ns.Info.Labels, ns.Info.Metadata = map[string]string{"l": "1"}, map[string]string{"m": "2"}
	for id := range uint64(vectorUnitBatch + 1) {
		ns.Vectors = append(ns.Vectors, &vector.VectorValue{
			ID: id + 1, Embedding: []float32{float32(id + 1)}, Metadata: map[string]string{"kind": "old"}, Version: 3, CreatedAt: 7, UpdatedAt: 8,
		})
	}
	part := vectorPartJSON(t, ns)

	svc, st := open()
	revert, err := svc.ImportTenantVectors(context.Background(), "tenant-a", part)
	require.NoError(t, err)
	again, err := svc.ExportTenantVectors(context.Background(), "tenant-a")
	require.NoError(t, err)
	assert.JSONEq(t, string(part), string(again))
	found, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{42}, K: 1})
	require.NoError(t, err)
	require.Len(t, found.Results, 1)
	assert.Equal(t, uint64(42), found.Results[0].ID)

	require.NoError(t, revert(context.Background()))
	left, err := st.ListNamespaces(ctx)
	require.NoError(t, err)
	assert.Empty(t, left)
	porterCreate(t, svc, "tenant-a", "docs", 1)
	stale, err := st.ScanByMetadata(ctx, scopedNamespace("tenant-a", "docs"), "kind", "old", nil)
	require.NoError(t, err)
	assert.Empty(t, stale, "the metadata index still names vectors taken back")
}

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
