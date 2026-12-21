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

//go:build qrdb_vector

package service

import (
	"context"
	"encoding/json"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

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
