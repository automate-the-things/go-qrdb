//go:build qrdb_vector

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

package vector

import (
	"bytes"
	"errors"
	"math"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api"
)

const ivfpqTestDims = 8

// ivfpqParams trains at 16 vectors: 4 lists, 16 codes.
func ivfpqParams() map[string]string {
	return map[string]string{"num_centroids": "4", "default_nprobe": "4", "num_subvectors": "4", "num_bits": "4"}
}

func ivfpqRecord(metric DistanceMetric, params map[string]string) NamespaceRecord {
	return NamespaceRecord{Dimension: ivfpqTestDims, DistanceMetric: metric, IndexType: IndexIVFPQ, IndexParams: params}
}

// ivfpqVectors returns n vectors by ID from 1, the same on every run.
func ivfpqVectors(n int) map[uint64][]float32 {
	rng := rand.New(rand.NewPCG(5, 6))
	vectors := make(map[uint64][]float32, n)
	for id := uint64(1); id <= uint64(n); id++ {
		vector := make([]float32, ivfpqTestDims)
		for d := range vector {
			vector[d] = float32(rng.NormFloat64()) + float32(id%4)
		}
		vectors[id] = vector
	}
	return vectors
}

func readFrom(vectors map[uint64][]float32) func(uint64) ([]float32, error) {
	return func(id uint64) ([]float32, error) { return vectors[id], nil }
}

// ivfpqIndex returns the live index of rec holding vectors.
func ivfpqIndex(t *testing.T, rec NamespaceRecord, vectors map[uint64][]float32) *ivfPQLiveIndex {
	t.Helper()
	live, err := NewLiveIndex("ns", rec)
	if err != nil {
		t.Fatalf("NewLiveIndex: %v", err)
	}
	for id := uint64(1); id <= uint64(len(vectors)); id++ {
		if err := live.Upsert(id, vectors[id]); err != nil {
			t.Fatalf("Upsert %d: %v", id, err)
		}
	}
	index, ok := live.(*ivfPQLiveIndex)
	if !ok {
		t.Fatalf("NewLiveIndex returned %T, want *ivfPQLiveIndex", live)
	}
	return index
}

func TestIVFPQLiveIndex_Defaults(t *testing.T) {
	index := ivfpqIndex(t, ivfpqRecord(DistanceCosine, nil), nil)
	cfg := index.cfg
	if cfg.NumCentroids != 256 || cfg.DefaultNProbe != 10 || cfg.NumSubvectors != 8 || cfg.NumBits != 8 || !cfg.UseQuantization {
		t.Errorf("default configuration = %+v", cfg)
	}
	if index.trainAt != 256 {
		t.Errorf("trains at %d vectors, want 256", index.trainAt)
	}
}

func TestIVFPQLiveIndex_ParamsApplied(t *testing.T) {
	index := ivfpqIndex(t, ivfpqRecord(DistanceCosine, map[string]string{
		"num_centroids": "300", "default_nprobe": "20", "num_subvectors": "2", "num_bits": "5",
	}), nil)
	cfg := index.cfg
	if cfg.NumCentroids != 300 || cfg.DefaultNProbe != 20 || cfg.NumSubvectors != 2 || cfg.NumBits != 5 {
		t.Errorf("configuration = %+v", cfg)
	}
	if index.trainAt != 300 {
		t.Errorf("trains at %d vectors, want 300", index.trainAt)
	}
	// The default of 10 probes gives way to a smaller list count.
	clamped := ivfpqIndex(t, ivfpqRecord(DistanceCosine, map[string]string{"num_centroids": "4", "num_bits": "3"}), nil)
	if clamped.cfg.DefaultNProbe != 4 || clamped.trainAt != 8 {
		t.Errorf("probes %d, trains at %d; want 4 and 8", clamped.cfg.DefaultNProbe, clamped.trainAt)
	}
}

func TestIVFPQLiveIndex_RefusesParamNamingTheKey(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{"num_centroids", "0"},
		{"num_centroids", "-3"},
		{"num_centroids", "65537"},
		{"num_centroids", "many"},
		{"num_centroids", "2.5"},
		{"default_nprobe", "0"},
		{"default_nprobe", "257"},
		{"num_subvectors", "0"},
		{"num_subvectors", "3"},
		{"num_subvectors", "16"},
		{"num_bits", "0"},
		{"num_bits", "9"},
		{"num_bits", ""},
	} {
		index, err := NewLiveIndex("ns", ivfpqRecord(DistanceCosine, map[string]string{tc.key: tc.value}))
		var refused *api.IVFConfigValidationError
		if !errors.As(err, &refused) {
			t.Errorf("%s=%q: %T, %v; want *api.IVFConfigValidationError", tc.key, tc.value, index, err)
			continue
		}
		if !strings.Contains(refused.Message, tc.key) {
			t.Errorf("%s=%q: refusal %q does not name the key", tc.key, tc.value, refused.Message)
		}
	}
}

func TestIVFPQLiveIndex_NotReadyUntilTrained(t *testing.T) {
	vectors := ivfpqVectors(16)
	index := ivfpqIndex(t, ivfpqRecord(DistanceEuclidean, ivfpqParams()), nil)
	for id := uint64(1); id < 16; id++ {
		if err := index.Upsert(id, vectors[id]); err != nil {
			t.Fatalf("Upsert %d: %v", id, err)
		}
	}
	if _, err := index.SearchExact(vectors[1], 1, readFrom(vectors)); !errors.Is(err, ErrIndexNotReady) {
		t.Fatalf("SearchExact with 15 vectors = %v, want ErrIndexNotReady", err)
	}
	if got, want := index.IndexBytes(), int64(15*(88+ivfpqTestDims*4)); got != want {
		t.Errorf("IndexBytes before training = %d, want %d", got, want)
	}
	if err := index.Upsert(16, vectors[16]); err != nil {
		t.Fatalf("Upsert 16: %v", err)
	}
	if hits, err := index.SearchExact(vectors[1], 1, readFrom(vectors)); err != nil || len(hits) != 1 || hits[0].ID != 1 {
		t.Fatalf("SearchExact with 16 vectors = %v, %v; want ID 1", hits, err)
	}
	// 16 entries of 88+4 bytes, 16 codes and 4 centroids of 8 floats.
	if got, want := index.IndexBytes(), int64(16*92+16*32+4*32); got != want {
		t.Errorf("IndexBytes = %d, want %d", got, want)
	}
}

// TestIVFPQLiveIndex_SearchExactMatchesFlat proves that a search which takes
// every vector as a candidate answers what a flat index answers, distances
// included, on every metric.
// A caller that refills one buffer for every upsert gets the index it would get
// with a slice of its own for each vector.
func TestIVFPQLiveIndex_UpsertKeepsNoCallerSlice(t *testing.T) {
	vectors := ivfpqVectors(40)
	rec := ivfpqRecord(DistanceEuclidean, ivfpqParams())
	want, err := ivfpqIndex(t, rec, vectors).Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	reused, err := NewLiveIndex("ns", rec)
	if err != nil {
		t.Fatalf("NewLiveIndex: %v", err)
	}
	buffer := make([]float32, ivfpqTestDims)
	for id := uint64(1); id <= uint64(len(vectors)); id++ {
		copy(buffer, vectors[id])
		if err := reused.Upsert(id, buffer); err != nil {
			t.Fatalf("Upsert %d: %v", id, err)
		}
	}
	got, err := reused.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Error("an index filled from one reused buffer differs from one filled from separate slices")
	}
}

func TestIVFPQLiveIndex_SearchExactMatchesFlat(t *testing.T) {
	vectors := ivfpqVectors(90)
	for _, metric := range []DistanceMetric{DistanceCosine, DistanceEuclidean, DistanceDotProduct, DistanceManhattan} {
		index := ivfpqIndex(t, ivfpqRecord(metric, ivfpqParams()), vectors)
		flat, err := NewLiveIndex("ns", NamespaceRecord{Dimension: ivfpqTestDims, DistanceMetric: metric, IndexType: IndexFlat})
		if err != nil {
			t.Fatalf("NewLiveIndex: %v", err)
		}
		for id, vector := range vectors {
			if err := flat.Upsert(id, vector); err != nil {
				t.Fatalf("Upsert: %v", err)
			}
		}
		for id := uint64(1); id <= 10; id++ {
			want, err := flat.Search(vectors[id], 10)
			if err != nil {
				t.Fatalf("flat Search: %v", err)
			}
			got, err := index.SearchExact(vectors[id], 10, readFrom(vectors))
			if err != nil {
				t.Fatalf("SearchExact: %v", err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("metric %d, query %d: %v, want %v", metric, id, got, want)
			}
		}
	}
}

// A search ranks the vectors of default_nprobe lists, and looks at further
// lists only while it has fewer than k results.
func TestIVFPQLiveIndex_SearchExactWidensOnlyWhenShort(t *testing.T) {
	vectors := ivfpqVectors(120)
	params := ivfpqParams()
	params["default_nprobe"] = "1"
	index := ivfpqIndex(t, ivfpqRecord(DistanceEuclidean, params), vectors)
	_, inFirstList, _, err := index.searchLists(vectors[1], len(vectors), 1)
	if err != nil {
		t.Fatalf("searchLists: %v", err)
	}
	if inFirstList == 0 || inFirstList >= ivfpqMinRerank {
		t.Fatalf("the nearest list holds %d vectors, want 1 to %d for this test", inFirstList, ivfpqMinRerank-1)
	}
	read := 0
	counted := func(id uint64) ([]float32, error) {
		read++
		return vectors[id], nil
	}
	if hits, err := index.SearchExact(vectors[1], 1, counted); err != nil || len(hits) != 1 || hits[0].ID != 1 {
		t.Errorf("SearchExact = %v, %v; want vector 1", hits, err)
	}
	if read != inFirstList {
		t.Errorf("a search for one result ranked %d vectors, want the %d of one list", read, inFirstList)
	}
	for _, k := range []int{inFirstList + 1, len(vectors), math.MaxInt} {
		if hits, err := index.SearchExact(vectors[1], k, readFrom(vectors)); err != nil || len(hits) != min(k, len(vectors)) {
			t.Errorf("k=%d: %d hits, %v", k, len(hits), err)
		}
	}
}

func TestIVFPQLiveIndex_SearchExactSkipsMissingVectors(t *testing.T) {
	vectors := ivfpqVectors(300)
	index := ivfpqIndex(t, ivfpqRecord(DistanceEuclidean, ivfpqParams()), vectors)
	stored := make(map[uint64][]float32)
	for id := uint64(290); id <= 300; id++ {
		stored[id] = vectors[id]
	}
	hits, err := index.SearchExact(vectors[1], 10, readFrom(stored))
	if err != nil {
		t.Fatalf("SearchExact: %v", err)
	}
	if len(hits) != 10 {
		t.Fatalf("got %d hits of 11 stored vectors, want 10", len(hits))
	}
	for i, hit := range hits {
		if stored[hit.ID] == nil {
			t.Errorf("hit %d is vector %d, which is not stored", i, hit.ID)
		}
		if i > 0 && hit.Distance < hits[i-1].Distance {
			t.Errorf("hit %d is out of order", i)
		}
	}
}

func TestIVFPQLiveIndex_SearchExactEdges(t *testing.T) {
	vectors := ivfpqVectors(20)
	vectors[20] = vectors[19]
	index := ivfpqIndex(t, ivfpqRecord(DistanceEuclidean, ivfpqParams()), vectors)

	if hits, err := index.SearchExact(vectors[1], 0, readFrom(vectors)); err != nil || len(hits) != 0 {
		t.Errorf("k=0: %v, %v; want no hits", hits, err)
	}
	for _, k := range []int{len(vectors) + 1, 1 << 57, math.MaxInt} {
		if hits, err := index.SearchExact(vectors[1], k, readFrom(vectors)); err != nil || len(hits) != len(vectors) {
			t.Errorf("k=%d: %d hits, %v; want all %d vectors", k, len(hits), err, len(vectors))
		}
	}
	hits, err := index.SearchExact(vectors[19], 2, readFrom(vectors))
	if err != nil || len(hits) != 2 || hits[0].ID != 19 || hits[1].ID != 20 {
		t.Errorf("two equal vectors: %v, %v; want 19 before 20", hits, err)
	}
	failed := errors.New("read failed")
	if _, err := index.SearchExact(vectors[1], 1, func(uint64) ([]float32, error) { return nil, failed }); !errors.Is(err, failed) {
		t.Errorf("a failed read = %v, want it returned", err)
	}
}

func TestIVFPQLiveIndex_MarshalRoundTrip(t *testing.T) {
	vectors := ivfpqVectors(60)
	rec := ivfpqRecord(DistanceCosine, ivfpqParams())
	index := ivfpqIndex(t, rec, vectors)
	if err := index.Delete(3); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	data, err := index.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	restored := ivfpqIndex(t, rec, nil)
	if err := restored.Unmarshal(data); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if restored.Count() != 59 || restored.IndexBytes() != index.IndexBytes() {
		t.Errorf("restored: %d vectors in %d bytes, want 59 in %d", restored.Count(), restored.IndexBytes(), index.IndexBytes())
	}
	want, err := index.Search(vectors[1], 5)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if got, err := restored.Search(vectors[1], 5); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("restored Search = %v, %v; want %v", got, err, want)
	}
}

// TestIVFPQLiveIndex_ReplicasAgree proves two replicas that take the same
// vectors build the same index, which HNSW and IVF_FLAT promise too.
func TestIVFPQLiveIndex_ReplicasAgree(t *testing.T) {
	vectors := ivfpqVectors(60)
	rec := ivfpqRecord(DistanceDotProduct, ivfpqParams())
	first, err := ivfpqIndex(t, rec, vectors).Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	second, err := ivfpqIndex(t, rec, vectors).Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Error("two replicas built different indexes from the same vectors")
	}
}

// TestIVFPQLiveIndex_SmallerThanIVFFlat pins the reason for the type: past a
// few thousand vectors the codes take less than the vectors they stand for.
func TestIVFPQLiveIndex_SmallerThanIVFFlat(t *testing.T) {
	const n = 1000
	index := ivfpqIndex(t, ivfpqRecord(DistanceEuclidean, ivfpqParams()), ivfpqVectors(n))
	if whole := int64(n * (88 + ivfpqTestDims*4)); index.IndexBytes() >= whole {
		t.Errorf("IndexBytes = %d, want less than the %d of whole vectors", index.IndexBytes(), whole)
	}
}
