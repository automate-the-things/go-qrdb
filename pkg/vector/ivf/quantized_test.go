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

package ivf

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"
)

const quantizedTestDims = 8

// quantizedConfig is a small quantized configuration with a fixed seed.
func quantizedConfig(metric DistanceMetric) *Config {
	cfg := DefaultConfig(quantizedTestDims)
	cfg.NumCentroids = 4
	cfg.DefaultNProbe = 4
	cfg.DistanceMetric = metric
	cfg.UseQuantization = true
	cfg.NumSubvectors = 4
	cfg.NumBits = 4
	cfg.Seed = 7
	return cfg
}

// quantizedVectors returns n vectors, the same ones on every run.
func quantizedVectors(n int) [][]float32 {
	rng := rand.New(rand.NewPCG(1, 2))
	vectors := make([][]float32, n)
	for i := range vectors {
		vectors[i] = make([]float32, quantizedTestDims)
		for d := range vectors[i] {
			vectors[i][d] = float32(rng.NormFloat64()) + float32(i%4)*3
		}
	}
	return vectors
}

// quantizedIndex returns a trained index over vectors, with IDs v000, v001...
func quantizedIndex(t *testing.T, cfg *Config, vectors [][]float32) Index {
	t.Helper()
	index, err := NewIndex(cfg)
	if err != nil {
		t.Fatalf("NewIndex: %v", err)
	}
	if err := index.Train(vectors); err != nil {
		t.Fatalf("Train: %v", err)
	}
	for i, vector := range vectors {
		if err := index.Add(quantizedID(i), vector, map[string]interface{}{"n": float64(i)}); err != nil {
			t.Fatalf("Add %d: %v", i, err)
		}
	}
	return index
}

func quantizedID(i int) string { return fmt.Sprintf("v%03d", i) }

func TestQuantizedIndex_SearchEveryMetric(t *testing.T) {
	vectors := quantizedVectors(200)
	for _, metric := range []DistanceMetric{L2Distance, CosineDistance, DotProductDistance, ManhattanDistance} {
		t.Run(metric.String(), func(t *testing.T) {
			index := quantizedIndex(t, quantizedConfig(metric), vectors)
			distance := GetDistanceFunc(metric)
			found := 0
			for q := 0; q < 20; q++ {
				query := vectors[q*7]
				best := 0
				for i := range vectors {
					if distance(query, vectors[i]) < distance(query, vectors[best]) {
						best = i
					}
				}
				results, err := index.Search(query, 40, 4)
				if err != nil {
					t.Fatalf("Search: %v", err)
				}
				if len(results) != 40 {
					t.Fatalf("got %d results, want 40", len(results))
				}
				for i, result := range results {
					if i > 0 && result.Distance < results[i-1].Distance {
						t.Fatalf("result %d is out of order", i)
					}
					if result.ID == quantizedID(best) {
						found++
						if result.Metadata["n"] != float64(best) {
							t.Errorf("metadata of %s = %v", result.ID, result.Metadata)
						}
					}
				}
			}
			if found < 19 {
				t.Errorf("the nearest vector was among 40 candidates in %d of 20 searches, want 19 or more", found)
			}
		})
	}
}

func TestQuantizedIndex_SearchReadsNProbeLists(t *testing.T) {
	vectors := quantizedVectors(60)
	index := quantizedIndex(t, quantizedConfig(L2Distance), vectors).(*ivfIndex)
	order := FindNearestCentroids(vectors[0], index.centroids, 4, index.distanceFunc)
	inLists := 0
	for nprobe := 1; nprobe <= 4; nprobe++ {
		inLists += len(index.quantized.lists[order[nprobe-1]].IDs)
		results, err := index.Search(vectors[0], 60, nprobe)
		if err != nil {
			t.Fatalf("Search: %v", err)
		}
		if len(results) != inLists {
			t.Errorf("nprobe=%d: got %d results, want the %d vectors of the nearest lists", nprobe, len(results), inLists)
		}
	}
	if inLists != 60 {
		t.Errorf("the lists hold %d vectors, want 60", inLists)
	}
}

func TestQuantizedIndex_AddRemoveSize(t *testing.T) {
	vectors := quantizedVectors(60)
	index := quantizedIndex(t, quantizedConfig(L2Distance), vectors)
	if index.Size() != 60 {
		t.Fatalf("Size = %d, want 60", index.Size())
	}
	if err := index.Add(quantizedID(3), vectors[3], nil); err == nil {
		t.Error("a second Add of an ID was accepted")
	}
	for i := 0; i < 60; i += 2 {
		if err := index.Remove(quantizedID(i)); err != nil {
			t.Fatalf("Remove %d: %v", i, err)
		}
	}
	if err := index.Remove(quantizedID(0)); err == nil {
		t.Error("a second Remove of an ID was accepted")
	}
	results, err := index.Search(vectors[1], 60, 4)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(results) != 30 || index.Size() != 30 {
		t.Fatalf("got %d results, size %d, want 30 of each", len(results), index.Size())
	}
	for _, result := range results {
		var n int
		if _, err := fmt.Sscanf(result.ID, "v%d", &n); err != nil || n%2 == 0 {
			t.Errorf("removed vector %s was returned", result.ID)
		}
		if result.Metadata["n"] != float64(n) {
			t.Errorf("metadata of %s = %v", result.ID, result.Metadata)
		}
	}
}

func TestQuantizedIndex_MarshalRoundTrip(t *testing.T) {
	vectors := quantizedVectors(80)
	for _, metric := range []DistanceMetric{L2Distance, CosineDistance} {
		index := quantizedIndex(t, quantizedConfig(metric), vectors)
		data, err := index.Marshal()
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		restored, err := NewIndex(DefaultConfig(quantizedTestDims))
		if err != nil {
			t.Fatalf("NewIndex: %v", err)
		}
		if err := restored.Unmarshal(data); err != nil {
			t.Fatalf("Unmarshal: %v", err)
		}
		if got, want := restored.(*ivfIndex).Stats(), index.(*ivfIndex).Stats(); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: restored index reports %v, want %v", metric, got, want)
		}
		want, err := index.Search(vectors[5], 10, 2)
		if err != nil {
			t.Fatalf("Search: %v", err)
		}
		got, err := restored.Search(vectors[5], 10, 2)
		if err != nil {
			t.Fatalf("Search restored: %v", err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: restored index answers %v, want %v", metric, got, want)
		}
		if err := restored.Add("new", vectors[5], nil); err != nil {
			t.Errorf("Add to the restored index: %v", err)
		}
		if restored.Size() != 81 {
			t.Errorf("restored Size = %d, want 81", restored.Size())
		}
	}
}

func TestQuantizedIndex_SeededTrainingRepeats(t *testing.T) {
	vectors := quantizedVectors(80)
	cfg := quantizedConfig(CosineDistance)
	first, err := quantizedIndex(t, cfg, vectors).Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	second, err := quantizedIndex(t, cfg, vectors).Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Error("the same seed and vectors gave two different indexes")
	}
}

func TestQuantizedIndex_StatsReportBytes(t *testing.T) {
	vectors := quantizedVectors(80)
	stats := quantizedIndex(t, quantizedConfig(L2Distance), vectors).(*ivfIndex).Stats()
	// 80 entries of 88+4 bytes, 16 codes of 8 floats, 4 centroids of 8 floats.
	if want := 80*92 + 16*8*4 + 4*8*4; stats["index_bytes"] != want {
		t.Errorf("index_bytes = %v, want %d", stats["index_bytes"], want)
	}
	if stats["total_vectors"] != 80 {
		t.Errorf("total_vectors = %v, want 80", stats["total_vectors"])
	}
	plain := quantizedConfig(L2Distance)
	plain.UseQuantization = false
	if _, reported := quantizedIndex(t, plain, vectors).(*ivfIndex).Stats()["index_bytes"]; reported {
		t.Error("an index that is not quantized reports index_bytes")
	}
}

func TestQuantizedIndex_UnseededTrains(t *testing.T) {
	cfg := quantizedConfig(L2Distance)
	cfg.Seed = 0
	vectors := quantizedVectors(80)
	if index := quantizedIndex(t, cfg, vectors); !index.IsTrained() {
		t.Error("the index is not trained")
	}
}

func TestQuantizedIndex_TooFewVectorsForCodebooks(t *testing.T) {
	index, err := NewIndex(quantizedConfig(L2Distance))
	if err != nil {
		t.Fatalf("NewIndex: %v", err)
	}
	// Enough for 4 lists, too few for 16 codes.
	if err := index.Train(quantizedVectors(8)); err == nil {
		t.Fatal("Train with fewer vectors than codes was accepted")
	}
	if index.IsTrained() {
		t.Error("a refused Train left the index trained")
	}
}

func TestQuantizedIndex_UnmarshalRefusesBadShape(t *testing.T) {
	data, err := quantizedIndex(t, quantizedConfig(L2Distance), quantizedVectors(40)).Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	cases := map[string]func(p *ivfPersisted){
		"no codebooks":    func(p *ivfPersisted) { p.Quantizer = nil },
		"list count":      func(p *ivfPersisted) { p.QuantizedLists = p.QuantizedLists[1:] },
		"dimensions":      func(p *ivfPersisted) { p.Config.Dimensions = 16 },
		"truncated codes": func(p *ivfPersisted) { p.QuantizedLists[0].IDs = append(p.QuantizedLists[0].IDs, "extra") },
		"code out of range": func(p *ivfPersisted) {
			p.QuantizedLists[0] = pqList{IDs: []string{"x"}, Codes: []byte{0, 0, 0, 200}}
		},
	}
	for name, spoil := range cases {
		t.Run(name, func(t *testing.T) {
			var persisted ivfPersisted
			if err := json.Unmarshal(data, &persisted); err != nil {
				t.Fatalf("read the saved index: %v", err)
			}
			spoil(&persisted)
			spoiled, err := json.Marshal(persisted)
			if err != nil {
				t.Fatalf("write the spoiled index: %v", err)
			}
			index, err := NewIndex(DefaultConfig(quantizedTestDims))
			if err != nil {
				t.Fatalf("NewIndex: %v", err)
			}
			if err := index.Unmarshal(spoiled); err == nil {
				t.Error("the spoiled index was accepted")
			}
			if index.IsTrained() {
				t.Error("a refused Unmarshal changed the index")
			}
		})
	}
}

// TestQuantizedLists_WrongDimensionRefused proves the lists hand on what the
// quantizer refuses, and hold nothing of a refused vector.
func TestQuantizedLists_WrongDimensionRefused(t *testing.T) {
	quantizer, err := trainQuantizer(quantizedConfig(L2Distance), quantizedVectors(40))
	if err != nil {
		t.Fatalf("trainQuantizer: %v", err)
	}
	lists := newQuantizedLists(quantizer, 1)
	if err := lists.add("short", []float32{1}, 0, nil); err == nil {
		t.Error("a vector of the wrong dimension was added")
	}
	if len(lists.listOf) != 0 || len(lists.lists[0].IDs) != 0 {
		t.Error("a refused vector is held")
	}
	if _, err := lists.search([]float32{1}, []int{0}, 1, L2Distance); err == nil {
		t.Error("a query of the wrong dimension was answered")
	}
	bad := quantizedConfig(L2Distance)
	bad.NumSubvectors = 3
	if _, err := trainQuantizer(bad, quantizedVectors(40)); err == nil {
		t.Error("subvectors that do not divide the dimension were accepted")
	}
}

func TestQuantizedIndex_CosineZeroVector(t *testing.T) {
	vectors := quantizedVectors(40)
	index := quantizedIndex(t, quantizedConfig(CosineDistance), vectors)
	if err := index.Add("zero", make([]float32, quantizedTestDims), nil); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if results, err := index.Search(vectors[0], 41, 4); err != nil || len(results) != 41 {
		t.Errorf("Search = %d results, %v; want 41", len(results), err)
	}
}
