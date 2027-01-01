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

package quantization

import (
	"bytes"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"testing"
)

// persistVectors returns n vectors of 8 components, the same on every run.
func persistVectors(n int) [][]float32 {
	rng := rand.New(rand.NewPCG(3, 4))
	vectors := make([][]float32, n)
	for i := range vectors {
		vectors[i] = make([]float32, 8)
		for d := range vectors[i] {
			vectors[i][d] = float32(rng.NormFloat64())
		}
	}
	return vectors
}

// persistQuantizer returns a quantizer trained on vectors with seed.
func persistQuantizer(t *testing.T, vectors [][]float32, seed uint64) *PQQuantizer {
	t.Helper()
	pq, err := NewPQQuantizer(8, 4, 3)
	if err != nil {
		t.Fatalf("NewPQQuantizer: %v", err)
	}
	if err := pq.TrainSeeded(vectors, seed); err != nil {
		t.Fatalf("TrainSeeded: %v", err)
	}
	return pq
}

func TestPQ_TrainSeededRepeats(t *testing.T) {
	vectors := persistVectors(100)
	saved := make([][]byte, 3)
	for i, seed := range []uint64{11, 11, 12} {
		data, err := json.Marshal(persistQuantizer(t, vectors, seed))
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		saved[i] = data
	}
	if !bytes.Equal(saved[0], saved[1]) {
		t.Error("one seed gave two sets of codebooks")
	}
	if bytes.Equal(saved[0], saved[2]) {
		t.Error("two seeds gave one set of codebooks")
	}
}

func TestPQ_JSONRoundTrip(t *testing.T) {
	vectors := persistVectors(100)
	pq := persistQuantizer(t, vectors, 11)
	data, err := json.Marshal(pq)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var restored PQQuantizer
	if err := json.Unmarshal(data, &restored); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if !restored.IsTrained() || restored.Dimensions() != 8 || restored.M() != 4 || restored.NCentroids() != 8 {
		t.Fatalf("restored quantizer: trained=%v dimensions=%d m=%d centroids=%d",
			restored.IsTrained(), restored.Dimensions(), restored.M(), restored.NCentroids())
	}
	for i, vector := range vectors {
		want, err := pq.Encode(vector)
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		got, err := restored.Encode(vector)
		if err != nil {
			t.Fatalf("Encode restored: %v", err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("vector %d encodes to %v, want %v", i, got, want)
		}
	}
}

func TestPQ_MarshalUntrainedRefused(t *testing.T) {
	pq, err := NewPQQuantizer(8, 4, 3)
	if err != nil {
		t.Fatalf("NewPQQuantizer: %v", err)
	}
	if _, err := pq.MarshalJSON(); !errors.Is(err, ErrNotTrained) {
		t.Errorf("MarshalJSON = %v, want ErrNotTrained", err)
	}
}

func TestPQ_UnmarshalRefusesBadCodebooks(t *testing.T) {
	cases := map[string]string{
		"not an object":  `[]`,
		"bad parameters": `{"Dimensions":8,"M":3,"NBits":1}`,
		"codebook count": `{"Dimensions":2,"M":2,"NBits":1,"Codebooks":[[0,1]]}`,
		"codebook size":  `{"Dimensions":2,"M":2,"NBits":1,"Codebooks":[[0,1],[0]]}`,
		// 2^50 dimensions of 256 centroids are more than an allocation holds.
		"dimensions past memory": `{"Dimensions":1125899906842624,"M":1,"NBits":8,"Codebooks":[[0]]}`,
		// 2^62 dimensions times 256 centroids are 0 in 64 bits.
		"size overflows": `{"Dimensions":4611686018427387904,"M":1,"NBits":8,"Codebooks":[[]]}`,
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			pq := persistQuantizer(t, persistVectors(20), 1)
			if err := pq.UnmarshalJSON([]byte(data)); err == nil {
				t.Fatal("bad codebooks were accepted")
			}
			if pq.Dimensions() != 8 || pq.M() != 4 {
				t.Error("a refused restore changed the quantizer")
			}
		})
	}
}
