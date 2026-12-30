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

package engine

import (
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/vector"
)

// createIVFPQ creates a Euclidean namespace of dimension 2 whose codes have
// two values for each component, so that its codes alone cannot tell the
// vectors of one half apart.
func createIVFPQ(t *testing.T, eng Engine, name string) {
	t.Helper()
	result := applyVectorCmd(t, eng, mustEncodeVector(protocol.EncodeVectorNamespaceCreate(protocol.VectorNamespaceCreateParams{
		Name: name, Dimension: 2, DistanceMetric: vector.DistanceEuclidean, IndexType: vector.IndexIVFPQ,
		IndexParams: map[string]string{"num_centroids": "1", "num_subvectors": "2", "num_bits": "1"},
	})))
	if msg, refused := protocol.DecodeAppError(result.Data); refused {
		t.Fatalf("namespace create refused: %s", msg)
	}
}

func fillIVFPQ(t *testing.T, eng Engine, name string, count uint64) {
	t.Helper()
	for id := uint64(1); id <= count; id++ {
		applyVectorCmd(t, eng, mustEncodeVector(protocol.EncodeVectorUpsert(name, 0, protocol.VectorUpsertParams{
			HasID: true, ID: id, Embedding: []float32{float32(id), float32(id)},
		})))
	}
}

func TestVectorIVFPQ_LookupRanksByStoredVectors(t *testing.T) {
	stg := memory.NewStorage()
	defer func() { _ = stg.Close() }()
	mvccEngine, err := NewMVCCEngine(stg, WithMVCCVectorIndex(t.TempDir(), nil))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	kvStorage := memory.NewStorage()
	defer func() { _ = kvStorage.Close() }()
	kvEngine := NewKVEngine(kvStorage, WithKVVectorIndex(t.TempDir(), nil))

	for _, eng := range []Engine{mvccEngine, kvEngine} {
		createIVFPQ(t, eng, "ns")
		fillIVFPQ(t, eng, "ns", 40)

		hits := vectorSearch(t, eng, "ns", []float32{17, 17}, 3)
		if len(hits) != 3 || hits[0].ID != 17 || hits[0].Distance != 0 {
			t.Fatalf("hits = %+v, want vector 17 first at distance 0", hits)
		}
		if ids := hitIDs(hits); !idsEqual(ids, []uint64{17, 16, 18}) {
			t.Fatalf("ids = %v, want 17, 16, 18", ids)
		}

		// A deleted vector is not found again.
		applyVectorCmd(t, eng, mustEncodeVector(protocol.EncodeVectorDelete("ns", 17)))
		if ids := hitIDs(vectorSearch(t, eng, "ns", []float32{17, 17}, 2)); !idsEqual(ids, []uint64{16, 18}) {
			t.Fatalf("ids after the delete = %v, want 16 and 18", ids)
		}
	}
}

func TestVectorIVFPQ_SearchedAgainAfterRestart(t *testing.T) {
	stg := memory.NewStorage()
	defer func() { _ = stg.Close() }()
	dir := t.TempDir()

	eng, err := NewMVCCEngine(stg, WithMVCCVectorIndex(dir, nil))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	createIVFPQ(t, eng, "ns")
	fillIVFPQ(t, eng, "ns", 40)
	before := vectorSearch(t, eng, "ns", []float32{9, 9}, 5)
	_ = eng.Close(t.Context())

	after := vectorSearch(t, mustReopenForSearch(t, stg, dir), "ns", []float32{9, 9}, 5)
	if !idsEqual(hitIDs(before), hitIDs(after)) || after[0].ID != 9 {
		t.Fatalf("after restart %+v, before it %+v", after, before)
	}
}

func TestVectorIVFPQ_BadParamsRefused(t *testing.T) {
	forEachVectorEngine(t, func(t *testing.T, eng Engine, stg storage.Storage) {
		bad := map[string]string{"num_subvectors": "3"}
		result := applyVectorCmd(t, eng, mustEncodeVector(protocol.EncodeVectorNamespaceCreate(protocol.VectorNamespaceCreateParams{
			Name: "ns", Dimension: 4, IndexType: vector.IndexIVFPQ, IndexParams: bad,
		})))
		requireRefusal(t, result, "num_subvectors")
		if rec, err := readNamespaceRecord(stg, "ns"); err != nil || rec != nil {
			t.Fatalf("the refused namespace was stored: %+v, %v", rec, err)
		}

		createNamespace(t, eng, "ns", 4)
		result = applyVectorCmd(t, eng, mustEncodeVector(protocol.EncodeVectorIndexReconfigure(protocol.VectorIndexReconfigureParams{
			Name: "ns", IndexType: vector.IndexIVFPQ, IndexParams: bad,
		})))
		requireRefusal(t, result, "num_subvectors")
		if rec, err := readNamespaceRecord(stg, "ns"); err != nil || rec.IndexType != 0 || rec.TrainingGeneration != 0 {
			t.Fatalf("the refused change was stored: %+v, %v", rec, err)
		}
	})
}

func TestSearchStored_ReadFaultsPropagate(t *testing.T) {
	stg := memory.NewStorage()
	defer func() { _ = stg.Close() }()
	eng := NewKVEngine(stg, WithKVVectorIndex(t.TempDir(), nil))
	createIVFPQ(t, eng, "ns")
	fillIVFPQ(t, eng, "ns", 4)
	query := service.VectorSearchQuery{Namespace: "ns", Query: []float32{1, 1}, K: 1}

	_, err := eng.indexMgr.searchStored(faultReader{Reader: stg, err: errStoredReadFault}, query)
	if !errors.Is(err, errStoredReadFault) || !strings.Contains(err.Error(), `of namespace "ns": read its record`) {
		t.Errorf("read fault: %v, want errStoredReadFault with the namespace and the step", err)
	}
	_, err = eng.indexMgr.searchStored(faultReader{Reader: stg, data: []byte{0xff}}, query)
	if err == nil || !strings.Contains(err.Error(), `of namespace "ns": decode its record`) {
		t.Errorf("undecodable record: %v, want a refusal with the namespace and the step", err)
	}
}

var errStoredReadFault = errors.New("read fault")

// faultReader answers every Get with data and err.
type faultReader struct {
	storage.Reader
	data []byte
	err  error
}

func (r faultReader) Get([]byte) ([]byte, error) { return r.data, r.err }
