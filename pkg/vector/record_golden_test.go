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
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

// Golden fixtures of the records whose first byte is recordFormatVersion:
// the namespace record and the vector record.
const (
	vectorNamespaceFormat = "vector-namespace-record"
	vectorRecordFormat    = "vector-record"
	vectorVersionConst    = "vector.recordFormatVersion"
)

var goldenNamespaceRecord = NamespaceRecord{
	Dimension:          3,
	DistanceMetric:     DistanceEuclidean,
	IndexType:          IndexHNSW,
	IndexParams:        map[string]string{"m": "16", "ef_construction": "200"},
	Seq:                41,
	NextID:             7,
	TrainingGeneration: 2,
	CreatedAtUnixNano:  1767225600123456789,
}

var goldenVectorRecord = VectorRecord{
	Embedding:         []float32{0.5, -1.25, 3},
	Metadata:          map[string]string{"color": "red", "size": "L"},
	CreatedAtUnixNano: 1767225600123456789,
	UpdatedAtUnixNano: 1767225600987654321,
}

// TestVectorNamespaceRecordGolden_Current guards the bytes of a namespace
// record at recordFormatVersion.
func TestVectorNamespaceRecordGolden_Current(t *testing.T) {
	got, err := EncodeNamespaceRecord(goldenNamespaceRecord)
	if err != nil {
		t.Fatalf("EncodeNamespaceRecord: %v", err)
	}
	formatgolden.Current(t, vectorNamespaceFormat, vectorVersionConst, recordFormatVersion, "bin", got)
}

// TestVectorNamespaceRecordGolden_Fixtures decodes every checked-in namespace
// record fixture with current code.
func TestVectorNamespaceRecordGolden_Fixtures(t *testing.T) {
	for _, f := range formatgolden.Fixtures(t, vectorNamespaceFormat) {
		r, err := DecodeNamespaceRecord(f.Data)
		if err != nil {
			formatgolden.DecodeFailed(t, vectorNamespaceFormat, vectorVersionConst, f, err)
		}
		w := goldenNamespaceRecord
		field := func(name string, got, want any) {
			formatgolden.Field(t, vectorNamespaceFormat, vectorVersionConst, f, name, got, want)
		}
		field("version byte", f.Data[0], f.Version)
		field("Dimension", r.Dimension, w.Dimension)
		field("DistanceMetric", r.DistanceMetric, w.DistanceMetric)
		field("IndexType", r.IndexType, w.IndexType)
		field("IndexParams", fmt.Sprint(r.IndexParams), fmt.Sprint(w.IndexParams))
		field("Seq", r.Seq, w.Seq)
		field("NextID", r.NextID, w.NextID)
		field("TrainingGeneration", r.TrainingGeneration, w.TrainingGeneration)
		field("CreatedAtUnixNano", r.CreatedAtUnixNano, w.CreatedAtUnixNano)
	}
}

// TestVectorNamespaceRecordGolden_IVFPQ guards the stored value of the IVF_PQ
// index type: such a record is every other record with 3 in its index type
// byte, and is read back as IVF_PQ with its parameters.
func TestVectorNamespaceRecordGolden_IVFPQ(t *testing.T) {
	const indexTypeOffset = 6 // after the version, the dimension and the metric
	for _, f := range formatgolden.Fixtures(t, vectorNamespaceFormat) {
		stored := append([]byte(nil), f.Data...)
		stored[indexTypeOffset] = 3
		r, err := DecodeNamespaceRecord(stored)
		if err != nil {
			t.Fatalf("DecodeNamespaceRecord: %v", err)
		}
		if r.IndexType != IndexIVFPQ || fmt.Sprint(r.IndexParams) != fmt.Sprint(goldenNamespaceRecord.IndexParams) {
			t.Errorf("record reads as index type %d with %v", r.IndexType, r.IndexParams)
		}
		if f.Version != recordFormatVersion {
			continue
		}
		written, err := EncodeNamespaceRecord(r)
		if err != nil {
			t.Fatalf("EncodeNamespaceRecord: %v", err)
		}
		if !bytes.Equal(written, stored) {
			t.Errorf("record encodes as %x, want %x", written, stored)
		}
	}
}

// TestVectorRecordGolden_Current guards the bytes of a vector record at
// recordFormatVersion.
func TestVectorRecordGolden_Current(t *testing.T) {
	got, err := EncodeVectorRecord(goldenVectorRecord)
	if err != nil {
		t.Fatalf("EncodeVectorRecord: %v", err)
	}
	formatgolden.Current(t, vectorRecordFormat, vectorVersionConst, recordFormatVersion, "bin", got)
}

// TestVectorRecordGolden_Fixtures decodes every checked-in vector record
// fixture with current code.
func TestVectorRecordGolden_Fixtures(t *testing.T) {
	for _, f := range formatgolden.Fixtures(t, vectorRecordFormat) {
		r, err := DecodeVectorRecord(f.Data)
		if err != nil {
			formatgolden.DecodeFailed(t, vectorRecordFormat, vectorVersionConst, f, err)
		}
		w := goldenVectorRecord
		field := func(name string, got, want any) {
			formatgolden.Field(t, vectorRecordFormat, vectorVersionConst, f, name, got, want)
		}
		field("version byte", f.Data[0], f.Version)
		field("Embedding", fmt.Sprint(r.Embedding), fmt.Sprint(w.Embedding))
		field("Metadata", fmt.Sprint(r.Metadata), fmt.Sprint(w.Metadata))
		field("CreatedAtUnixNano", r.CreatedAtUnixNano, w.CreatedAtUnixNano)
		field("UpdatedAtUnixNano", r.UpdatedAtUnixNano, w.UpdatedAtUnixNano)
	}
}
