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

package engine

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
	"github.com/jeremyhahn/go-qrdb/pkg/vector"
)

// The vector index checkpoint golden fixture is the checkpoint body
// (encodeCheckpointBody) as the current encoder writes it.
const (
	checkpointFormat       = "vector-checkpoint"
	checkpointVersionConst = "engine.checkpointFormatVersion"
	goldenCheckpointSeq    = uint64(1234567890123)
	goldenCheckpointGen    = uint64(42)
	goldenCheckpointIndex  = "hnsw-graph-payload"
)

func goldenCheckpointParams() map[string]string {
	return map[string]string{"m": "16", "ef_construction": "200", "metric": "cosine"}
}

func goldenCheckpoint(t *testing.T) []byte {
	t.Helper()
	body, err := encodeCheckpointBody(goldenCheckpointSeq, vector.IndexHNSW, goldenCheckpointParams(), goldenCheckpointGen, []byte(goldenCheckpointIndex))
	if err != nil {
		t.Fatalf("encodeCheckpointBody: %v", err)
	}
	return body
}

// TestVectorCheckpointGolden_Current guards the bytes a vector index
// checkpoint body is written with at checkpointFormatVersion.
func TestVectorCheckpointGolden_Current(t *testing.T) {
	formatgolden.Current(t, checkpointFormat, checkpointVersionConst, checkpointFormatVersion, "bin", goldenCheckpoint(t))
}

// TestVectorCheckpointGolden_Fixtures reads every checked-in checkpoint
// fixture with current code.
func TestVectorCheckpointGolden_Fixtures(t *testing.T) {
	for _, f := range formatgolden.Fixtures(t, checkpointFormat) {
		h, err := decodeCheckpointBody(f.Data)
		if err != nil {
			formatgolden.DecodeFailed(t, checkpointFormat, checkpointVersionConst, f, err)
		}
		field := func(name string, got, want any) {
			t.Helper()
			formatgolden.Field(t, checkpointFormat, checkpointVersionConst, f, name, got, want)
		}
		field("version", h.version, f.Version)
		field("seq", h.seq, goldenCheckpointSeq)
		field("index type", h.indexType, byte(vector.IndexHNSW))
		field("generation", h.generation, goldenCheckpointGen)
		field("params", h.params, goldenCheckpointParams())
		field("payload", string(h.payload), goldenCheckpointIndex)
	}
}
