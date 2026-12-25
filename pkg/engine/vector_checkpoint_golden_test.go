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
