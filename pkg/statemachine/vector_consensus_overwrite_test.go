//go:build raft

package statemachine

import (
	"bytes"
	"context"
	"log/slog"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/logger"
)

// newWarningLogger returns a logger that writes warnings and errors, and
// nothing below them, to the returned buffer.
func newWarningLogger(t *testing.T) (*logger.Logger, *bytes.Buffer) {
	t.Helper()
	var out bytes.Buffer
	log, err := logger.NewWithHandler(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelWarn}), logger.Default())
	if err != nil {
		t.Fatalf("NewWithHandler error = %v", err)
	}
	return log, &out
}

// TestVectorConsensusFSM_OverwriteLogsNoWarning checks that applying a write
// of an ID the namespace already holds, alone or in a batch, replaces the
// stored value and logs no warning (#3106).
func TestVectorConsensusFSM_OverwriteLogsNoWarning(t *testing.T) {
	log, out := newWarningLogger(t)
	storage := newMockVectorStorage()
	fsm := NewVectorConsensusFSMWithStorage(VectorShardID, 1, storage, log).(*VectorConsensusFSM)
	t.Cleanup(func() { _ = fsm.Close(context.Background()) })

	applyVectorCmd(t, fsm, 1, &VectorCommand{Op: OpCreateNamespace, Namespace: "ns", Dimension: 2})
	applyVectorCmd(t, fsm, 2, &VectorCommand{Op: OpUpsertVector, Namespace: "ns", ID: 1, Vector: []float32{1, 0}})
	applyVectorCmd(t, fsm, 3, &VectorCommand{Op: OpUpsertVector, Namespace: "ns", ID: 1, Vector: []float32{0, 1}})
	if got, want := storage.vectors["ns"][1].Embedding, []float32{0, 1}; !reflect.DeepEqual(got, want) {
		t.Errorf("vector after the overwrite = %v, want %v", got, want)
	}

	applyVectorCmd(t, fsm, 4, &VectorCommand{
		Op: OpBatchUpsert, Namespace: "ns", IDs: []uint64{1, 2}, Vectors: [][]float32{{5, 5}, {6, 6}},
	})
	if got, want := storage.vectors["ns"][1].Embedding, []float32{5, 5}; !reflect.DeepEqual(got, want) {
		t.Errorf("vector after the batch overwrite = %v, want %v", got, want)
	}

	if out.Len() != 0 {
		t.Errorf("overwriting a vector logged:\n%s", out)
	}
}
