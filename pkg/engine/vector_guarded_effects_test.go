package engine

import (
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/vector"
)

// guardedPayload wraps inner in an OpGuarded entry fenced on key and returns
// the entry's payload, as vectorIndexEffects receives it.
func guardedPayload(t *testing.T, key []byte, inner []byte) []byte {
	t.Helper()
	c, err := protocol.EncodeCompare(key, protocol.CompareTargetVersion, protocol.CompareResultEqual, nil, 0, 0, 0)
	if err != nil {
		t.Fatalf("EncodeCompare: %v", err)
	}
	cmd, err := protocol.EncodeGuarded([][]byte{c}, inner)
	if err != nil {
		t.Fatalf("EncodeGuarded: %v", err)
	}
	return stripHeader(t, cmd)
}

// A guarded vector write that applied yields the effects of its inner write.
func TestEffectsGuarded_AppliedInnerWriteYieldsItsEffects(t *testing.T) {
	inner, err := protocol.EncodeVectorDelete("ns", 7)
	if err != nil {
		t.Fatalf("EncodeVectorDelete: %v", err)
	}
	effects, err := vectorIndexEffects(nil, protocol.OpGuarded, guardedPayload(t, []byte("fence"), inner), sm.Result{}, nil)
	if err != nil {
		t.Fatalf("vectorIndexEffects(guarded delete): %v", err)
	}
	if len(effects) != 1 || effects[0].Op != vector.IndexEffectDelete || effects[0].Namespace != "ns" || effects[0].ID != 7 {
		t.Fatalf("guarded delete effects = %+v, want one delete of ns/7", effects)
	}
}

// A guard the state machine refused applied nothing, so it has no effect:
// a failed compare, and a compare on a reserved key.
func TestEffectsGuarded_RefusedGuardHasNoEffect(t *testing.T) {
	inner, err := protocol.EncodeVectorDelete("ns", 7)
	if err != nil {
		t.Fatalf("EncodeVectorDelete: %v", err)
	}

	failed := sm.Result{Data: protocol.EncodeGuardRefusal([]byte("fence"))}
	effects, err := effectsGuarded(nil, guardedPayload(t, []byte("fence"), inner), failed, nil)
	if err != nil || effects != nil {
		t.Fatalf("effectsGuarded(failed compare) = %v, %v; want nil, nil", effects, err)
	}

	effects, err = effectsGuarded(nil, guardedPayload(t, []byte{0x00, 'r'}, inner), sm.Result{}, nil)
	if err != nil || effects != nil {
		t.Fatalf("effectsGuarded(reserved compare key) = %v, %v; want nil, nil", effects, err)
	}
}

func TestEffectsGuarded_BadPayloadFails(t *testing.T) {
	if _, err := effectsGuarded(nil, badPayload, sm.Result{}, nil); err == nil {
		t.Fatal("effectsGuarded(bad payload) = nil error, want the decode error")
	}
}

// The pre-apply NextID of a guarded batch upsert is read from its inner
// command, so the guarded write's effects name the ids it assigned.
func TestVectorBatchUpsertPreNextID_ReadsThroughTheGuard(t *testing.T) {
	stg := memory.NewStorage()
	defer func() { _ = stg.Close() }()
	batch := stg.Batch()
	defer func() { _ = batch.Close() }()
	rec, err := vector.EncodeNamespaceRecord(vector.NamespaceRecord{Dimension: 1, NextID: 5})
	if err != nil {
		t.Fatalf("EncodeNamespaceRecord: %v", err)
	}
	if err := batch.Set(vector.NamespaceKey("ns"), rec); err != nil {
		t.Fatalf("Set: %v", err)
	}

	inner, err := protocol.EncodeVectorBatchUpsert(protocol.VectorBatchUpsertParams{Name: "ns", Vectors: []protocol.VectorUpsertParams{{Embedding: []float32{1}}}})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	cmd := protocol.Command{Op: protocol.OpGuarded, Payload: guardedPayload(t, []byte("fence"), inner)}
	got := vectorBatchUpsertPreNextID(batch, cmd)
	if got == nil || *got != 5 {
		t.Fatalf("vectorBatchUpsertPreNextID(guarded batch upsert) = %v, want 5", got)
	}

	effects, err := vectorIndexEffects(batch, cmd.Op, cmd.Payload, sm.Result{}, got)
	if err != nil {
		t.Fatalf("vectorIndexEffects(guarded batch upsert): %v", err)
	}
	if len(effects) != 1 || effects[0].Op != vector.IndexEffectUpsert || effects[0].ID != 5 {
		t.Fatalf("guarded batch upsert effects = %+v, want one upsert of id 5", effects)
	}

	// An undecodable guard is left as it is, and carries no NextID.
	bad := protocol.Command{Op: protocol.OpGuarded, Payload: badPayload}
	if back := unwrapGuardedVectorCommand(bad); back.Op != protocol.OpGuarded {
		t.Fatalf("unwrapGuardedVectorCommand(bad guard) = op %#x, want the guard itself", back.Op)
	}
	if got := vectorBatchUpsertPreNextID(batch, bad); got != nil {
		t.Fatalf("vectorBatchUpsertPreNextID(bad guard) = %v, want nil", *got)
	}
}

// A metadata merge that deletes every key leaves the vector with no
// metadata and no metadata index entries.
func TestVectorUpdateMetadata_MergeDeletingEveryKeyClearsTheMetadata(t *testing.T) {
	forEachVectorEngine(t, func(t *testing.T, eng Engine, stg storage.Storage) {
		createNamespace(t, eng, "ns", 1)
		applyVectorCmd(t, eng, mustEncodeVector(protocol.EncodeVectorUpsert("ns", 1, protocol.VectorUpsertParams{
			HasID: true, ID: 1, Embedding: []float32{5}, Metadata: map[string]string{"a": "1"},
		})))
		result := applyVectorCmd(t, eng, mustEncodeVector(protocol.EncodeVectorUpdateMetadata(protocol.VectorUpdateMetadataParams{
			Name: "ns", ID: 1, TimestampUnixNano: 2, Merge: true, DeleteKeys: []string{"a"},
		})))
		if _, refused := protocol.DecodeAppError(result.Data); refused {
			t.Fatalf("update metadata refused: %+v", result)
		}
		data, err := stg.Get(vector.VectorKey("ns", 1))
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		rec, err := vector.DecodeVectorRecord(data)
		if err != nil {
			t.Fatalf("DecodeVectorRecord: %v", err)
		}
		if rec.Metadata != nil {
			t.Fatalf("metadata = %v, want none", rec.Metadata)
		}
		if gone, err := stg.Get(vector.MetadataKey("ns", "a", "1", 1)); err != nil || gone != nil {
			t.Fatalf("deleted key's metadata index entry = %v, %v; want gone", gone, err)
		}
	})
}

// An empty patch of a namespace without index params leaves none, and still
// starts a new training generation.
func TestVectorIndexPatch_EmptyPatchLeavesNoParams(t *testing.T) {
	forEachVectorEngine(t, func(t *testing.T, eng Engine, stg storage.Storage) {
		createNamespace(t, eng, "ns", 1)
		before, err := readNamespaceRecord(stg, "ns")
		if err != nil {
			t.Fatalf("readNamespaceRecord: %v", err)
		}
		result := applyVectorCmd(t, eng, mustEncodeVector(protocol.EncodeVectorIndexReconfigure(protocol.VectorIndexReconfigureParams{
			Name: "ns", IndexType: vector.IndexFlat, Patch: true,
		})))
		if _, refused := protocol.DecodeAppError(result.Data); refused {
			t.Fatalf("index patch refused: %+v", result)
		}
		rec, err := readNamespaceRecord(stg, "ns")
		if err != nil {
			t.Fatalf("readNamespaceRecord: %v", err)
		}
		if rec.IndexParams != nil {
			t.Fatalf("IndexParams = %v, want none", rec.IndexParams)
		}
		if rec.TrainingGeneration != before.TrainingGeneration+1 {
			t.Fatalf("TrainingGeneration = %d, want %d", rec.TrainingGeneration, before.TrainingGeneration+1)
		}
	})
}

func TestVectorMergeAndPatchHandlers_BadPayloadFails(t *testing.T) {
	if _, err := applyVectorMergeMetadata(nil, badPayload); err == nil {
		t.Fatal("applyVectorMergeMetadata(bad payload) = nil error, want the decode error")
	}
	if _, err := applyVectorIndexPatch(nil, badPayload); err == nil {
		t.Fatal("applyVectorIndexPatch(bad payload) = nil error, want the decode error")
	}
}
