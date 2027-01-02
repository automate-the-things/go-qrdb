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

package lifecycle

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// evaluatingTxService is a transaction service that evaluates its compares
// with the REAL evaluator, mvcc.Evaluate.
//
// A mock returning a canned Succeeded would make every test below vacuous:
// the defect being pinned is that a particular compare EVALUATES the wrong
// way, so a double that never evaluates cannot see it. This one keeps the
// version metadata a real store keeps and hands each compare to the same
// function the MVCC engine calls (go-qrdb#56).
type evaluatingTxService struct {
	data map[string]*service.KeyValue
	rev  int64
}

func newEvaluatingTxService() *evaluatingTxService {
	return &evaluatingTxService{data: map[string]*service.KeyValue{}}
}

func (s *evaluatingTxService) put(key string, value []byte) {
	s.rev++
	if existing, ok := s.data[key]; ok {
		existing.Value = value
		existing.Version++
		existing.ModRevision = s.rev
		return
	}
	s.data[key] = &service.KeyValue{
		Key:            []byte(key),
		Value:          value,
		Version:        1,
		CreateRevision: s.rev,
		ModRevision:    s.rev,
	}
}

func (s *evaluatingTxService) Execute(
	_ context.Context,
	compares []service.Compare,
	successOps, failureOps []service.Op,
) (*service.TransactionResponse, error) {
	succeeded := true
	for i := range compares {
		// data[key] is nil for an absent key, which is what the engine passes
		// and what makes the version and value comparisons differ.
		if !mvcc.Evaluate(&compares[i], s.data[string(compares[i].Key)]) {
			succeeded = false
			break
		}
	}

	ops := successOps
	if !succeeded {
		ops = failureOps
	}
	for _, op := range ops {
		switch op.Type {
		case service.OpPut:
			s.put(string(op.Key), op.Value)
		case service.OpDelete:
			delete(s.data, string(op.Key))
		}
	}
	return &service.TransactionResponse{Succeeded: succeeded}, nil
}

func (s *evaluatingTxService) ExecuteWithMode(
	ctx context.Context,
	compares []service.Compare,
	successOps, failureOps []service.Op,
	_ writemode.Mode,
) (*service.TransactionResponse, error) {
	return s.Execute(ctx, compares, successOps, failureOps)
}

func (s *evaluatingTxService) ExecuteEntity(
	_ context.Context,
	_ *service.TransactionEntityRequest,
) (*service.TransactionEntityResponse, error) {
	return nil, ErrNoTransactionService
}

var _ service.TransactionServicer = (*evaluatingTxService)(nil)

// An EMPTY expected value must not turn a guarded verb into a create or a
// phantom delete.
//
// An absent key's value is nil, and nil compares equal to an empty slice, so a
// value compare alone is SATISFIED by a key that does not exist. pkg/store's
// evaluator says so outright — "Key does not exist: only equal-to-zero-length
// succeeds" — which means CompareAndSwap(key, []byte{}, next) executed its
// OpPut and created the key, contradicting both the AtomicKVStore contract and
// the comment that sat above the code claiming absence always fails.
//
// Both spellings of empty are covered because they are the same value to the
// comparison and different values to a reader: a caller who writes nil and a
// caller who writes []byte{} must get the same refusal.
func TestKVSealBackend_GuardedVerbs_EmptyExpectedDoesNotActOnAnAbsentKey(t *testing.T) {
	ctx := context.Background()

	for _, expectedName := range []string{"nil", "empty"} {
		var expected []byte
		if expectedName == "empty" {
			expected = []byte{}
		}

		t.Run("CompareAndSwap/"+expectedName, func(t *testing.T) {
			tx := newEvaluatingTxService()
			b := kvSealBackend{tx: tx}

			swapped, err := b.CompareAndSwap(ctx, "absent", expected, []byte("created"))
			if err != nil {
				t.Fatalf("CompareAndSwap: %v", err)
			}
			if swapped {
				t.Error("a swap reported success on an absent key")
			}
			if kv, ok := tx.data["absent"]; ok {
				t.Fatalf("a swap CREATED an absent key, storing %q — a swap edits, "+
					"it must never create", kv.Value)
			}
		})

		t.Run("CompareAndDelete/"+expectedName, func(t *testing.T) {
			tx := newEvaluatingTxService()
			b := kvSealBackend{tx: tx}

			deleted, err := b.CompareAndDelete(ctx, "absent", expected)
			if err != nil {
				t.Fatalf("CompareAndDelete: %v", err)
			}
			if deleted {
				t.Error("a delete reported having removed a key that was never there")
			}
		})
	}
}

// The existence guard must not break the operations it protects.
//
// A guard that refused everything would pass the test above for the wrong
// reason, so the ordinary paths are asserted alongside it.
func TestKVSealBackend_GuardedVerbs_StillActOnAPresentKey(t *testing.T) {
	ctx := context.Background()

	t.Run("swaps a matching value", func(t *testing.T) {
		tx := newEvaluatingTxService()
		tx.put("k", []byte("old"))
		b := kvSealBackend{tx: tx}

		swapped, err := b.CompareAndSwap(ctx, "k", []byte("old"), []byte("new"))
		if err != nil || !swapped {
			t.Fatalf("CompareAndSwap = (%v, %v), want (true, nil)", swapped, err)
		}
		if got := string(tx.data["k"].Value); got != "new" {
			t.Errorf("stored %q, want %q", got, "new")
		}
	})

	t.Run("refuses a stale value and changes nothing", func(t *testing.T) {
		tx := newEvaluatingTxService()
		tx.put("k", []byte("old"))
		b := kvSealBackend{tx: tx}

		swapped, err := b.CompareAndSwap(ctx, "k", []byte("stale"), []byte("new"))
		if err != nil || swapped {
			t.Fatalf("CompareAndSwap = (%v, %v), want (false, nil)", swapped, err)
		}
		if got := string(tx.data["k"].Value); got != "old" {
			t.Errorf("stored %q, want the holder's %q", got, "old")
		}
	})

	t.Run("deletes a matching value", func(t *testing.T) {
		tx := newEvaluatingTxService()
		tx.put("k", []byte("old"))
		b := kvSealBackend{tx: tx}

		deleted, err := b.CompareAndDelete(ctx, "k", []byte("old"))
		if err != nil || !deleted {
			t.Fatalf("CompareAndDelete = (%v, %v), want (true, nil)", deleted, err)
		}
		if _, ok := tx.data["k"]; ok {
			t.Error("a matching delete left the key in place")
		}
	})

	// An empty value STORED under a key is a real value, and a swap from it
	// must work. This is the case the existence guard has to leave alone: the
	// key exists, so the empty-value comparison is legitimate here.
	t.Run("swaps a stored empty value", func(t *testing.T) {
		tx := newEvaluatingTxService()
		tx.put("k", []byte{})
		b := kvSealBackend{tx: tx}

		swapped, err := b.CompareAndSwap(ctx, "k", []byte{}, []byte("new"))
		if err != nil || !swapped {
			t.Fatalf("CompareAndSwap = (%v, %v), want (true, nil) — an empty value "+
				"that was actually stored is swappable", swapped, err)
		}
		if got := string(tx.data["k"].Value); got != "new" {
			t.Errorf("stored %q, want %q", got, "new")
		}
	})
}

// TestKVSealBackend_PutAllIfAllUnchanged proves the backend's guarded batch
// is one transaction: every write lands while every guard holds, and a
// single stale or unexpectedly present guard leaves every key as it was.
func TestKVSealBackend_PutAllIfAllUnchanged(t *testing.T) {
	ctx := context.Background()
	writes := []kvstore.KV{
		{Key: "value", Value: []byte("new")},
		{Key: "meta", Value: []byte("m2")},
		{Key: "retained", Value: []byte("old")},
	}

	t.Run("applies every write while every guard holds", func(t *testing.T) {
		tx := newEvaluatingTxService()
		tx.put("value", []byte("old"))
		b := kvSealBackend{tx: tx}

		applied, err := b.PutAllIfAllUnchanged(ctx, []kvstore.Guard{
			{Key: "value", Value: []byte("old")},
			{Key: "meta"},
		}, writes)
		if err != nil || !applied {
			t.Fatalf("PutAllIfAllUnchanged = (%v, %v), want (true, nil)", applied, err)
		}
		for _, w := range writes {
			if got := string(tx.data[w.Key].Value); got != string(w.Value) {
				t.Errorf("%s holds %q, want %q", w.Key, got, w.Value)
			}
		}
	})

	t.Run("a stale guard writes nothing", func(t *testing.T) {
		tx := newEvaluatingTxService()
		tx.put("value", []byte("other"))
		b := kvSealBackend{tx: tx}

		applied, err := b.PutAllIfAllUnchanged(ctx, []kvstore.Guard{
			{Key: "value", Value: []byte("old")},
			{Key: "meta"},
		}, writes)
		if err != nil || applied {
			t.Fatalf("PutAllIfAllUnchanged = (%v, %v), want (false, nil)", applied, err)
		}
		if got := string(tx.data["value"].Value); got != "other" {
			t.Errorf("value holds %q, want the other writer's %q", got, "other")
		}
		for _, key := range []string{"meta", "retained"} {
			if _, ok := tx.data[key]; ok {
				t.Errorf("a refused batch wrote %s", key)
			}
		}
	})

	t.Run("a key that must be absent but exists writes nothing", func(t *testing.T) {
		tx := newEvaluatingTxService()
		tx.put("value", []byte("old"))
		tx.put("meta", []byte("m1"))
		b := kvSealBackend{tx: tx}

		applied, err := b.PutAllIfAllUnchanged(ctx, []kvstore.Guard{
			{Key: "value", Value: []byte("old")},
			{Key: "meta"},
		}, writes)
		if err != nil || applied {
			t.Fatalf("PutAllIfAllUnchanged = (%v, %v), want (false, nil)", applied, err)
		}
		if got := string(tx.data["value"].Value); got != "old" {
			t.Errorf("value holds %q, want %q", got, "old")
		}
		if got := string(tx.data["meta"].Value); got != "m1" {
			t.Errorf("meta holds %q, want %q", got, "m1")
		}
	})

	t.Run("requires a transaction service", func(t *testing.T) {
		applied, err := kvSealBackend{}.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: "meta"}}, writes)
		if !errors.Is(err, ErrNoTransactionService) {
			t.Errorf("error = %v, want ErrNoTransactionService", err)
		}
		if applied {
			t.Error("a refused guarded batch must not report success")
		}
	})
}
