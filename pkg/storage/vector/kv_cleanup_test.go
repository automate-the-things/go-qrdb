package vector

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// sweepFaultKV fails the failAt-th Delete of a vector key, once: a namespace
// delete's vector sweep that stops part way.
type sweepFaultKV struct {
	*kvstoretest.GuardedMemoryStore
	failAt  int
	deletes int
}

func (k *sweepFaultKV) Delete(ctx context.Context, key string) error {
	if k.failAt > 0 && strings.HasPrefix(key, "v/") {
		k.deletes++
		if k.deletes == k.failAt {
			k.failAt = 0
			return errFault
		}
	}
	return k.GuardedMemoryStore.Delete(ctx, key)
}

// failedSweep seeds namespaces ns (three vectors) and keep (one vector),
// deletes ns with its vector sweep failing on the second vector, and returns
// the store, the backing memory store and ns's retired incarnation.
func failedSweep(t *testing.T) (*KVVectorStorage, *kvstoretest.GuardedMemoryStore, []byte) {
	t.Helper()
	ctx := context.Background()
	mem := kvstoretest.NewGuardedMemoryStore()
	kv := &sweepFaultKV{GuardedMemoryStore: mem}
	s := newKVStorage(t, kv)
	for _, name := range []string{"ns", "keep"} {
		if err := s.CreateNamespace(ctx, &NamespaceInfo{Name: name, Dimension: 2}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.BatchUpsertVectors(ctx, "ns", []*VectorValue{kvVec(1, nil), kvVec(2, nil), kvVec(3, nil)}); err != nil {
		t.Fatal(err)
	}
	if err := s.UpsertVector(ctx, "keep", kvVec(1, nil)); err != nil {
		t.Fatal(err)
	}
	inc, err := mem.Get(ctx, kvIncKey("ns"))
	if err != nil {
		t.Fatal(err)
	}
	kv.failAt = 2
	if err := s.DeleteNamespace(ctx, "ns"); !errors.Is(err, errFault) {
		t.Fatalf("DeleteNamespace with the sweep failing = %v, want the injected fault", err)
	}
	if n := countKeys(t, mem, kvVectorNSPrefix("ns", inc)); n == 0 {
		t.Fatal("the failed sweep left no vector behind; the fault did not hit part way")
	}
	if n := countKeys(t, mem, kvRetiredNSPrefix("ns")); n != 1 {
		t.Fatalf("retired records after a failed sweep = %d, want 1", n)
	}
	return s, mem, inc
}

func countKeys(t *testing.T, mem *kvstoretest.GuardedMemoryStore, prefix string) int {
	t.Helper()
	keys, err := mem.List(context.Background(), prefix)
	if err != nil {
		t.Fatal(err)
	}
	return len(keys)
}

// assertSwept checks that ns's retired incarnation has no vector and no
// retired record left, and that namespace keep is untouched.
func assertSwept(t *testing.T, s *KVVectorStorage, mem *kvstoretest.GuardedMemoryStore, inc []byte) {
	t.Helper()
	if n := countKeys(t, mem, kvVectorNSPrefix("ns", inc)); n != 0 {
		t.Fatalf("vectors of the deleted namespace left = %d, want 0", n)
	}
	if n := countKeys(t, mem, kvRetiredPrefix); n != 0 {
		t.Fatalf("retired records left = %d, want 0", n)
	}
	if _, err := s.GetVector(context.Background(), "keep", 1); err != nil {
		t.Fatalf("vector of namespace keep after the sweep: %v", err)
	}
}

// TestKVVectorStorage_FailedNamespaceSweepResumesOnRetry is Codex round 14: a
// namespace delete whose vector sweep fails part way is finished by retrying
// the delete, which returns nil; only a further retry is not found.
func TestKVVectorStorage_FailedNamespaceSweepResumesOnRetry(t *testing.T) {
	ctx := context.Background()
	s, mem, inc := failedSweep(t)
	if err := s.DeleteNamespace(ctx, "ns"); err != nil {
		t.Fatalf("retried DeleteNamespace = %v, want nil", err)
	}
	assertSwept(t, s, mem, inc)
	if err := s.DeleteNamespace(ctx, "ns"); !errors.Is(err, ErrNamespaceNotFound) {
		t.Fatalf("DeleteNamespace after the sweep finished = %v, want ErrNamespaceNotFound", err)
	}
}

// TestKVVectorStorage_CleanupTombstonesFinishesFailedSweep is Codex round 14:
// CleanupTombstones finishes a namespace delete whose vector sweep failed.
func TestKVVectorStorage_CleanupTombstonesFinishesFailedSweep(t *testing.T) {
	ctx := context.Background()
	s, mem, inc := failedSweep(t)
	if err := s.CleanupTombstones(ctx, 0); err != nil {
		t.Fatalf("CleanupTombstones = %v", err)
	}
	assertSwept(t, s, mem, inc)
	if err := s.DeleteNamespace(ctx, "ns"); !errors.Is(err, ErrNamespaceNotFound) {
		t.Fatalf("DeleteNamespace after CleanupTombstones = %v, want ErrNamespaceNotFound", err)
	}
}
