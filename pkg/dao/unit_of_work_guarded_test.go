//go:build codec_json

// Copyright (c) 2025 Jeremy Hahn
// Copyright (c) 2025 Automate The Things, LLC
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

package dao

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// guardedTestDAOs builds two DAOs of different entity namespaces over one
// store that offers an atomic multi-key write.
func guardedTestDAOs(t *testing.T, opts ...Option) (kvstore.KVStore, GenericDAO[*TestEntity], GenericDAO[*TestEntity]) {
	t.Helper()
	store := kvstoretest.NewGuardedMemoryStore()
	users, err := New[*TestEntity](store, "users", func() *TestEntity { return &TestEntity{} }, opts...)
	if err != nil {
		t.Fatalf("New(users): %v", err)
	}
	names, err := New[*TestEntity](store, "names", func() *TestEntity { return &TestEntity{} })
	if err != nil {
		t.Fatalf("New(names): %v", err)
	}
	return store, users, names
}

// requireGuardRefused asserts err is a *GuardRefusedError matching
// kvstore.ErrNotApplied, and returns it.
func requireGuardRefused(t *testing.T, err error) *GuardRefusedError {
	t.Helper()
	var refused *GuardRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("Commit = %v (%T), want *GuardRefusedError", err, err)
	}
	if !errors.Is(err, kvstore.ErrNotApplied) {
		t.Fatalf("Commit's refusal %v does not match kvstore.ErrNotApplied", err)
	}
	return refused
}

// requireAbsent asserts no record is stored under id.
func requireAbsent(t *testing.T, d GenericDAO[*TestEntity], id uint64) {
	t.Helper()
	var notFound NotFoundError
	if _, err := d.Get(context.Background(), id); !errors.As(err, &notFound) {
		t.Fatalf("Get(%s %d) = %v, want NotFoundError (nothing written)", d.EntityType(), id, err)
	}
}

// requireName asserts the record under id is stored with name.
func requireName(t *testing.T, d GenericDAO[*TestEntity], id uint64, name string) {
	t.Helper()
	got, err := d.Get(context.Background(), id)
	if err != nil {
		t.Fatalf("Get(%s %d): %v", d.EntityType(), id, err)
	}
	if got.Name != name {
		t.Fatalf("Get(%s %d).Name = %q, want %q", d.EntityType(), id, got.Name, name)
	}
}

// TestUnitOfWork_SaveIfAbsentRefusesSameNaturalKey proves RegisterSaveIfAbsent
// refuses a record already at the derived ID even when it carries the same
// natural-key value, which RegisterSave treats as an update.
func TestUnitOfWork_SaveIfAbsentRefusesSameNaturalKey(t *testing.T) {
	ctx := context.Background()
	store, users, names := guardedTestDAOs(t, WithIDGenerator(NewCryptoFieldHashGenerator("Email")))

	first := &TestEntity{Name: "alice", Email: "alice@example.com"}
	if err := users.Save(ctx, first); err != nil {
		t.Fatalf("Save (seed): %v", err)
	}
	id := first.EntityID()

	uow := NewUnitOfWork(store)
	second := &TestEntity{Name: "alice again", Email: "alice@example.com"}
	if err := RegisterSaveIfAbsent(uow, users, second); err != nil {
		t.Fatalf("RegisterSaveIfAbsent: %v", err)
	}
	if second.EntityID() != id {
		t.Fatalf("RegisterSaveIfAbsent derived ID %d, want %d (same natural key)", second.EntityID(), id)
	}
	if err := RegisterSave(uow, names, &TestEntity{ID: 7, Name: "alice"}); err != nil {
		t.Fatalf("RegisterSave(name): %v", err)
	}

	requireGuardRefused(t, uow.Commit(ctx))
	requireName(t, users, id, "alice")
	requireAbsent(t, names, 7)
}

// TestUnitOfWork_CompareAndSwapLosesToConcurrentWrite proves a
// RegisterCompareAndSwap whose expected record was replaced by another
// writer before Commit is refused, and the other writer's record stays.
func TestUnitOfWork_CompareAndSwapLosesToConcurrentWrite(t *testing.T) {
	ctx := context.Background()
	store, users, names := guardedTestDAOs(t)

	if err := users.Save(ctx, &TestEntity{ID: 1, Name: "v1"}); err != nil {
		t.Fatalf("Save (seed): %v", err)
	}
	read, err := users.Get(ctx, 1)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	uow := NewUnitOfWork(store)
	if err := RegisterCompareAndSwap(uow, users, read, &TestEntity{ID: 1, Name: "mine"}); err != nil {
		t.Fatalf("RegisterCompareAndSwap: %v", err)
	}
	if err := RegisterSave(uow, names, &TestEntity{ID: 2, Name: "mine"}); err != nil {
		t.Fatalf("RegisterSave: %v", err)
	}

	// The concurrent writer lands between the read and the commit.
	if err := users.Save(ctx, &TestEntity{ID: 1, Name: "theirs"}); err != nil {
		t.Fatalf("Save (concurrent): %v", err)
	}

	requireGuardRefused(t, uow.Commit(ctx))
	requireName(t, users, 1, "theirs")
	requireAbsent(t, names, 2)

	// With the record unchanged since the read, the same swap applies.
	current, err := users.Get(ctx, 1)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	uow = NewUnitOfWork(store)
	if err := RegisterCompareAndSwap(uow, users, current, &TestEntity{ID: 1, Name: "mine"}); err != nil {
		t.Fatalf("RegisterCompareAndSwap: %v", err)
	}
	if err := uow.Commit(ctx); err != nil {
		t.Fatalf("Commit (unchanged): %v", err)
	}
	requireName(t, users, 1, "mine")
}

// TestUnitOfWork_DeleteIfMatchKeepsChangedRecord proves a
// RegisterDeleteIfMatch of a record that changed since it was read deletes
// nothing, and one of the record as stored deletes it.
func TestUnitOfWork_DeleteIfMatchKeepsChangedRecord(t *testing.T) {
	ctx := context.Background()
	store, users, _ := guardedTestDAOs(t)

	if err := users.Save(ctx, &TestEntity{ID: 1, Name: "v1"}); err != nil {
		t.Fatalf("Save (seed): %v", err)
	}
	stale, err := users.Get(ctx, 1)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if err := users.Save(ctx, &TestEntity{ID: 1, Name: "v2"}); err != nil {
		t.Fatalf("Save (change): %v", err)
	}

	uow := NewUnitOfWork(store)
	if err := RegisterDeleteIfMatch(uow, users, stale); err != nil {
		t.Fatalf("RegisterDeleteIfMatch: %v", err)
	}
	requireGuardRefused(t, uow.Commit(ctx))
	requireName(t, users, 1, "v2")

	current, err := users.Get(ctx, 1)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	uow = NewUnitOfWork(store)
	if err := RegisterDeleteIfMatch(uow, users, current); err != nil {
		t.Fatalf("RegisterDeleteIfMatch: %v", err)
	}
	if err := uow.Commit(ctx); err != nil {
		t.Fatalf("Commit (matching): %v", err)
	}
	requireAbsent(t, users, 1)
}

// TestUnitOfWork_OneRefusalWritesNothing proves one failed condition
// refuses the whole batch across entity types: the creates, replaces and
// deletes beside it, guarded or not, write nothing.
func TestUnitOfWork_OneRefusalWritesNothing(t *testing.T) {
	ctx := context.Background()
	store, users, names := guardedTestDAOs(t)

	if err := users.Save(ctx, &TestEntity{ID: 1, Name: "old"}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if err := users.Save(ctx, &TestEntity{ID: 2, Name: "doomed"}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if err := names.Save(ctx, &TestEntity{ID: 9, Name: "taken"}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	old, err := users.Get(ctx, 1)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	uow := NewUnitOfWork(store)
	steps := []error{
		RegisterCompareAndSwap(uow, users, old, &TestEntity{ID: 1, Name: "new"}),
		RegisterSaveIfAbsent(uow, users, &TestEntity{ID: 3, Name: "created"}),
		RegisterDelete(uow, users, &TestEntity{ID: 2}),
		RegisterSave(uow, names, &TestEntity{ID: 10, Name: "free"}),
		RegisterSaveIfAbsent(uow, names, &TestEntity{ID: 9, Name: "mine"}), // refused: taken
	}
	for i, err := range steps {
		if err != nil {
			t.Fatalf("register step %d: %v", i, err)
		}
	}

	requireGuardRefused(t, uow.Commit(ctx))
	requireName(t, users, 1, "old")
	requireName(t, users, 2, "doomed")
	requireAbsent(t, users, 3)
	requireAbsent(t, names, 10)
	requireName(t, names, 9, "taken")
}

// TestUnitOfWork_SecondOperationOnGuardedKeyRefused proves any second
// operation on a key that already carries a condition is refused when it is
// registered, and is not queued.
func TestUnitOfWork_SecondOperationOnGuardedKeyRefused(t *testing.T) {
	store, users, _ := guardedTestDAOs(t)

	uow := NewUnitOfWork(store)
	if err := RegisterSaveIfAbsent(uow, users, &TestEntity{ID: 1, Name: "a"}); err != nil {
		t.Fatalf("RegisterSaveIfAbsent: %v", err)
	}

	second := map[string]error{
		"RegisterSave":           RegisterSave(uow, users, &TestEntity{ID: 1, Name: "b"}),
		"RegisterDelete":         RegisterDelete(uow, users, &TestEntity{ID: 1}),
		"RegisterSaveIfAbsent":   RegisterSaveIfAbsent(uow, users, &TestEntity{ID: 1, Name: "c"}),
		"RegisterCompareAndSwap": RegisterCompareAndSwap(uow, users, &TestEntity{ID: 1, Name: "a"}, &TestEntity{ID: 1, Name: "d"}),
		"RegisterDeleteIfMatch":  RegisterDeleteIfMatch(uow, users, &TestEntity{ID: 1, Name: "a"}),
	}
	for name, err := range second {
		var invalid InvalidConditionError
		if !errors.As(err, &invalid) {
			t.Errorf("%s on a guarded key = %v (%T), want InvalidConditionError", name, err, err)
		}
	}
	if uow.Len() != 1 {
		t.Fatalf("Len = %d, want 1 (refused operations are not queued)", uow.Len())
	}

	// An unguarded key stays open to more than one operation.
	if err := RegisterSave(uow, users, &TestEntity{ID: 2, Name: "x"}); err != nil {
		t.Fatalf("RegisterSave(2): %v", err)
	}
	if err := RegisterDelete(uow, users, &TestEntity{ID: 2}); err != nil {
		t.Fatalf("RegisterDelete(2): %v", err)
	}
}

// TestUnitOfWork_RefusalNamesTheCondition proves the refusal names the
// entity type, ID and condition of the operation whose condition failed.
func TestUnitOfWork_RefusalNamesTheCondition(t *testing.T) {
	ctx := context.Background()
	store, users, names := guardedTestDAOs(t)

	if err := users.Save(ctx, &TestEntity{ID: 1, Name: "v1"}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if err := names.Save(ctx, &TestEntity{ID: 5, Name: "taken"}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	current, err := users.Get(ctx, 1)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	cases := []struct {
		name     string
		register func(uow *UnitOfWork) error
		want     GuardRefusedError
	}{
		{
			name: "absent",
			register: func(uow *UnitOfWork) error {
				if err := RegisterCompareAndSwap(uow, users, current, &TestEntity{ID: 1, Name: "v2"}); err != nil {
					return err
				}
				return RegisterSaveIfAbsent(uow, names, &TestEntity{ID: 5, Name: "mine"})
			},
			want: GuardRefusedError{EntityType: "names", ID: 5, Condition: "absent"},
		},
		{
			name: "matches",
			register: func(uow *UnitOfWork) error {
				if err := RegisterSaveIfAbsent(uow, names, &TestEntity{ID: 6, Name: "free"}); err != nil {
					return err
				}
				return RegisterDeleteIfMatch(uow, users, &TestEntity{ID: 1, Name: "stale"})
			},
			want: GuardRefusedError{EntityType: "users", ID: 1, Condition: "matches"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			uow := NewUnitOfWork(store)
			if err := tc.register(uow); err != nil {
				t.Fatalf("register: %v", err)
			}
			err := uow.Commit(ctx)
			refused := requireGuardRefused(t, err)
			if *refused != tc.want {
				t.Fatalf("refusal = %+v, want %+v", *refused, tc.want)
			}
			if err.Error() == (&GuardRefusedError{}).Error() {
				t.Fatalf("refusal message %q does not name the condition", err)
			}
		})
	}
}

// TestUnitOfWork_GuardedRefusedWithoutAtomicBatch proves a guarded
// operation over a store without an atomic multi-key write is refused with
// *AtomicBatchUnsupportedError and writes nothing.
func TestUnitOfWork_GuardedRefusedWithoutAtomicBatch(t *testing.T) {
	store := newMemoryKVStore()
	users, err := New[*TestEntity](store, "users", func() *TestEntity { return &TestEntity{} })
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	uow := NewUnitOfWork(store)
	if err := RegisterSaveIfAbsent(uow, users, &TestEntity{ID: 1, Name: "a"}); err != nil {
		t.Fatalf("RegisterSaveIfAbsent: %v", err)
	}
	var unsupported *AtomicBatchUnsupportedError
	if err := uow.Commit(context.Background()); !errors.As(err, &unsupported) {
		t.Fatalf("Commit = %v (%T), want *AtomicBatchUnsupportedError", err, err)
	}
	requireAbsent(t, users, 1)
}
