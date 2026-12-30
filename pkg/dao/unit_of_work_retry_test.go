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

// beforeBatchStore is a guarded memory store that runs before once, just
// before the next guarded batch write (a concurrent writer landing between
// Commit's read of a key and the batch), and after once, just after it (a
// concurrent writer landing between the refusal and Commit's reads).
type beforeBatchStore struct {
	*kvstoretest.GuardedMemoryStore
	before func()
	after  func()
}

func (s *beforeBatchStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if hook := s.before; hook != nil {
		s.before = nil
		hook()
	}
	applied, err := s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
	if hook := s.after; hook != nil {
		s.after = nil
		hook()
	}
	return applied, err
}

// TestUnitOfWork_RefusedCommitRestoresDerivedID proves a commit refused by
// an unrelated condition gives a derived save's entity back the ID it was
// registered with, so a retry with the same entity, after another entity
// took the derived ID, is refused as a collision and overwrites nothing.
func TestUnitOfWork_RefusedCommitRestoresDerivedID(t *testing.T) {
	ctx := context.Background()
	store := kvstoretest.NewGuardedMemoryStore()
	users, err := New[*TestEntity](store, "users", func() *TestEntity { return &TestEntity{} },
		WithIDGenerator(&collidingGenerator{fieldName: "Email", id: 42}))
	if err != nil {
		t.Fatalf("New(users): %v", err)
	}
	names, err := New[*TestEntity](store, "names", func() *TestEntity { return &TestEntity{} })
	if err != nil {
		t.Fatalf("New(names): %v", err)
	}
	if err := names.Save(ctx, &TestEntity{ID: 5, Name: "taken"}); err != nil {
		t.Fatalf("Save(name 5): %v", err)
	}

	bob := &TestEntity{Name: "bob", Email: "bob@example.com"}
	uow := NewUnitOfWork(store)
	if err := RegisterSave(uow, users, bob); err != nil {
		t.Fatalf("RegisterSave(bob): %v", err)
	}
	if bob.ID != 42 {
		t.Fatalf("bob.ID after RegisterSave = %d, want the derived 42", bob.ID)
	}
	if err := RegisterSaveIfAbsent(uow, names, &TestEntity{ID: 5, Name: "bob"}); err != nil {
		t.Fatalf("RegisterSaveIfAbsent(name 5): %v", err)
	}
	requireGuardRefused(t, uow.Commit(ctx))
	if bob.ID != 0 {
		t.Fatalf("bob.ID after the refused Commit = %d, want 0 (the ID it was registered with)", bob.ID)
	}
	requireAbsentUser(t, users, 42)

	if err := users.Save(ctx, &TestEntity{Name: "carol", Email: "carol@example.com"}); err != nil {
		t.Fatalf("Save(carol): %v", err)
	}
	retry := NewUnitOfWork(store)
	if err := RegisterSave(retry, users, bob); err != nil {
		t.Fatalf("RegisterSave(bob) retry: %v", err)
	}
	var collision *IDCollisionError
	if err := retry.Commit(ctx); !errors.As(err, &collision) || collision.ID != 42 {
		t.Fatalf("retry Commit = %v (%T), want *IDCollisionError{users, 42}", err, err)
	}
	requireName(t, users, 42, "carol")
	if bob.ID != 0 {
		t.Fatalf("bob.ID after the collision = %d, want 0", bob.ID)
	}
}

// TestUnitOfWork_RollbackRestoresDerivedID proves Rollback gives a derived
// save's entity back the ID it was registered with, and that a Rollback
// after a successful Commit leaves the written ID in place.
func TestUnitOfWork_RollbackRestoresDerivedID(t *testing.T) {
	ctx := context.Background()
	store := kvstoretest.NewGuardedMemoryStore()
	users, err := New[*TestEntity](store, "users", func() *TestEntity { return &TestEntity{} },
		WithIDGenerator(&collidingGenerator{fieldName: "Email", id: 42}))
	if err != nil {
		t.Fatalf("New(users): %v", err)
	}

	bob := &TestEntity{Name: "bob", Email: "bob@example.com"}
	uow := NewUnitOfWork(store)
	if err := RegisterSave(uow, users, bob); err != nil {
		t.Fatalf("RegisterSave(bob): %v", err)
	}
	uow.Rollback()
	if bob.ID != 0 {
		t.Fatalf("bob.ID after Rollback = %d, want 0", bob.ID)
	}

	committed := NewUnitOfWork(store)
	if err := RegisterSave(committed, users, bob); err != nil {
		t.Fatalf("RegisterSave(bob) again: %v", err)
	}
	if err := committed.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	committed.Rollback()
	if bob.ID != 42 {
		t.Fatalf("bob.ID after Commit then Rollback = %d, want the written 42", bob.ID)
	}
	requireName(t, users, 42, "bob")
}

// TestUnitOfWork_UnsupportedStoreRestoresDerivedID proves a Commit refused
// because the store has no atomic multi-key write gives a derived save's
// entity back the ID it was registered with.
func TestUnitOfWork_UnsupportedStoreRestoresDerivedID(t *testing.T) {
	store := kvstoretest.NewGuardedMemoryStore()
	users, err := New[*TestEntity](store, "users", func() *TestEntity { return &TestEntity{} },
		WithIDGenerator(&collidingGenerator{fieldName: "Email", id: 42}))
	if err != nil {
		t.Fatalf("New(users): %v", err)
	}
	bob := &TestEntity{Name: "bob", Email: "bob@example.com"}
	uow := NewUnitOfWork(plainOnlyStore{store})
	if err := RegisterSave(uow, users, bob); err != nil {
		t.Fatalf("RegisterSave(bob): %v", err)
	}
	var unsupported *AtomicBatchUnsupportedError
	if err := uow.Commit(context.Background()); !errors.As(err, &unsupported) {
		t.Fatalf("Commit = %v (%T), want *AtomicBatchUnsupportedError", err, err)
	}
	if bob.ID != 0 {
		t.Fatalf("bob.ID after the refused Commit = %d, want 0", bob.ID)
	}
}

// plainOnlyStore hides every capability of its store but kvstore.KVStore.
type plainOnlyStore struct{ kvstore.KVStore }

// TestUnitOfWork_MixedDerivedContentionNamesNoCondition proves a batch
// carrying an explicit condition in which only a deterministic save's own
// guard fails (a concurrent writer changed that record, keeping its natural
// key) returns *GuardRefusedError naming no condition -- no read after the
// refusal can tell that from a condition restored before the read -- and
// writes nothing.
func TestUnitOfWork_MixedDerivedContentionNamesNoCondition(t *testing.T) {
	ctx := context.Background()
	store := &beforeBatchStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	users, err := New[*TestEntity](store, "users", func() *TestEntity { return &TestEntity{} },
		WithIDGenerator(&collidingGenerator{fieldName: "Email", id: 42}))
	if err != nil {
		t.Fatalf("New(users): %v", err)
	}
	names, err := New[*TestEntity](store, "names", func() *TestEntity { return &TestEntity{} })
	if err != nil {
		t.Fatalf("New(names): %v", err)
	}
	if err := users.Save(ctx, &TestEntity{Name: "alice", Email: "alice@example.com"}); err != nil {
		t.Fatalf("Save(alice): %v", err)
	}
	taken := &TestEntity{ID: 5, Name: "taken"}
	if err := names.Save(ctx, taken); err != nil {
		t.Fatalf("Save(name 5): %v", err)
	}
	gUsers, err := extractGenericDAO(users)
	if err != nil {
		t.Fatalf("extractGenericDAO: %v", err)
	}
	concurrent, err := gUsers.codec.Marshal(&TestEntity{ID: 42, Name: "alice-concurrent", Email: "alice@example.com"})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	uow := NewUnitOfWork(store)
	if err := RegisterSave(uow, users, &TestEntity{Name: "alice2", Email: "alice@example.com"}); err != nil {
		t.Fatalf("RegisterSave(alice2): %v", err)
	}
	if err := RegisterCompareAndSwap(uow, names, taken, &TestEntity{ID: 5, Name: "renamed"}); err != nil {
		t.Fatalf("RegisterCompareAndSwap(name 5): %v", err)
	}
	store.before = func() {
		if err := store.GuardedMemoryStore.Put(ctx, gUsers.makeKey(42), concurrent); err != nil {
			t.Errorf("concurrent Put: %v", err)
		}
	}

	err = uow.Commit(ctx)
	if refused := requireGuardRefused(t, err); *refused != (GuardRefusedError{}) {
		t.Fatalf("Commit = %+v, want a *GuardRefusedError naming no condition (every condition reads as holding)", *refused)
	}
	var collision *IDCollisionError
	if errors.As(err, &collision) {
		t.Fatalf("Commit = %v, want *GuardRefusedError, not a collision (same natural key)", err)
	}
	requireName(t, users, 42, "alice-concurrent")
	requireName(t, names, 5, "taken")
}

// requireAbsentUser fails t unless d holds no record at id.
// notAppliedOnceStore is a guarded memory store whose next guarded batch
// write is refused with a kvstore.NotAppliedError, as a proposal refused
// during a leadership change is, and writes nothing.
// TestUnitOfWork_SaveIfAbsentRestoresGeneratedID proves a refused Commit
// and a Rollback give a RegisterSaveIfAbsent entity back the ID it was
// registered with, so a retry after its natural key changed derives the ID
// from the new key, not the old one.
// TestUnitOfWork_RestoredConditionStillGuardRefused proves a batch in which
// both an explicit condition and a deterministic save's own guard failed
// returns *GuardRefusedError even when a concurrent writer restores the
// explicit condition's record before Commit's reads after the refusal: the
// reads cannot show which guard the store refused, so they decide only the
// condition named, never whether the refusal is *GuardRefusedError.
func TestUnitOfWork_RestoredConditionStillGuardRefused(t *testing.T) {
	ctx := context.Background()
	store := &beforeBatchStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	users, err := New[*TestEntity](store, "users", func() *TestEntity { return &TestEntity{} },
		WithIDGenerator(&collidingGenerator{fieldName: "Email", id: 42}))
	if err != nil {
		t.Fatalf("New(users): %v", err)
	}
	names, err := New[*TestEntity](store, "names", func() *TestEntity { return &TestEntity{} })
	if err != nil {
		t.Fatalf("New(names): %v", err)
	}
	if err := users.Save(ctx, &TestEntity{Name: "alice", Email: "alice@example.com"}); err != nil {
		t.Fatalf("Save(alice): %v", err)
	}
	taken := &TestEntity{ID: 5, Name: "taken"}
	if err := names.Save(ctx, taken); err != nil {
		t.Fatalf("Save(name 5): %v", err)
	}
	gUsers, err := extractGenericDAO(users)
	if err != nil {
		t.Fatalf("extractGenericDAO(users): %v", err)
	}
	gNames, err := extractGenericDAO(names)
	if err != nil {
		t.Fatalf("extractGenericDAO(names): %v", err)
	}
	concurrentUser, err := gUsers.codec.Marshal(&TestEntity{ID: 42, Name: "alice-concurrent", Email: "alice@example.com"})
	if err != nil {
		t.Fatalf("Marshal(user): %v", err)
	}
	changedName, err := gNames.codec.Marshal(&TestEntity{ID: 5, Name: "changed"})
	if err != nil {
		t.Fatalf("Marshal(changed name): %v", err)
	}
	takenData, err := gNames.codec.Marshal(taken)
	if err != nil {
		t.Fatalf("Marshal(taken): %v", err)
	}

	uow := NewUnitOfWork(store)
	if err := RegisterSave(uow, users, &TestEntity{Name: "alice2", Email: "alice@example.com"}); err != nil {
		t.Fatalf("RegisterSave(alice2): %v", err)
	}
	if err := RegisterCompareAndSwap(uow, names, taken, &TestEntity{ID: 5, Name: "renamed"}); err != nil {
		t.Fatalf("RegisterCompareAndSwap(name 5): %v", err)
	}
	put := func(key string, value []byte) {
		if err := store.GuardedMemoryStore.Put(ctx, key, value); err != nil {
			t.Errorf("concurrent Put(%s): %v", key, err)
		}
	}
	store.before = func() {
		put(gUsers.makeKey(42), concurrentUser)
		put(gNames.makeKey(5), changedName)
	}
	store.after = func() { put(gNames.makeKey(5), takenData) }

	err = uow.Commit(ctx)
	requireGuardRefused(t, err)
	var collision *IDCollisionError
	if errors.As(err, &collision) {
		t.Fatalf("Commit = %v, want *GuardRefusedError, not a collision (same natural key)", err)
	}
	requireName(t, users, 42, "alice-concurrent")
	requireName(t, names, 5, "taken")
}

func TestUnitOfWork_SaveIfAbsentRestoresGeneratedID(t *testing.T) {
	for _, tc := range []struct {
		name    string
		abandon func(t *testing.T, uow *UnitOfWork, names GenericDAO[*TestEntity])
	}{
		{name: "refused commit", abandon: func(t *testing.T, uow *UnitOfWork, names GenericDAO[*TestEntity]) {
			if err := names.Save(context.Background(), &TestEntity{ID: 5, Name: "taken"}); err != nil {
				t.Fatalf("Save(name 5): %v", err)
			}
			if err := RegisterSaveIfAbsent(uow, names, &TestEntity{ID: 5, Name: "bob"}); err != nil {
				t.Fatalf("RegisterSaveIfAbsent(name 5): %v", err)
			}
			requireGuardRefused(t, uow.Commit(context.Background()))
		}},
		{name: "rollback", abandon: func(t *testing.T, uow *UnitOfWork, _ GenericDAO[*TestEntity]) {
			uow.Rollback()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store, users, names := guardedTestDAOs(t, WithIDGenerator(NewCryptoFieldHashGenerator("Email")))

			bob := &TestEntity{Name: "bob", Email: "old@example.com"}
			uow := NewUnitOfWork(store)
			if err := RegisterSaveIfAbsent(uow, users, bob); err != nil {
				t.Fatalf("RegisterSaveIfAbsent(bob): %v", err)
			}
			oldID := bob.ID
			if oldID == 0 {
				t.Fatal("RegisterSaveIfAbsent generated no ID")
			}
			tc.abandon(t, uow, names)
			if bob.ID != 0 {
				t.Fatalf("bob.ID after the unwritten unit of work = %d, want 0 (the ID it was registered with)", bob.ID)
			}

			bob.Email = "new@example.com"
			retry := NewUnitOfWork(store)
			if err := RegisterSaveIfAbsent(retry, users, bob); err != nil {
				t.Fatalf("RegisterSaveIfAbsent(bob) retry: %v", err)
			}
			if bob.ID == 0 || bob.ID == oldID {
				t.Fatalf("bob.ID on retry = %d, want one derived from the new natural key (old key gave %d)", bob.ID, oldID)
			}
			if err := retry.Commit(ctx); err != nil {
				t.Fatalf("retry Commit: %v", err)
			}
			requireAbsentUser(t, users, oldID)
			requireName(t, users, bob.ID, "bob")
		})
	}
}

type notAppliedOnceStore struct {
	*kvstoretest.GuardedMemoryStore
	refused bool
}

func (s *notAppliedOnceStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if !s.refused {
		s.refused = true
		return false, &kvstore.NotAppliedError{Err: errors.New("no leader to propose to")}
	}
	return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

// TestUnitOfWork_NotAppliedWriteRestoresDerivedID proves a Commit whose
// write the store proves was not applied (kvstore.NotAppliedError) returns
// that error and gives a derived save's entity back the ID it was
// registered with, so a retry with the same entity, after another entity
// took the derived ID, is refused as a collision and overwrites nothing.
func TestUnitOfWork_NotAppliedWriteRestoresDerivedID(t *testing.T) {
	ctx := context.Background()
	store := &notAppliedOnceStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	users, err := New[*TestEntity](store, "users", func() *TestEntity { return &TestEntity{} },
		WithIDGenerator(&collidingGenerator{fieldName: "Email", id: 42}))
	if err != nil {
		t.Fatalf("New(users): %v", err)
	}

	bob := &TestEntity{Name: "bob", Email: "bob@example.com"}
	uow := NewUnitOfWork(store)
	if err := RegisterSave(uow, users, bob); err != nil {
		t.Fatalf("RegisterSave(bob): %v", err)
	}
	if err := uow.Commit(ctx); !errors.Is(err, kvstore.ErrNotApplied) {
		t.Fatalf("Commit = %v (%T), want the store's kvstore.ErrNotApplied", err, err)
	}
	if bob.ID != 0 {
		t.Fatalf("bob.ID after a write proven not applied = %d, want 0 (the ID it was registered with)", bob.ID)
	}
	requireAbsentUser(t, users, 42)

	if err := users.Save(ctx, &TestEntity{Name: "carol", Email: "carol@example.com"}); err != nil {
		t.Fatalf("Save(carol): %v", err)
	}
	retry := NewUnitOfWork(store)
	if err := RegisterSave(retry, users, bob); err != nil {
		t.Fatalf("RegisterSave(bob) retry: %v", err)
	}
	var collision *IDCollisionError
	if err := retry.Commit(ctx); !errors.As(err, &collision) || collision.ID != 42 {
		t.Fatalf("retry Commit = %v (%T), want *IDCollisionError{users, 42}", err, err)
	}
	requireName(t, users, 42, "carol")
}

func requireAbsentUser(t *testing.T, d GenericDAO[*TestEntity], id uint64) {
	t.Helper()
	if _, err := d.Get(context.Background(), id); err == nil {
		t.Fatalf("Get(%d) found a record, want none (nothing written)", id)
	}
}
