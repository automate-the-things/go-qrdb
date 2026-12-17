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
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// failAfterCodec marshals through inner for its first ok calls, then fails
// every call after them: it drives the second Marshal of
// RegisterCompareAndSwap (next) after the first (expected) succeeded.
type failAfterCodec[E any] struct {
	inner Codec[E]
	ok    int
	calls int
}

func (c *failAfterCodec[E]) Marshal(e E) ([]byte, error) {
	c.calls++
	if c.calls > c.ok {
		return nil, errors.New("marshal failed")
	}
	return c.inner.Marshal(e)
}

func (c *failAfterCodec[E]) Unmarshal(data []byte, e *E) error { return c.inner.Unmarshal(data, e) }
func (c *failAfterCodec[E]) Type() CodecType                   { return c.inner.Type() }

// getFailingStore is a guarded memory store whose Get fails once failGet is
// set, so the read Commit makes after a refusal cannot tell which condition
// failed.
type getFailingStore struct {
	*kvstoretest.GuardedMemoryStore
	failGet atomic.Bool
}

func (s *getFailingStore) Get(ctx context.Context, key string) ([]byte, error) {
	if s.failGet.Load() {
		return nil, errors.New("read failed")
	}
	return s.GuardedMemoryStore.Get(ctx, key)
}

// TestUnitOfWork_GuardedRegisterRefusesBadInput proves each guarded verb
// refuses, and queues nothing, on a closed unit of work, an ID it cannot
// guard, a DAO it cannot resolve, and an entity its codec cannot marshal.
func TestUnitOfWork_GuardedRegisterRefusesBadInput(t *testing.T) {
	store, users, _ := guardedTestDAOs(t)
	unsupported := unsupportedDAO[*TestEntity]{}

	t.Run("Closed", func(t *testing.T) {
		uow := NewUnitOfWork(store)
		uow.Rollback()
		e := &TestEntity{ID: 1, Name: "x"}
		for name, err := range map[string]error{
			"RegisterSaveIfAbsent":   RegisterSaveIfAbsent(uow, users, e),
			"RegisterCompareAndSwap": RegisterCompareAndSwap(uow, users, e, e),
			"RegisterDeleteIfMatch":  RegisterDeleteIfMatch(uow, users, e),
		} {
			var closed UnitOfWorkClosedError
			if !errors.As(err, &closed) || closed.Op != name {
				t.Errorf("%s on a closed unit of work = %v (%T), want UnitOfWorkClosedError{Op: %q}", name, err, err, name)
			}
		}
	})

	t.Run("InvalidID", func(t *testing.T) {
		uow := NewUnitOfWork(store)
		for name, err := range map[string]error{
			"RegisterCompareAndSwap mismatched IDs": RegisterCompareAndSwap(uow, users, &TestEntity{ID: 1}, &TestEntity{ID: 2}),
			"RegisterCompareAndSwap ID 0":           RegisterCompareAndSwap(uow, users, &TestEntity{}, &TestEntity{}),
			"RegisterDeleteIfMatch ID 0":            RegisterDeleteIfMatch(uow, users, &TestEntity{}),
		} {
			var invalid InvalidEntityIDError
			if !errors.As(err, &invalid) || invalid.EntityType != "users" {
				t.Errorf("%s = %v (%T), want InvalidEntityIDError for users", name, err, err)
			}
		}
		if uow.Len() != 0 {
			t.Errorf("UnitOfWork.Len() = %d after refused registrations, want 0", uow.Len())
		}
	})

	t.Run("UnsupportedDAO", func(t *testing.T) {
		uow := NewUnitOfWork(store)
		e := &TestEntity{ID: 1, Name: "x"}
		for name, err := range map[string]error{
			"RegisterSaveIfAbsent":   RegisterSaveIfAbsent[*TestEntity](uow, unsupported, e),
			"RegisterCompareAndSwap": RegisterCompareAndSwap[*TestEntity](uow, unsupported, e, e),
			"RegisterDeleteIfMatch":  RegisterDeleteIfMatch[*TestEntity](uow, unsupported, e),
		} {
			var invalid InvalidConfigError
			if !errors.As(err, &invalid) || invalid.Field != "dao" {
				t.Errorf("%s with an unsupported DAO = %v (%T), want InvalidConfigError{Field: dao}", name, err, err)
			}
		}
		if uow.Len() != 0 {
			t.Errorf("UnitOfWork.Len() = %d after refused registrations, want 0", uow.Len())
		}
	})

	t.Run("MarshalError", func(t *testing.T) {
		gDAO := users.(*genericDAO[*TestEntity])
		inner := gDAO.codec
		t.Cleanup(func() { gDAO.codec = inner })

		uow := NewUnitOfWork(store)
		e := &TestEntity{ID: 1, Name: "x"}
		cases := []struct {
			name string
			ok   int
			call func() error
		}{
			{"RegisterSaveIfAbsent", 0, func() error { return RegisterSaveIfAbsent(uow, users, e) }},
			{"RegisterCompareAndSwap expected", 0, func() error { return RegisterCompareAndSwap(uow, users, e, e) }},
			{"RegisterCompareAndSwap next", 1, func() error { return RegisterCompareAndSwap(uow, users, e, e) }},
			{"RegisterDeleteIfMatch", 0, func() error { return RegisterDeleteIfMatch(uow, users, e) }},
		}
		for _, tc := range cases {
			gDAO.codec = &failAfterCodec[*TestEntity]{inner: inner, ok: tc.ok}
			var serErr SerializationFailedError
			if err := tc.call(); !errors.As(err, &serErr) || serErr.EntityType != "users" {
				t.Errorf("%s with a failing codec = %v (%T), want SerializationFailedError for users", tc.name, err, err)
			}
		}
		if uow.Len() != 0 {
			t.Errorf("UnitOfWork.Len() = %d after refused registrations, want 0", uow.Len())
		}
	})
}

// TestUnitOfWork_RefusalNamesDeletedRecord proves a compare-and-swap whose
// record another writer deleted before Commit is refused, names the record
// and the "matches" condition, and writes nothing.
func TestUnitOfWork_RefusalNamesDeletedRecord(t *testing.T) {
	ctx := context.Background()
	store, users, names := guardedTestDAOs(t)

	read := &TestEntity{ID: 4, Name: "v1"}
	if err := users.Save(ctx, read); err != nil {
		t.Fatalf("Save (seed): %v", err)
	}
	uow := NewUnitOfWork(store)
	if err := RegisterCompareAndSwap(uow, users, read, &TestEntity{ID: 4, Name: "v2"}); err != nil {
		t.Fatalf("RegisterCompareAndSwap: %v", err)
	}
	if err := RegisterSave(uow, names, &TestEntity{ID: 5, Name: "v2"}); err != nil {
		t.Fatalf("RegisterSave: %v", err)
	}
	if err := users.Delete(ctx, read); err != nil {
		t.Fatalf("Delete (concurrent): %v", err)
	}

	refused := requireGuardRefused(t, uow.Commit(ctx))
	if refused.EntityType != "users" || refused.ID != 4 || refused.Condition != guardConditionMatches {
		t.Fatalf("refusal = %+v, want users 4 %q", *refused, guardConditionMatches)
	}
	requireAbsent(t, users, 4)
	requireAbsent(t, names, 5)
}

// TestUnitOfWork_RefusalWithUnreadableRecord proves that when the read after
// a refusal fails, Commit still refuses with a *GuardRefusedError, naming no
// record it could not confirm, and writes nothing.
func TestUnitOfWork_RefusalWithUnreadableRecord(t *testing.T) {
	ctx := context.Background()
	store := &getFailingStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	users, err := New[*TestEntity](store, "users", func() *TestEntity { return &TestEntity{} })
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	read := &TestEntity{ID: 9, Name: "v1"}
	if err := users.Save(ctx, read); err != nil {
		t.Fatalf("Save (seed): %v", err)
	}
	uow := NewUnitOfWork(store)
	if err := RegisterCompareAndSwap(uow, users, read, &TestEntity{ID: 9, Name: "mine"}); err != nil {
		t.Fatalf("RegisterCompareAndSwap: %v", err)
	}
	if err := users.Save(ctx, &TestEntity{ID: 9, Name: "theirs"}); err != nil {
		t.Fatalf("Save (concurrent): %v", err)
	}

	store.failGet.Store(true)
	refused := requireGuardRefused(t, uow.Commit(ctx))
	if *refused != (GuardRefusedError{}) {
		t.Fatalf("refusal = %+v, want one naming no record (the read failed)", *refused)
	}
	store.failGet.Store(false)
	requireName(t, users, 9, "theirs")
}
