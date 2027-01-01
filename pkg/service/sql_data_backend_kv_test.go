//go:build qrdb_sql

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

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	memorystorage "github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// Every method of BackendKVService that stores a value asks the node's check
// before it stores a SQL key, stores nothing when the check refuses, and asks
// nothing for an ordinary key.
func TestBackendKV_AsksBeforeItStoresASQLKey(t *testing.T) {
	ctx := context.Background()
	const sqlKey, sqlEntity = databaseCollationKey, "1:1"
	writes := map[string]struct {
		sql, plain string
		write      func(*BackendKVService, string) error
	}{
		"put": {sqlKey, "plain", func(s *BackendKVService, key string) error {
			return s.Put(ctx, key, []byte("v"))
		}},
		"put with mode": {sqlKey, "plain", func(s *BackendKVService, key string) error {
			return s.PutWithMode(ctx, key, []byte("v"), writemode.WALDurable)
		}},
		"put if absent": {sqlKey, "plain", func(s *BackendKVService, key string) error {
			_, err := s.PutIfAbsent(ctx, key, []byte("v"))
			return err
		}},
		"put entity": {"acme/shop/__tbl:" + sqlEntity, "acme/shop/plain/" + sqlEntity, func(s *BackendKVService, key string) error {
			entityType := key[:len("acme/shop")]
			_, err := s.PutEntity(ctx, &PutEntityRequest{EntityType: EntityType(entityType), ID: key[len(entityType)+1:], Data: []byte("v")})
			return err
		}},
	}
	for name, tc := range writes {
		t.Run(name, func(t *testing.T) {
			refusal := errors.New("not recorded")
			asked := 0
			check := func() error { asked++; return refusal }
			svc := NewNamedBackendKVService("lake", database.NewStandaloneBackend(memorystorage.NewStorage()), nil, check)

			if err := tc.write(svc, tc.plain); err != nil || asked != 0 {
				t.Fatalf("ordinary key: err %v, asked %d times; want a write that asks nothing", err, asked)
			}
			err := tc.write(svc, tc.sql)
			if !errors.Is(err, refusal) || !errors.Is(err, ErrNotStored) {
				t.Fatalf("refused SQL key: err %v; want the check's error marked ErrNotStored", err)
			}
			var notFound *KeyNotFoundError
			if _, err := svc.Get(ctx, tc.sql); !errors.As(err, &notFound) {
				t.Fatalf("Get of the refused key: %v; want *KeyNotFoundError", err)
			}
			refusal = nil
			if err := tc.write(svc, tc.sql); err != nil || asked != 2 {
				t.Fatalf("admitted SQL key: err %v, asked %d times; want stored after the second ask", err, asked)
			}
		})
	}
}

// A compare-and-swap of a SQL key asks when it replaces the stored value and
// not when it finds another one, or none.
func TestBackendKV_SwapAsksOnlyWhenItStores(t *testing.T) {
	ctx := context.Background()
	backend := database.NewStandaloneBackend(memorystorage.NewStorage())
	asked := 0
	svc := NewNamedBackendKVService("lake", backend, nil, func() error { asked++; return nil })

	if swapped, err := svc.CompareAndSwap(ctx, databaseCollationKey, []byte("old"), []byte("new")); swapped || err != nil || asked != 0 {
		t.Fatalf("swap of an absent key = %v, %v, asked %d times; want false, nil, 0", swapped, err, asked)
	}
	if err := backend.Put(ctx, []byte(databaseCollationKey), []byte("old")); err != nil {
		t.Fatal(err)
	}
	if swapped, err := svc.CompareAndSwap(ctx, databaseCollationKey, []byte("other"), []byte("new")); swapped || err != nil || asked != 0 {
		t.Fatalf("swap of another value = %v, %v, asked %d times; want false, nil, 0", swapped, err, asked)
	}
	if swapped, err := svc.CompareAndSwap(ctx, databaseCollationKey, []byte("old"), []byte("new")); !swapped || err != nil || asked != 1 {
		t.Fatalf("matching swap = %v, %v, asked %d times; want true, nil, 1", swapped, err, asked)
	}
}
