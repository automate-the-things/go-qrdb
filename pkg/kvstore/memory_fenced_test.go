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

package kvstore

import (
	"context"
	"errors"
	"testing"
)

func TestMemoryKVStore_PutIfAllAbsent_CreatesWhenAllAbsent(t *testing.T) {
	s := NewMemoryKVStore()
	created, err := s.PutIfAllAbsent(context.Background(), "meta/acme", []byte("v"), "tomb/acme")
	if err != nil || !created {
		t.Fatalf("PutIfAllAbsent = %v, %v; want true, nil", created, err)
	}
	got, _ := s.Get(context.Background(), "meta/acme")
	if string(got) != "v" {
		t.Fatalf("Get = %q; want v", got)
	}
}

func TestMemoryKVStore_PutIfAllAbsent_RefusedByAFence(t *testing.T) {
	s := NewMemoryKVStore()
	ctx := context.Background()
	if err := s.Put(ctx, "tomb/acme", []byte("retired")); err != nil {
		t.Fatal(err)
	}
	created, err := s.PutIfAllAbsent(ctx, "meta/acme", []byte("v"), "other", "tomb/acme")
	if err != nil || created {
		t.Fatalf("PutIfAllAbsent = %v, %v; want false, nil", created, err)
	}
	if got, _ := s.Get(ctx, "meta/acme"); got != nil {
		t.Fatal("a refused fenced create wrote the key")
	}
}

func TestMemoryKVStore_PutIfAllAbsent_RefusedByThePresentKey(t *testing.T) {
	s := NewMemoryKVStore()
	ctx := context.Background()
	if err := s.Put(ctx, "meta/acme", []byte("winner")); err != nil {
		t.Fatal(err)
	}
	created, err := s.PutIfAllAbsent(ctx, "meta/acme", []byte("loser"))
	if err != nil || created {
		t.Fatalf("PutIfAllAbsent = %v, %v; want false, nil", created, err)
	}
	if got, _ := s.Get(ctx, "meta/acme"); string(got) != "winner" {
		t.Fatalf("value = %q; the refused create overwrote it", got)
	}
}

func TestMemoryKVStore_PutIfAllAbsent_HonoursCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := NewMemoryKVStore().PutIfAllAbsent(ctx, "k", []byte("v")); !errors.Is(err, context.Canceled) {
		t.Fatalf("PutIfAllAbsent on a cancelled context = %v; want context.Canceled", err)
	}
}
