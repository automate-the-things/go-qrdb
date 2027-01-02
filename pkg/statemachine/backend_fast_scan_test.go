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

//go:build codec_json && raft

package statemachine

import (
	"bytes"
	"testing"
)

// ---------------------------------------------------------------------------
// FastBackend.Scan
// ---------------------------------------------------------------------------

func TestFastBackend_Scan_CacheOnly(t *testing.T) {
	store := newMemStorage()
	b := NewFastBackend(1, 1, store, nil)
	defer func() { _ = b.Close() }()

	_ = b.Put([]byte("scan/a"), []byte("va"))
	_ = b.Put([]byte("scan/b"), []byte("vb"))
	_ = b.Put([]byte("other/x"), []byte("vx"))
	b.wg.Wait()

	// Take the keys out of the storage, so only the cache can answer.
	_ = store.Delete([]byte("scan/a"))
	_ = store.Delete([]byte("scan/b"))

	m, err := b.Scan([]byte("scan/"), 0)
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	if len(m) != 2 {
		t.Fatalf("expected 2 entries, got %d", len(m))
	}
	if string(m["scan/a"]) != "va" {
		t.Fatalf("expected 'va', got %q", m["scan/a"])
	}
	if string(m["scan/b"]) != "vb" {
		t.Fatalf("expected 'vb', got %q", m["scan/b"])
	}
}

func TestFastBackend_Scan_StorageFallback(t *testing.T) {
	store := newMemStorage()
	// Pre-populate storage directly (simulates data that was written before the cache).
	_ = store.Set([]byte("stored/c"), []byte("vc"))
	_ = store.Set([]byte("stored/d"), []byte("vd"))

	b := NewFastBackend(1, 1, store, nil)
	defer func() { _ = b.Close() }()

	// Also add one key via cache.
	_ = b.Put([]byte("stored/e"), []byte("ve"))
	b.wg.Wait()

	m, err := b.Scan([]byte("stored/"), 0)
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	if len(m) != 3 {
		t.Fatalf("expected 3 entries (2 from storage + 1 from cache), got %d", len(m))
	}
}

func TestFastBackend_Scan_WithLimit(t *testing.T) {
	store := newMemStorage()
	b := NewFastBackend(1, 1, store, nil)
	defer func() { _ = b.Close() }()

	for i := 0; i < 10; i++ {
		key := []byte("limited/" + string(rune('a'+i)))
		_ = b.Put(key, []byte("v"))
	}
	b.wg.Wait()

	m, err := b.Scan([]byte("limited/"), 4)
	if err != nil {
		t.Fatalf("Scan with limit failed: %v", err)
	}
	if len(m) != 4 {
		t.Fatalf("expected exactly 4 of the 10 entries, got %d", len(m))
	}
}

func TestFastBackend_Scan_TombstonedKeysExcluded(t *testing.T) {
	store := newMemStorage()
	b := NewFastBackend(1, 1, store, nil)
	defer func() { _ = b.Close() }()

	_ = b.Put([]byte("ts/a"), []byte("va"))
	_ = b.Put([]byte("ts/b"), []byte("vb"))
	b.wg.Wait()

	// Delete ts/a via cache tombstone.
	_ = b.Delete([]byte("ts/a"))
	b.wg.Wait()

	// Put the key back in the storage, so only the tombstone can hide it.
	_ = store.Set([]byte("ts/a"), []byte("va"))

	m, err := b.Scan([]byte("ts/"), 0)
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	if _, ok := m["ts/a"]; ok {
		t.Fatal("expected tombstoned key ts/a to be excluded from scan")
	}
	if string(m["ts/b"]) != "vb" {
		t.Fatalf("expected 'vb', got %q", m["ts/b"])
	}
}

func TestFastBackend_Scan_EmptyPrefix(t *testing.T) {
	store := newMemStorage()
	b := NewFastBackend(1, 1, store, nil)
	defer func() { _ = b.Close() }()

	_ = b.Put([]byte("a"), []byte("va"))
	_ = b.Put([]byte("b"), []byte("vb"))
	b.wg.Wait()

	// Empty prefix should return all keys.
	m, err := b.Scan([]byte(""), 0)
	if err != nil {
		t.Fatalf("Scan with empty prefix failed: %v", err)
	}
	if len(m) != 2 || string(m["a"]) != "va" || string(m["b"]) != "vb" {
		t.Fatalf("expected exactly a=va and b=vb, got %q", m)
	}
}

// ---------------------------------------------------------------------------
// FastBackend.RecoverSnapshot replaces the content of the storage: a key that
// was stored before the recovery is gone, and the snapshot's keys are there.
// ---------------------------------------------------------------------------

func TestFastBackend_RecoverSnapshot_ClearsStorage(t *testing.T) {
	// Source backend: write some data and snapshot it.
	srcStore := newMemStorage()
	src := NewFastBackend(1, 1, srcStore, nil)
	defer func() { _ = src.Close() }()

	_ = src.Put([]byte("clear/x"), []byte("vx"))
	_ = src.Put([]byte("clear/y"), []byte("vy"))
	src.wg.Wait()

	var buf bytes.Buffer
	stopper := make(chan struct{})
	if err := src.SaveSnapshot(&buf, stopper); err != nil {
		t.Fatalf("SaveSnapshot failed: %v", err)
	}

	// Target backend: pre-populate storage with a key that should be cleared.
	tgtStore := newMemStorage()
	_ = tgtStore.Set([]byte("stale/z"), []byte("stale"))
	tgt := NewFastBackend(2, 2, tgtStore, nil)
	defer func() { _ = tgt.Close() }()

	if err := tgt.RecoverSnapshot(&buf, stopper); err != nil {
		t.Fatalf("RecoverSnapshot failed: %v", err)
	}
	tgt.wg.Wait()

	// The stale key should have been removed by clearStorage.
	val, err := tgt.Get([]byte("stale/z"))
	if err != nil {
		t.Fatalf("Get stale key failed: %v", err)
	}
	if val != nil {
		t.Fatalf("expected stale key to be cleared, got %q", val)
	}

	// Recovered keys should be present.
	for _, key := range []string{"clear/x", "clear/y"} {
		v, err := tgt.Get([]byte(key))
		if err != nil {
			t.Fatalf("Get(%s) failed: %v", key, err)
		}
		if v == nil {
			t.Fatalf("expected key %s to be present after recovery", key)
		}
	}
}
