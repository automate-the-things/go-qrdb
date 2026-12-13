//go:build qrdb_vector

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

package embedding

import (
	"errors"
	"fmt"
	"sync"
	"testing"
)

func mustCache(t *testing.T, capacity int) *Cache {
	t.Helper()
	c, err := NewCache(capacity)
	if err != nil {
		t.Fatalf("NewCache(%d): %v", capacity, err)
	}
	return c
}

// ---------------------------------------------------------------------------
// Constructor tests
// ---------------------------------------------------------------------------

func TestNewCache_ValidCapacity(t *testing.T) {
	c, err := NewCache(10)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if c == nil {
		t.Fatal("expected non-nil cache")
	}
}

func TestNewCache_ZeroCapacity(t *testing.T) {
	_, err := NewCache(0)
	if err == nil {
		t.Fatal("expected error for capacity=0")
	}
	var capErr *CacheCapacityError
	if !errors.As(err, &capErr) {
		t.Errorf("expected CacheCapacityError, got %T: %v", err, err)
	}
	if capErr.Capacity != 0 {
		t.Errorf("expected Capacity=0, got %d", capErr.Capacity)
	}
}

// ---------------------------------------------------------------------------
// Get / Put tests
// ---------------------------------------------------------------------------

func TestCache_PutAndGet_Hit(t *testing.T) {
	c := mustCache(t, 10)
	vec := []float32{0.1, 0.2, 0.3}
	c.Put("tenant-a", "p", "m1", "hello", vec)

	got, ok := c.Get("tenant-a", "p", "m1", "hello")
	if !ok {
		t.Fatal("expected cache hit")
	}
	if len(got) != len(vec) {
		t.Fatalf("expected %d dims, got %d", len(vec), len(got))
	}
	for i, v := range vec {
		if got[i] != v {
			t.Errorf("dim[%d]: expected %f, got %f", i, v, got[i])
		}
	}
}

func TestCache_Get_Miss(t *testing.T) {
	c := mustCache(t, 10)
	got, ok := c.Get("tenant-a", "p", "m1", "nonexistent")
	if ok {
		t.Error("expected cache miss")
	}
	if got != nil {
		t.Error("expected nil embedding on miss")
	}
}

func TestCache_ModelKeyIsolation(t *testing.T) {
	c := mustCache(t, 10)
	c.Put("tenant-a", "p", "model-a", "text", []float32{1.0})
	c.Put("tenant-a", "p", "model-b", "text", []float32{2.0})

	a, ok := c.Get("tenant-a", "p", "model-a", "text")
	if !ok || a[0] != 1.0 {
		t.Error("model-a entry incorrect")
	}
	b, ok := c.Get("tenant-a", "p", "model-b", "text")
	if !ok || b[0] != 2.0 {
		t.Error("model-b entry incorrect")
	}
}

// TestCache_ProviderKeyIsolation proves two providers serving the same model
// name never answer each other's lookups (#2095): a shared entry would return
// one provider's vector space for the other.
func TestCache_ProviderKeyIsolation(t *testing.T) {
	c := mustCache(t, 10)
	c.Put("tenant-a", "openai", "m", "text", []float32{1.0})
	c.Put("tenant-a", "ollama", "m", "text", []float32{2.0})

	if cacheKey("tenant-a", "openai", "m", "text") == cacheKey("tenant-a", "ollama", "m", "text") {
		t.Fatal("two providers share one cache key")
	}
	a, ok := c.Get("tenant-a", "openai", "m", "text")
	if !ok || a[0] != 1.0 {
		t.Errorf("openai entry = %v, %v; want [1], true", a, ok)
	}
	b, ok := c.Get("tenant-a", "ollama", "m", "text")
	if !ok || b[0] != 2.0 {
		t.Errorf("ollama entry = %v, %v; want [2], true", b, ok)
	}
	if got := c.Stats().Size; got != 2 {
		t.Errorf("Size = %d, want 2 (one entry per provider)", got)
	}
}


// TestCache_ProviderKeyIsolation_EmbeddedNUL: fields are length-prefixed, so
// a NUL inside one field cannot shift bytes into the next. Provider "a\x00b"
// with model "c" and provider "a" with model "b\x00c" are different keys.
func TestCache_ProviderKeyIsolation_EmbeddedNUL(t *testing.T) {
	c := mustCache(t, 10)
	c.Put("tenant-a", "a\x00b", "c", "text", []float32{1.0})

	if cacheKey("tenant-a", "a\x00b", "c", "text") == cacheKey("tenant-a", "a", "b\x00c", "text") {
		t.Fatal("an embedded NUL moved bytes between provider and model in the key")
	}
	if v, ok := c.Get("tenant-a", "a", "b\x00c", "text"); ok {
		t.Fatalf("provider \"a\" model \"b\\x00c\" read the entry stored for provider \"a\\x00b\": %v", v)
	}
	c.Put("tenant-a", "a", "b\x00c", "text", []float32{2.0})
	if got := c.Stats().Size; got != 2 {
		t.Errorf("Size = %d, want 2 (one entry per provider/model pair)", got)
	}
}

// TestCache_TenantKeyIsolation proves an entry one tenant stored never
// answers another tenant's lookup for the same model and text (#2014,
// ruling 1350): a shared entry would be a cross-tenant oracle.
func TestCache_TenantKeyIsolation(t *testing.T) {
	c := mustCache(t, 10)
	c.Put("tenant-a", "p", "m", "secret text", []float32{1.0})

	if _, ok := c.Get("tenant-b", "p", "m", "secret text"); ok {
		t.Fatal("tenant-b read an entry tenant-a stored")
	}
	if cacheKey("tenant-a", "p", "m", "secret text") == cacheKey("tenant-b", "p", "m", "secret text") {
		t.Fatal("two tenants share one cache key")
	}

	c.Put("tenant-b", "p", "m", "secret text", []float32{2.0})
	a, ok := c.Get("tenant-a", "p", "m", "secret text")
	if !ok || a[0] != 1.0 {
		t.Errorf("tenant-a entry = %v, %v; want [1], true", a, ok)
	}
	b, ok := c.Get("tenant-b", "p", "m", "secret text")
	if !ok || b[0] != 2.0 {
		t.Errorf("tenant-b entry = %v, %v; want [2], true", b, ok)
	}
	if got := c.Stats().Size; got != 2 {
		t.Errorf("Size = %d, want 2 (one entry per tenant)", got)
	}
}

func TestCache_Update_ExistingEntry(t *testing.T) {
	c := mustCache(t, 10)
	c.Put("tenant-a", "p", "m", "k", []float32{1.0})
	c.Put("tenant-a", "p", "m", "k", []float32{9.9}) // update

	got, ok := c.Get("tenant-a", "p", "m", "k")
	if !ok {
		t.Fatal("expected hit after update")
	}
	if got[0] != 9.9 {
		t.Errorf("expected updated value 9.9, got %f", got[0])
	}
	// Size should still be 1.
	if c.Stats().Size != 1 {
		t.Errorf("expected size=1 after update, got %d", c.Stats().Size)
	}
}

// ---------------------------------------------------------------------------
// LRU eviction tests
// ---------------------------------------------------------------------------

func TestCache_LRUEviction_AtCapacity(t *testing.T) {
	c := mustCache(t, 3)
	c.Put("tenant-a", "p", "m", "a", []float32{1})
	c.Put("tenant-a", "p", "m", "b", []float32{2})
	c.Put("tenant-a", "p", "m", "c", []float32{3})

	// "a" is LRU; inserting "d" must evict "a".
	c.Put("tenant-a", "p", "m", "d", []float32{4})

	if _, ok := c.Get("tenant-a", "p", "m", "a"); ok {
		t.Error("expected 'a' to be evicted")
	}
	if _, ok := c.Get("tenant-a", "p", "m", "d"); !ok {
		t.Error("expected 'd' to be present")
	}
}

func TestCache_LRUEviction_PromotesOnGet(t *testing.T) {
	c := mustCache(t, 3)
	c.Put("tenant-a", "p", "m", "a", []float32{1})
	c.Put("tenant-a", "p", "m", "b", []float32{2})
	c.Put("tenant-a", "p", "m", "c", []float32{3})

	// Access "a" to promote it; "b" becomes LRU.
	c.Get("tenant-a", "p", "m", "a")

	// Adding "d" should evict "b", not "a".
	c.Put("tenant-a", "p", "m", "d", []float32{4})

	if _, ok := c.Get("tenant-a", "p", "m", "b"); ok {
		t.Error("expected 'b' to be evicted after 'a' was promoted")
	}
	if _, ok := c.Get("tenant-a", "p", "m", "a"); !ok {
		t.Error("expected 'a' to still be present after promotion")
	}
}

func TestCache_LRUEviction_EvictionCounter(t *testing.T) {
	c := mustCache(t, 2)
	c.Put("tenant-a", "p", "m", "a", []float32{1})
	c.Put("tenant-a", "p", "m", "b", []float32{2})
	c.Put("tenant-a", "p", "m", "c", []float32{3}) // evicts "a"
	c.Put("tenant-a", "p", "m", "d", []float32{4}) // evicts "b"

	stats := c.Stats()
	if stats.Evictions != 2 {
		t.Errorf("expected 2 evictions, got %d", stats.Evictions)
	}
}

// ---------------------------------------------------------------------------
// Stats tests
// ---------------------------------------------------------------------------

func TestCache_Stats_HitsAndMisses(t *testing.T) {
	c := mustCache(t, 10)
	c.Put("tenant-a", "p", "m", "k", []float32{1})

	c.Get("tenant-a", "p", "m", "k")    // hit
	c.Get("tenant-a", "p", "m", "k")    // hit
	c.Get("tenant-a", "p", "m", "nope") // miss

	stats := c.Stats()
	if stats.Hits != 2 {
		t.Errorf("expected 2 hits, got %d", stats.Hits)
	}
	if stats.Misses != 1 {
		t.Errorf("expected 1 miss, got %d", stats.Misses)
	}
	if stats.Size != 1 {
		t.Errorf("expected size=1, got %d", stats.Size)
	}
}

func TestCache_Stats_AfterClear(t *testing.T) {
	c := mustCache(t, 10)
	c.Put("tenant-a", "p", "m", "k", []float32{1})
	c.Get("tenant-a", "p", "m", "k")
	c.Clear()

	stats := c.Stats()
	if stats.Hits != 0 || stats.Misses != 0 || stats.Evictions != 0 || stats.Size != 0 {
		t.Errorf("expected all zeros after Clear, got %+v", stats)
	}
}

// ---------------------------------------------------------------------------
// Clear tests
// ---------------------------------------------------------------------------

func TestCache_Clear_RemovesAllEntries(t *testing.T) {
	c := mustCache(t, 10)
	for i := 0; i < 5; i++ {
		c.Put("tenant-a", "p", "m", fmt.Sprintf("k%d", i), []float32{float32(i)})
	}
	c.Clear()

	for i := 0; i < 5; i++ {
		if _, ok := c.Get("tenant-a", "p", "m", fmt.Sprintf("k%d", i)); ok {
			t.Errorf("expected key k%d to be gone after Clear", i)
		}
	}
	if c.Stats().Size != 0 {
		t.Errorf("expected size=0 after Clear, got %d", c.Stats().Size)
	}
}

// ---------------------------------------------------------------------------
// Concurrency test
// ---------------------------------------------------------------------------

func TestCache_ConcurrentReadWrite(t *testing.T) {
	c := mustCache(t, 50)
	const goroutines = 20
	const iterations = 100

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				key := fmt.Sprintf("g%d-k%d", g, i%10)
				c.Put("tenant-a", "p", "model", key, []float32{float32(i)})
				c.Get("tenant-a", "p", "model", key)
			}
		}()
	}
	wg.Wait()

	// Just verify the cache is in a consistent state (no panic, valid size).
	stats := c.Stats()
	if stats.Size < 0 || stats.Size > 50 {
		t.Errorf("unexpected cache size after concurrent access: %d", stats.Size)
	}
}
