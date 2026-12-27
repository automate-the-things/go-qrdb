//go:build !integration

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

package metrics

import (
	"testing"
)

// TestNewCounter_CacheHitWrongType exercises the type assertion failure path
// inside NewCounter by manually injecting an incorrect type into the metric cache
// for a key, then calling NewCounter with matching opts. This covers the second
// type-assertion-fail branch, which registers a new counter.
func TestNewCounter_CacheHitWrongType(t *testing.T) {
	freshRegistry(t)

	key := "counter:coverage:wrongtype:test_total"

	// Inject a non-Counter value into the cache for this key.
	metricCacheMu.Lock()
	metricCache[key] = "not-a-counter"
	metricCacheMu.Unlock()

	// NewCounter should see the cache hit but fail the type assertion,
	// and fall through to register a new counter.
	c := NewCounter(CounterOpts{
		Namespace: "coverage",
		Subsystem: "wrongtype",
		Name:      "test_total",
		Help:      "wrong type cache test",
	})
	if c == nil {
		t.Fatal("NewCounter returned nil after wrong-type cache entry")
	}
	c.Inc()
	if counterValue(c.counter) != 1 {
		t.Errorf("expected counter value 1, got %v", counterValue(c.counter))
	}
}
