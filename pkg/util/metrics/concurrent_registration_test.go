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

//go:build !integration

package metrics

import (
	"sync"
	"testing"
)

// registerConcurrently calls register from many goroutines released at
// once, and fails the test with any panic one of them raised. Several nodes
// booting in one process build the same services at the same time, so two
// callers asking for the same metric concurrently is the ordinary case: both
// must get the one registered metric, and neither may panic with a duplicate
// registration.
// concurrentCallers is how many goroutines registerConcurrently starts.
const concurrentCallers = 64

func registerConcurrently(t *testing.T, register func()) {
	t.Helper()
	const callers = concurrentCallers
	start := make(chan struct{})
	panics := make(chan any, callers)
	var wg sync.WaitGroup
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					panics <- r
				}
			}()
			<-start
			register()
		}()
	}
	close(start)
	wg.Wait()
	close(panics)
	for r := range panics {
		t.Fatalf("concurrent registration of one metric panicked: %v", r)
	}
}

func Test_NewCounter_concurrentSameMetric(t *testing.T) {
	for range 20 {
		freshRegistry(t)
		registerConcurrently(t, func() {
			NewCounter(CounterOpts{Namespace: "test", Name: "concurrent_counter_total", Help: "h"}).Inc()
		})
		c := NewCounter(CounterOpts{Namespace: "test", Name: "concurrent_counter_total", Help: "h"})
		if got := counterValue(c.counter); got != concurrentCallers {
			t.Fatalf("shared counter = %v, want %d", got, concurrentCallers)
		}
	}
}

func Test_NewGauge_concurrentSameMetric(t *testing.T) {
	for range 20 {
		freshRegistry(t)
		registerConcurrently(t, func() {
			NewGauge(GaugeOpts{Namespace: "test", Name: "concurrent_gauge", Help: "h"}).Inc()
		})
		g := NewGauge(GaugeOpts{Namespace: "test", Name: "concurrent_gauge", Help: "h"})
		if got := gaugeValue(g.gauge); got != concurrentCallers {
			t.Fatalf("shared gauge = %v, want %d", got, concurrentCallers)
		}
	}
}

func Test_NewHistogram_concurrentSameMetric(t *testing.T) {
	for range 20 {
		freshRegistry(t)
		registerConcurrently(t, func() {
			NewHistogram(HistogramOpts{Namespace: "test", Name: "concurrent_histogram", Help: "h"}).Observe(1)
		})
		h := NewHistogram(HistogramOpts{Namespace: "test", Name: "concurrent_histogram", Help: "h"})
		if got := histogramCount(h.histogram); got != concurrentCallers {
			t.Fatalf("shared histogram count = %d, want %d", got, concurrentCallers)
		}
	}
}
