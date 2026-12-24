//go:build qrdb_ts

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

package timeseries

import (
	"testing"
	"time"
)

// TestMetricExists_AgainstTheMetricIndex runs the probe against a real
// metric index: it finds a metric that exists, and not one that only
// prefixes, or sorts beside, the metrics that do.
func TestMetricExists_AgainstTheMetricIndex(t *testing.T) {
	s := newStorage(t)
	for _, m := range []string{"cp", "cpu.usage", "mem"} {
		if err := write(t, s, m, 1, time.Unix(1_700_000_000, 0), nil); err != nil {
			t.Fatalf("write %s: %v", m, err)
		}
	}
	for metric, want := range map[string]bool{
		"cp":        true,
		"cpu.usage": true,
		"mem":       true,
		"cpu":       false,
		"c":         false,
		"zzz":       false,
	} {
		req := MetricExistsRequest(metric)
		names, err := s.ListMetrics(req.Prefix, req.Limit)
		if err != nil {
			t.Fatalf("ListMetrics(%q): %v", metric, err)
		}
		if got := MetricExists(metric, names); got != want {
			t.Errorf("MetricExists(%q) = %v (names %v), want %v", metric, got, names, want)
		}
	}
}
