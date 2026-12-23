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

import "testing"

func TestMetricExistsRequest_ScansOneNameFromTheMetric(t *testing.T) {
	req := MetricExistsRequest("cpu.usage")
	if req.Prefix != "cpu.usage" || req.Limit != 1 {
		t.Fatalf("MetricExistsRequest = %+v, want prefix cpu.usage limit 1", req)
	}
}

func TestMetricExists(t *testing.T) {
	cases := []struct {
		name   string
		metric string
		names  []string
		want   bool
	}{
		{name: "the metric itself", metric: "cpu", names: []string{"cpu"}, want: true},
		{name: "a longer metric it prefixes", metric: "cpu", names: []string{"cpu.usage"}, want: false},
		{name: "nothing", metric: "cpu", names: nil, want: false},
		{name: "empty metric", metric: "", names: []string{""}, want: false},
	}
	for _, c := range cases {
		if got := MetricExists(c.metric, c.names); got != c.want {
			t.Errorf("%s: MetricExists(%q, %v) = %v, want %v", c.name, c.metric, c.names, got, c.want)
		}
	}
}
