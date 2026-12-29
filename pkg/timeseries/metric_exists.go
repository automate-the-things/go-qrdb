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

// MetricExistsRequest is the metric-index read that answers whether metric
// exists without listing the index: a TSListMetricsRequest scanned from
// metric's own index key and limited to one name. The index is ordered by
// key and metric's key sorts before every other key it prefixes, so the
// scan reads at most one key; MetricExists decides from what it returns.
func MetricExistsRequest(metric string) TSListMetricsRequest {
	return TSListMetricsRequest{Prefix: metric, Limit: 1}
}

// MetricExists reports whether names, the answer to
// MetricExistsRequest(metric), names metric itself rather than a longer
// metric it prefixes.
func MetricExists(metric string, names []string) bool {
	return metric != "" && len(names) > 0 && names[0] == metric
}
