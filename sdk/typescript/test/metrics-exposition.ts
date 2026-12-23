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

/**
 * A Prometheus text exposition shared by the parser, RestClient and
 * WailsClient metrics tests: both clients must read it to the same families.
 */
export const EXPOSITION = [
    '# HELP qrdb_requests_total Total requests.\\nSecond line with \\\\ backslash.',
    '# TYPE qrdb_requests_total counter',
    'qrdb_requests_total{method="GET",path="/kv/\\"a\\"\\\\b\\nc"} 1027 1395066363000',
    'qrdb_requests_total{method="PUT"} 3',
    '# a plain comment',
    '# HELP qrdb_latency_seconds Request latency.',
    '# TYPE qrdb_latency_seconds histogram',
    'qrdb_latency_seconds_bucket{le="0.1"} 5',
    'qrdb_latency_seconds_bucket{le="+Inf"} 7',
    'qrdb_latency_seconds_sum 1.5e-1',
    'qrdb_latency_seconds_count 7',
    '# TYPE qrdb_temperature gauge',
    'qrdb_temperature{zone="a", } NaN',
    'qrdb_temperature{zone="b"} -Inf',
    'go_goroutines 42',
    '',
].join('\n');
