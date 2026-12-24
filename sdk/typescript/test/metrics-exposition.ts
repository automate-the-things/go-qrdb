// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
