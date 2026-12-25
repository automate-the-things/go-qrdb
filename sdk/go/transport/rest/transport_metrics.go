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

package rest

import (
	"context"
	"io"
	"net/http"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

var _ transport.MetricsReader = (*Transport)(nil)

// maxMetricsTextBytes bounds one /metrics read. A raft node with many
// shards exports many series; past this size the read is refused rather
// than buffered without bound. A variable so a test can lower it.
var maxMetricsTextBytes int64 = 64 << 20

// MetricsTooLargeError reports a /metrics answer larger than the read cap.
type MetricsTooLargeError struct {
	// Limit is the cap in bytes the answer exceeded.
	Limit int64
}

// Error names the cap.
func (e *MetricsTooLargeError) Error() string {
	return "rest: metrics answer exceeds the " + strconv.FormatInt(e.Limit, 10) + "-byte read limit"
}

// MetricsText returns the node's Prometheus text exposition. Maps to
// GET /metrics.
func (t *Transport) MetricsText(ctx context.Context) (string, error) {
	const method = "MetricsText"
	if t.closed.Load() {
		return "", &transport.ClosedError{}
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, t.baseURL+"/metrics", nil)
	if err != nil {
		return "", &transport.RequestError{Method: method, Err: err}
	}
	resp, err := t.client.Do(httpReq)
	if err != nil {
		return "", &transport.RequestError{Method: method, Err: err}
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", t.decodeErrorResponse(method, resp)
	}
	limit := maxMetricsTextBytes
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return "", &transport.RequestError{Method: method, Err: err}
	}
	if int64(len(body)) > limit {
		return "", &MetricsTooLargeError{Limit: limit}
	}
	return string(body), nil
}
