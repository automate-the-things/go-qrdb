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
