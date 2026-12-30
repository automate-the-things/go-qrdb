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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd && !integration

package mcp

import (
	"context"
	"encoding/json"
	"math"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// TestParseExactInt64 checks the decoding of each argument type an MCP
// client can send for a nanosecond timestamp. The missing-key, int64, int
// and non-integer default cases are checked by TestHandleTSQuery_MissingStart
// and the TestCovParseExactInt64_* tests.
func TestParseExactInt64(t *testing.T) {
	tests := []struct {
		name  string
		value any
		want  int64
	}{
		// 1.7e18 is exactly representable as a float64, so the conversion
		// through its decimal form must be lossless.
		{name: "float64", value: float64(1700000000000000000), want: 1700000000000000000},
		{name: "float64 above MaxInt64 clamps", value: math.MaxFloat64, want: math.MaxInt64},
		{name: "float64 below MinInt64 clamps", value: -math.MaxFloat64, want: math.MinInt64},
		{name: "string", value: "1234567890", want: 1234567890},
		{name: "json.Number", value: json.Number("9876543210"), want: 9876543210},
		{name: "int64", value: int64(math.MaxInt64), want: math.MaxInt64},
		{name: "int", value: int(-99), want: -99},
		{name: "other integer type", value: uint64(7), want: 7},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := buildCallToolRequest(t, "test", map[string]any{"start": tt.value})
			got, err := parseExactInt64(req, "start")
			if err != nil {
				t.Fatalf("parseExactInt64: %v", err)
			}
			if got != tt.want {
				t.Errorf("parseExactInt64 = %d, want %d", got, tt.want)
			}
		})
	}
}

// TestParseExactInt64_DefaultCaseNonInteger checks that a value of another
// type whose %v form is not an integer is rejected.
func TestParseExactInt64_DefaultCaseNonInteger(t *testing.T) {
	req := buildCallToolRequest(t, "test", map[string]any{"start": true})
	if _, err := parseExactInt64(req, "start"); err == nil {
		t.Fatal("parseExactInt64(true): want error, got nil")
	}
}

// refusingTSHost refuses a reversed time range with the store's own error, so
// a test drives the real time-series service behind the transport.
type refusingTSHost struct{ service.Host }

func (refusingTSHost) SyncRead(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
	if q, ok := query.(service.TSQueryRequest); ok && q.End.Before(q.Start) {
		return nil, &timeseries.InvalidTimeRangeError{Start: q.Start, End: q.End}
	}
	return []service.DataPoint{}, nil
}

// TestHandleTSQuery_ReversedRangeIsInvalidArgument pins
// docs/time-series/api.md "Status and error mapping" for a reversed range.
func TestHandleTSQuery_ReversedRangeIsInvalidArgument(t *testing.T) {
	handler := handleTSQuery(service.NewTimeSeriesService(refusingTSHost{}, 1))

	_, err := handler(context.Background(), makeReq(map[string]any{
		"metric": "cpu", "start": float64(200), "end": float64(100),
	}))
	if got := ServiceErrorCode(err); got != wire.CodeInvalidArgument {
		t.Fatalf("code = %v (%v), want CodeInvalidArgument", got, err)
	}
}
