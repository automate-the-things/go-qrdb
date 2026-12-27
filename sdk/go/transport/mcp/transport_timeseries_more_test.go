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

package mcp

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// capturingTSSvc is a mockTSSvc that keeps the last point written and the last
// rich query, so a test can check that every option reached the service.
type capturingTSSvc struct {
	*mockTSSvc

	point *timeseries.DataPoint
	query *timeseries.QueryRequest
}

func (c *capturingTSSvc) WritePoint(ctx context.Context, p *timeseries.DataPoint) error {
	c.point = p
	return c.mockTSSvc.WritePoint(ctx, p)
}

func (c *capturingTSSvc) QueryRich(ctx context.Context, q *timeseries.QueryRequest) (*timeseries.QueryResult, error) {
	c.query = q
	return c.mockTSSvc.QueryRich(ctx, q)
}

// ---------------------------------------------------------------------------
// TSWritePoint
// ---------------------------------------------------------------------------

func TestTSWritePoint_Success(t *testing.T) {
	svc := newMockTSSvc()
	tr, cleanup := connectTSInProcess(t, svc)
	defer cleanup()

	err := tr.TSWritePoint(context.Background(), &transport.TSDataPoint{
		Metric:      "cpu",
		Value:       0.5,
		TimestampNs: time.Now().UnixNano(),
		Tags:        []transport.TSTag{{Key: "host", Value: "a"}},
	})
	if err != nil {
		t.Fatalf("TSWritePoint: %v", err)
	}
}

func TestTSWritePoint_ServiceError(t *testing.T) {
	svc := newMockTSSvc()
	svc.writePointErr = errors.New("write failed")
	tr, cleanup := connectTSInProcess(t, svc)
	defer cleanup()

	if err := tr.TSWritePoint(context.Background(), &transport.TSDataPoint{
		Metric: "x", TimestampNs: time.Now().UnixNano(),
	}); err == nil {
		t.Fatal("expected error")
	}
}

// ---------------------------------------------------------------------------
// TSRichQuery
// ---------------------------------------------------------------------------

func TestTSRichQuery_Success(t *testing.T) {
	svc := newMockTSSvc()
	tr, cleanup := connectTSInProcess(t, svc)
	defer cleanup()

	now := time.Now().UTC()
	resp, err := tr.TSRichQuery(context.Background(), &transport.TSRichQueryRequest{
		Metric:      "cpu",
		StartNs:     now.Add(-time.Hour).UnixNano(),
		EndNs:       now.UnixNano(),
		Tags:        []transport.TSTag{{Key: "host", Value: "a"}},
		Aggregation: transport.AggAvg,
		IntervalNs:  60_000_000_000,
		Limit:       100,
	})
	if err != nil {
		t.Fatalf("TSRichQuery: %v", err)
	}
	if resp.Metric != "cpu" {
		t.Errorf("metric: %q", resp.Metric)
	}
}

func TestTSRichQuery_ServiceError(t *testing.T) {
	svc := newMockTSSvc()
	svc.queryRichErr = errors.New("query failed")
	tr, cleanup := connectTSInProcess(t, svc)
	defer cleanup()

	now := time.Now().UTC()
	if _, err := tr.TSRichQuery(context.Background(), &transport.TSRichQueryRequest{
		Metric:  "cpu",
		StartNs: now.UnixNano(),
		EndNs:   now.UnixNano(),
	}); err == nil {
		t.Fatal("expected error")
	}
}

// ---------------------------------------------------------------------------
// TSDeleteSeries
// ---------------------------------------------------------------------------

func TestTSDeleteSeries_Success(t *testing.T) {
	svc := newMockTSSvc()
	tr, cleanup := connectTSInProcess(t, svc)
	defer cleanup()

	now := time.Now().UTC()
	_, err := tr.TSDeleteSeries(context.Background(), &transport.TSDeleteRequest{
		Metric:  "cpu",
		Tags:    []transport.TSTag{{Key: "host", Value: "a"}},
		StartNs: now.Add(-time.Hour).UnixNano(),
		EndNs:   now.UnixNano(),
	})
	if err != nil {
		t.Fatalf("TSDeleteSeries: %v", err)
	}
}

func TestTSDeleteSeries_ServiceError(t *testing.T) {
	svc := newMockTSSvc()
	svc.deleteErr = errors.New("delete failed")
	tr, cleanup := connectTSInProcess(t, svc)
	defer cleanup()

	if _, err := tr.TSDeleteSeries(context.Background(), &transport.TSDeleteRequest{
		Metric: "cpu",
	}); err == nil {
		t.Fatal("expected error")
	}
}

// ---------------------------------------------------------------------------
// TSGetRetention
// ---------------------------------------------------------------------------

func TestTSGetRetention_Success(t *testing.T) {
	svc := newMockTSSvc()
	tr, cleanup := connectTSInProcess(t, svc)
	defer cleanup()

	resp, err := tr.TSGetRetention(context.Background(), &transport.TSGetRetentionRequest{Metric: "cpu"})
	if err != nil {
		t.Fatalf("TSGetRetention: %v", err)
	}
	if resp.Policy == nil {
		t.Error("expected non-nil policy")
	}
}

func TestTSGetRetention_ServiceError(t *testing.T) {
	svc := newMockTSSvc()
	svc.getRetentErr = errors.New("not found")
	tr, cleanup := connectTSInProcess(t, svc)
	defer cleanup()

	if _, err := tr.TSGetRetention(context.Background(), &transport.TSGetRetentionRequest{Metric: "x"}); err == nil {
		t.Fatal("expected error")
	}
}

// ---------------------------------------------------------------------------
// TSSetRetention
// ---------------------------------------------------------------------------

func TestTSSetRetention_Success(t *testing.T) {
	svc := newMockTSSvc()
	tr, cleanup := connectTSInProcess(t, svc)
	defer cleanup()

	err := tr.TSSetRetention(context.Background(), &transport.TSSetRetentionRequest{
		Metric: "cpu",
		Policy: &transport.TSRetentionPolicy{
			DurationNs:   int64(7 * 24 * time.Hour),
			ResolutionNs: int64(time.Minute),
			Aggregation:  transport.AggAvg,
		},
	})
	if err != nil {
		t.Fatalf("TSSetRetention: %v", err)
	}
}

func TestTSSetRetention_ServiceError(t *testing.T) {
	svc := newMockTSSvc()
	svc.setRetentErr = errors.New("set failed")
	tr, cleanup := connectTSInProcess(t, svc)
	defer cleanup()

	if err := tr.TSSetRetention(context.Background(), &transport.TSSetRetentionRequest{
		Metric: "cpu",
		Policy: &transport.TSRetentionPolicy{DurationNs: int64(time.Hour)},
	}); err == nil {
		t.Fatal("expected error")
	}
}

// TestTSSetRetention_InexactSecondsRefused pins that a policy the tool's
// whole-second fields cannot carry is refused before the wire: cut to zero, a
// duration would keep every point and a resolution would turn downsampling
// off.
func TestTSSetRetention_InexactSecondsRefused(t *testing.T) {
	for name, policy := range map[string]*transport.TSRetentionPolicy{
		"sub-second duration":       {DurationNs: 500_000_000},
		"fractional duration":       {DurationNs: 1_500_000_000},
		"negative duration":         {DurationNs: -int64(time.Hour)},
		"sub-second resolution":     {DurationNs: int64(time.Hour), ResolutionNs: 500_000_000, Aggregation: transport.AggAvg},
		"fractional resolution":     {DurationNs: int64(time.Hour), ResolutionNs: 1_500_000_000, Aggregation: transport.AggAvg},
		"negative resolution":       {DurationNs: int64(time.Hour), ResolutionNs: -int64(time.Second)},
		"negative part of a second": {DurationNs: -1},
	} {
		t.Run(name, func(t *testing.T) {
			svc := newMockTSSvc()
			// A policy that reached the service fails with this instead.
			svc.setRetentErr = errors.New("reached the service")
			tr, cleanup := connectTSInProcess(t, svc)
			defer cleanup()

			err := tr.TSSetRetention(context.Background(), &transport.TSSetRetentionRequest{Metric: "cpu", Policy: policy})
			var re *transport.RequestError
			if !errors.As(err, &re) || re.Method != "TSSetRetention" || !strings.Contains(err.Error(), "whole number of seconds") {
				t.Fatalf("error = %v, want a TSSetRetention RequestError before the wire", err)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// TSListMetrics
// ---------------------------------------------------------------------------

func TestTSListMetrics_Success(t *testing.T) {
	svc := newMockTSSvc()
	tr, cleanup := connectTSInProcess(t, svc)
	defer cleanup()

	resp, err := tr.TSListMetrics(context.Background(), &transport.TSListMetricsRequest{
		Prefix: "cpu",
		Limit:  10,
	})
	if err != nil {
		t.Fatalf("TSListMetrics: %v", err)
	}
	if len(resp.Metrics) != 3 {
		t.Errorf("metrics: %d", len(resp.Metrics))
	}
}

func TestTSListMetrics_ServiceError(t *testing.T) {
	svc := newMockTSSvc()
	svc.listMetricErr = errors.New("list failed")
	tr, cleanup := connectTSInProcess(t, svc)
	defer cleanup()

	if _, err := tr.TSListMetrics(context.Background(), &transport.TSListMetricsRequest{}); err == nil {
		t.Fatal("expected error")
	}
}

// TSRichQuery with all options exercised
func TestTSRichQuery_AllOptions(t *testing.T) {
	svc := &capturingTSSvc{mockTSSvc: newMockTSSvc()}
	tr, cleanup := connectTSInProcess(t, svc)
	defer cleanup()

	resp, err := tr.TSRichQuery(context.Background(), &transport.TSRichQueryRequest{
		Metric:      "cpu",
		StartNs:     1_000_000_000,
		EndNs:       2_000_000_000,
		Tags:        []transport.TSTag{{Key: "host", Value: "a"}},
		Aggregation: transport.AggPercentile,
		IntervalNs:  60_000_000_000,
		GroupBy:     []string{"host", "region"},
		Limit:       100,
		Percentile:  95.0,
	})
	if err != nil {
		t.Fatalf("TSRichQuery: %v", err)
	}
	if resp.Metric != "cpu" || len(resp.Points) != 1 || resp.Points[0].Value != 0.5 {
		t.Fatalf("response = %+v", *resp)
	}
	want := &timeseries.QueryRequest{
		Metric:      "cpu",
		Tags:        map[string]string{"host": "a"},
		StartTime:   time.Unix(1, 0),
		EndTime:     time.Unix(2, 0),
		Aggregation: timeseries.AggPercentile,
		Interval:    time.Minute,
		GroupBy:     []string{"host", "region"},
		Limit:       100,
		Percentile:  95,
	}
	got := svc.query
	if got == nil {
		t.Fatal("the service received no query")
	}
	if !got.StartTime.Equal(want.StartTime) || !got.EndTime.Equal(want.EndTime) {
		t.Fatalf("range = %v to %v, want %v to %v", got.StartTime, got.EndTime, want.StartTime, want.EndTime)
	}
	got.StartTime, got.EndTime = want.StartTime, want.EndTime
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the service received %+v, want %+v", *got, *want)
	}
}
