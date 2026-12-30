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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

package grpc

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// retentionTSService returns a fixed retention policy for TSGetRetention.
type retentionTSService struct {
	mockTimeSeriesService
	policy *timeseries.RetentionPolicy
}

func (m *retentionTSService) GetRetentionPolicy(_ string) (*timeseries.RetentionPolicy, error) {
	return m.policy, nil
}

// requireUnimplemented fails t unless err is a gRPC Unimplemented status.
func requireUnimplemented(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if st, _ := status.FromError(err); st.Code() != codes.Unimplemented {
		t.Fatalf("expected Unimplemented, got %s", st.Code())
	}
}

func TestGRPC_TSWritePoint_Success(t *testing.T) {
	client, cleanup := startTestServerFull(t, WithTimeSeries(&mockTimeSeriesService{}))
	defer cleanup()

	_, err := client.TSWritePoint(context.Background(), &pb.TSWriteRequest{
		Point: &pb.TSDataPoint{
			Metric:      "cpu",
			Value:       55.0,
			TimestampNs: time.Now().UnixNano(),
		},
	})
	if err != nil {
		t.Fatalf("TSWritePoint failed: %v", err)
	}
}

func TestGRPC_TSWritePoint_NilPoint(t *testing.T) {
	client, cleanup := startTestServerFull(t, WithTimeSeries(&mockTimeSeriesService{}))
	defer cleanup()

	_, err := client.TSWritePoint(context.Background(), &pb.TSWriteRequest{})
	if err == nil {
		t.Fatal("expected error for nil point, got nil")
	}
	if st, _ := status.FromError(err); st.Code() != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %s", st.Code())
	}
}

func TestGRPC_TSDeleteSeries_Success(t *testing.T) {
	client, cleanup := startTestServerFull(t, WithTimeSeries(&mockTimeSeriesService{}))
	defer cleanup()

	_, err := client.TSDeleteSeries(context.Background(), &pb.TSDeleteSeriesRequest{
		Metric:  "cpu",
		StartNs: new(time.Now().Add(-time.Hour).UnixNano()),
		EndNs:   new(time.Now().UnixNano()),
	})
	if err != nil {
		t.Fatalf("TSDeleteSeries failed: %v", err)
	}
}

// TestGRPC_TSDeleteRange: the call hands its bounds to the service as they are.
func TestGRPC_TSDeleteRange(t *testing.T) {
	svc := &deleteTSService{}
	client, cleanup := startTestServerFull(t, WithTimeSeries(svc))
	defer cleanup()

	_, err := client.TSDeleteRange(context.Background(), &pb.TSDeleteSeriesRequest{Metric: "cpu", StartNs: new(int64(-2)), EndNs: new(int64(0))})
	if err != nil {
		t.Fatalf("TSDeleteRange: %v", err)
	}
	got := svc.request
	if got == nil || got.Metric != "cpu" || !got.StartTime.Equal(time.Unix(0, -2)) || !got.EndTime.Equal(time.Unix(0, 0)) {
		t.Fatalf("delete = %+v, want cpu from -2 to 0", got)
	}
}

// deleteTSService keeps the last delete.
type deleteTSService struct {
	mockTimeSeriesService
	request *timeseries.DeleteRequest
}

func (s *deleteTSService) DeleteSeries(_ context.Context, req *timeseries.DeleteRequest) error {
	s.request = req
	return nil
}

func TestGRPC_TSGetRetention_Success(t *testing.T) {
	tsSvc := &retentionTSService{
		policy: &timeseries.RetentionPolicy{
			Duration:    time.Hour * 24 * 7,
			Resolution:  time.Minute,
			Aggregation: timeseries.AggAvg,
		},
	}
	client, cleanup := startTestServerFull(t, WithTimeSeries(tsSvc))
	defer cleanup()

	resp, err := client.TSGetRetention(context.Background(), &pb.TSGetRetentionRequest{Metric: "cpu"})
	if err != nil {
		t.Fatalf("TSGetRetention failed: %v", err)
	}
	if got, want := resp.GetDurationNs(), int64(tsSvc.policy.Duration); got != want {
		t.Fatalf("duration_ns = %d, want %d", got, want)
	}
	if got, want := resp.GetResolutionNs(), int64(tsSvc.policy.Resolution); got != want {
		t.Fatalf("resolution_ns = %d, want %d", got, want)
	}
}

func TestGRPC_TSGetRetention_Error(t *testing.T) {
	tsSvc := &errorTSService{inner: &mockTimeSeriesService{}, retentionErr: errors.New("not found")}
	client, cleanup := startTestServerFull(t, WithTimeSeries(tsSvc))
	defer cleanup()

	_, err := client.TSGetRetention(context.Background(), &pb.TSGetRetentionRequest{Metric: "cpu"})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if st, _ := status.FromError(err); st.Code() == codes.OK || st.Code() == codes.Unknown {
		t.Fatalf("expected a mapped status code, got %s", st.Code())
	}
}

func TestGRPC_TSSetRetention_Success(t *testing.T) {
	client, cleanup := startTestServerFull(t, WithTimeSeries(&mockTimeSeriesService{}))
	defer cleanup()

	_, err := client.TSSetRetention(context.Background(), &pb.TSSetRetentionRequest{
		Metric:     "cpu",
		DurationNs: int64(24 * time.Hour),
	})
	if err != nil {
		t.Fatalf("TSSetRetention failed: %v", err)
	}
}

// TestGRPC_TS_NilService checks that every timeseries RPC answers
// Unimplemented when the server has no timeseries service.
func TestGRPC_TS_NilService(t *testing.T) {
	calls := map[string]func(pb.QRDBServiceClient) error{
		"TSWritePoint": func(c pb.QRDBServiceClient) error {
			_, err := c.TSWritePoint(context.Background(), &pb.TSWriteRequest{
				Point: &pb.TSDataPoint{Metric: "cpu", Value: 1.0, TimestampNs: 1000},
			})
			return err
		},
		"TSRichQuery": func(c pb.QRDBServiceClient) error {
			_, err := c.TSRichQuery(context.Background(), &pb.TSRichQueryRequest{Metric: "cpu"})
			return err
		},
		"TSDeleteSeries": func(c pb.QRDBServiceClient) error {
			_, err := c.TSDeleteSeries(context.Background(), &pb.TSDeleteSeriesRequest{Metric: "cpu"})
			return err
		},
		"TSDeleteRange": func(c pb.QRDBServiceClient) error {
			_, err := c.TSDeleteRange(context.Background(), &pb.TSDeleteSeriesRequest{Metric: "cpu"})
			return err
		},
		"TSGetRetention": func(c pb.QRDBServiceClient) error {
			_, err := c.TSGetRetention(context.Background(), &pb.TSGetRetentionRequest{Metric: "cpu"})
			return err
		},
		"TSSetRetention": func(c pb.QRDBServiceClient) error {
			_, err := c.TSSetRetention(context.Background(), &pb.TSSetRetentionRequest{Metric: "cpu"})
			return err
		},
		"TSListMetrics": func(c pb.QRDBServiceClient) error {
			_, err := c.TSListMetrics(context.Background(), &pb.TSListMetricsRequest{})
			return err
		},
	}
	client, cleanup := startTestServerFull(t)
	defer cleanup()
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			requireUnimplemented(t, call(client))
		})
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

// TestGRPC_TSQuery_ReversedRangeIsInvalidArgument pins
// docs/time-series/api.md "Status and error mapping" for a reversed range.
func TestGRPC_TSQuery_ReversedRangeIsInvalidArgument(t *testing.T) {
	client, cleanup := startTestServerFull(t, WithTimeSeries(service.NewTimeSeriesService(refusingTSHost{}, 1)))
	defer cleanup()

	_, err := client.TSQuery(context.Background(), &pb.TSQueryRequest{Metric: "cpu", StartNs: 200, EndNs: 100})
	if got := status.Code(err); got != codes.InvalidArgument {
		t.Fatalf("code = %s (%v), want InvalidArgument", got, err)
	}
}
