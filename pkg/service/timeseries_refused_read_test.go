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

package service_test

import (
	"context"
	"errors"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// tsStoreHost answers time-series reads from a real store, as the state
// machine does, or with err when it is set.
type tsStoreHost struct {
	service.Host
	store *timeseries.Storage
	err   error
}

func (h *tsStoreHost) SyncRead(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
	if h.err != nil {
		return nil, h.err
	}
	switch q := query.(type) {
	case service.TSQueryRequest:
		return h.store.Query(q.Metric, q.Start, q.End, q.Opts...)
	case service.TSAggregateRequest:
		return h.store.Aggregate(q.Metric, q.Start, q.End, q.Func, q.Interval)
	case service.TSRichQueryRequest:
		return h.store.QueryRich(q.Request)
	}
	return nil, errors.New("unexpected query")
}

func (h *tsStoreHost) ReadWithConsistency(ctx context.Context, shardID uint64, query interface{}, _ consistency.ReadOptions) (interface{}, error) {
	return h.SyncRead(ctx, shardID, query)
}

// newTSStoreService returns a time-series service over a real, empty store
// and the host its reads go through.
func newTSStoreService(t *testing.T) (service.TimeSeriesServicer, *tsStoreHost) {
	t.Helper()
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	store, err := timeseries.New(stg)
	if err != nil {
		t.Fatalf("timeseries.New: %v", err)
	}
	host := &tsStoreHost{store: store}
	return service.NewTimeSeriesService(host, 1), host
}

// TestTimeSeriesService_RefusedReadIsInvalidArgument drives every read with
// arguments the store refuses: each is the caller's to correct, so none may
// come out as an internal failure.
func TestTimeSeriesService_RefusedReadIsInvalidArgument(t *testing.T) {
	svc, _ := newTSStoreService(t)
	ctx := context.Background()
	at := time.Unix(1_700_000_000, 0)
	later := at.Add(time.Minute)

	ranges := map[string]struct {
		metric     string
		start, end time.Time
	}{
		"reversed range": {"cpu", later, at},
		"zero start":     {"cpu", time.Time{}, at},
		"zero end":       {"cpu", at, time.Time{}},
		"empty metric":   {"", at, later},
	}
	reads := make(map[string]func() error)
	for name, r := range ranges {
		rich := &service.QueryRequest{Metric: r.metric, StartTime: r.start, EndTime: r.end}
		reads["query/"+name] = func() error {
			_, err := svc.Query(ctx, r.metric, r.start, r.end)
			return err
		}
		reads["query with consistency/"+name] = func() error {
			_, err := svc.QueryWithConsistency(ctx, r.metric, r.start, r.end, consistency.ReadOptions{})
			return err
		}
		reads["aggregate/"+name] = func() error {
			_, err := svc.Aggregate(ctx, r.metric, r.start, r.end, timeseries.AggAvg, time.Second)
			return err
		}
		reads["aggregate with consistency/"+name] = func() error {
			_, err := svc.AggregateWithConsistency(ctx, r.metric, r.start, r.end, timeseries.AggAvg, time.Second, consistency.ReadOptions{})
			return err
		}
		reads["rich/"+name] = func() error {
			_, err := svc.QueryRich(ctx, rich)
			return err
		}
		reads["rich with consistency/"+name] = func() error {
			_, err := svc.QueryRichWithConsistency(ctx, rich, consistency.ReadOptions{})
			return err
		}
	}
	aggregations := map[string]service.QueryRequest{
		"percentile below 0":   {Aggregation: timeseries.AggPercentile, Percentile: -1},
		"percentile above 100": {Aggregation: timeseries.AggPercentile, Percentile: 101},
		"unknown aggregation":  {Aggregation: timeseries.AggFunc(99)},
	}
	for name, req := range aggregations {
		req.Metric, req.StartTime, req.EndTime = "cpu", at, later
		reads["rich/"+name] = func() error {
			_, err := svc.QueryRich(ctx, &req)
			return err
		}
	}

	for name, read := range reads {
		t.Run(name, func(t *testing.T) {
			err := read()
			var rejected *service.CommandRejectedError
			if !errors.As(err, &rejected) {
				t.Fatalf("err = %T %v, want *CommandRejectedError", err, err)
			}
			if got := errclass.Classify(err); got != errclass.InvalidArgument {
				t.Fatalf("class = %v, want InvalidArgument", got)
			}
		})
	}
}

// TestTimeSeriesService_StoreFailureStaysInternal pins the other side: a
// failure inside the store says nothing about the request.
func TestTimeSeriesService_StoreFailureStaysInternal(t *testing.T) {
	at := time.Unix(1_700_000_000, 0)
	for name, fault := range map[string]error{
		"read":    &timeseries.ReadError{Err: errors.New("disk failure")},
		"decode":  &timeseries.DecodeError{Reason: "data too short"},
		"unnamed": errors.New("disk failure"),
	} {
		t.Run(name, func(t *testing.T) {
			svc, host := newTSStoreService(t)
			host.err = fault
			_, err := svc.Query(context.Background(), "cpu", at, at.Add(time.Minute))
			if !errors.Is(err, fault) {
				t.Fatalf("err = %v, want it to wrap %v", err, fault)
			}
			if got := errclass.Classify(err); got != errclass.Internal {
				t.Fatalf("class = %v, want Internal", got)
			}
		})
	}
}

// TestTimeSeriesService_FollowerReadNamesTheLeader pins that a refused
// argument does not change the answer of a node that is not the leader.
func TestTimeSeriesService_FollowerReadNamesTheLeader(t *testing.T) {
	svc, host := newTSStoreService(t)
	host.err = &quicraft.NotLeaderError{ShardID: 1, LeaderID: 3, LeaderAddress: "leader:9100"}
	at := time.Unix(1_700_000_000, 0)

	_, err := svc.Query(context.Background(), "cpu", at, at.Add(-time.Minute))

	var notLeader *service.NotLeaderError
	if !errors.As(err, &notLeader) {
		t.Fatalf("err = %T %v, want *NotLeaderError", err, err)
	}
	if notLeader.LeaderID != 3 || notLeader.LeaderAddress != "leader:9100" {
		t.Fatalf("leader = %d %q, want 3 leader:9100", notLeader.LeaderID, notLeader.LeaderAddress)
	}
	if got := errclass.Classify(err); got != errclass.Unavailable {
		t.Fatalf("class = %v, want Unavailable", got)
	}
}
