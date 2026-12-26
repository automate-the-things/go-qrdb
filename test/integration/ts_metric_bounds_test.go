// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// tsCompoundKeysFeature is the cluster feature behind which the key of a
// point holds its metric and tags apart.
const tsCompoundKeysFeature = "timeseries-compound-keys"

// TestTS_Cluster_DeleteStaysInsideOneMetric deletes "<name>" beside
// "<name>:0" on a 3-node cluster, over every transport and through a
// different node each time, with and without a tag filter. The points of the
// other metric must survive on every node, reads up to the largest timestamp
// must not mix the two, and the three replicas must hold the same state
// afterwards.
func TestTS_Cluster_DeleteStaysInsideOneMetric(t *testing.T) {
	t.Parallel()
	nodes, _ := startMultiProtocolCluster(t, 0)
	logs := make([]*nodeLog, len(nodes))
	for i, n := range nodes {
		logs[i] = n.log
	}
	waitForFeatureActive(t, logs, tsCompoundKeysFeature, 5*time.Minute)

	for i, proto := range multiProtocols {
		t.Run(proto.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			client := coordinationClientForProtocol(t, nodes[i%len(nodes)], proto)
			defer func() { _ = client.Close() }()
			if err := client.Connect(ctx); err != nil {
				t.Fatalf("[%s] connect: %v", proto.name, err)
			}
			ts := client.TimeSeries()

			t.Run("whole series", func(t *testing.T) {
				testTSDeleteStaysInsideOneMetric(t, ctx, ts, "disk_"+proto.name, nil)
			})
			t.Run("tag filter", func(t *testing.T) {
				testTSDeleteStaysInsideOneMetric(t, ctx, ts, "net_"+proto.name, []transport.TSTag{{Key: "host", Value: "a"}})
			})
			t.Run("colliding tag sets", func(t *testing.T) {
				testTSTagSetsStayApart(t, ctx, ts, "mem:"+proto.name)
			})
			t.Run("key too long", func(t *testing.T) {
				testTSTooLongKeyRefused(t, ctx, ts, "long_"+proto.name)
			})
			requireReplicasAgree(t, nodes[:], proto)
		})
	}
}

// testTSDeleteStaysInsideOneMetric writes three points to metric and to
// metric+":0", reads and deletes the first, and requires the second whole.
func testTSDeleteStaysInsideOneMetric(t *testing.T, ctx context.Context, ts transport.TimeSeriesClient, metric string, filter []transport.TSTag) {
	t.Helper()
	other := metric + ":0"
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	tags := []transport.TSTag{{Key: "host", Value: "a"}}
	var points []transport.TSDataPoint
	for i := range 3 {
		at := base + int64(i)*int64(time.Second)
		points = append(points,
			transport.TSDataPoint{Metric: metric, Value: float64(i + 1), TimestampNs: at, Tags: tags},
			transport.TSDataPoint{Metric: other, Value: float64(10 * (i + 1)), TimestampNs: at, Tags: tags})
	}
	if err := ts.TSWriteBatch(ctx, points); err != nil {
		t.Fatalf("write batch: %v", err)
	}

	requireTSValues(t, ctx, ts, metric, 1, 2, 3)
	requireTSValues(t, ctx, ts, other, 10, 20, 30)

	last, err := ts.TSQuery(ctx, &transport.TSQueryRequest{
		Metric: metric, StartNs: 1, EndNs: math.MaxInt64, Limit: 2, Descending: true,
	})
	if err != nil {
		t.Fatalf("descending query of %s: %v", metric, err)
	}
	if got := tsValues(last.Points); !slices.Equal(got, []float64{3, 2}) {
		t.Fatalf("last two points of %s = %v, want [3 2]", metric, got)
	}

	agg, err := ts.TSAggregate(ctx, &transport.TSAggregateRequest{
		Metric: metric, StartNs: 1, EndNs: math.MaxInt64, Function: transport.AggSum,
	})
	if err != nil {
		t.Fatalf("aggregate %s: %v", metric, err)
	}
	if len(agg.Results) != 1 || agg.Results[0].Value != 6 || agg.Results[0].Count != 3 {
		t.Fatalf("sum of %s = %+v, want 6 over 3 points", metric, agg.Results)
	}

	if _, err := ts.TSDeleteSeries(ctx, &transport.TSDeleteRequest{Metric: metric, Tags: filter}); err != nil {
		t.Fatalf("delete %s: %v", metric, err)
	}
	requireTSValues(t, ctx, ts, metric)
	requireTSValues(t, ctx, ts, other, 10, 20, 30)
}

// testTSTagSetsStayApart writes one timestamp under two tag sets that had one
// key before the compound keys, then removes one of the two.
func testTSTagSetsStayApart(t *testing.T, ctx context.Context, ts transport.TimeSeriesClient, metric string) {
	t.Helper()
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	joined := []transport.TSTag{{Key: "a", Value: "1;b:2"}}
	if err := ts.TSWriteBatch(ctx, []transport.TSDataPoint{
		{Metric: metric, Value: 1, TimestampNs: at, Tags: joined},
		{Metric: metric, Value: 2, TimestampNs: at, Tags: []transport.TSTag{{Key: "a", Value: "1"}, {Key: "b", Value: "2"}}},
	}); err != nil {
		t.Fatalf("write batch: %v", err)
	}
	resp, err := ts.TSQuery(ctx, &transport.TSQueryRequest{Metric: metric, StartNs: 1, EndNs: math.MaxInt64})
	if err != nil {
		t.Fatalf("query %s: %v", metric, err)
	}
	got := tsValues(resp.Points)
	slices.Sort(got)
	if !slices.Equal(got, []float64{1, 2}) {
		t.Fatalf("points of %s = %v, want 1 and 2", metric, got)
	}
	if _, err := ts.TSDeleteSeries(ctx, &transport.TSDeleteRequest{Metric: metric, Tags: joined}); err != nil {
		t.Fatalf("delete %s: %v", metric, err)
	}
	requireTSValues(t, ctx, ts, metric, 2)
}

// testTSTooLongKeyRefused writes a point whose key is over the limit: the
// write fails, nothing is stored and the shard goes on.
func testTSTooLongKeyRefused(t *testing.T, ctx context.Context, ts transport.TimeSeriesClient, metric string) {
	t.Helper()
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	// Every zero byte takes two in the key.
	tags := []transport.TSTag{{Key: "k", Value: strings.Repeat("\x00", 40000)}}
	err := ts.TSWriteBatch(ctx, []transport.TSDataPoint{
		{Metric: metric, Value: 1, TimestampNs: at},
		{Metric: metric, Value: 2, TimestampNs: at, Tags: tags},
	})
	if err == nil {
		t.Fatal("a point with a key over the limit was accepted")
	}
	requireTSValues(t, ctx, ts, metric)
	if err := ts.TSWriteBatch(ctx, []transport.TSDataPoint{{Metric: metric, Value: 3, TimestampNs: at}}); err != nil {
		t.Fatalf("write after the refusal: %v", err)
	}
	requireTSValues(t, ctx, ts, metric, 3)
}

// requireTSValues requires metric's points over every timestamp from the
// epoch to the largest to have the values want, in time order.
func requireTSValues(t *testing.T, ctx context.Context, ts transport.TimeSeriesClient, metric string, want ...float64) {
	t.Helper()
	resp, err := ts.TSQuery(ctx, &transport.TSQueryRequest{Metric: metric, StartNs: 1, EndNs: math.MaxInt64})
	if err != nil {
		t.Fatalf("query %s: %v", metric, err)
	}
	if got := tsValues(resp.Points); !slices.Equal(got, want) {
		t.Fatalf("points of %s = %v, want %v", metric, got, want)
	}
}

func tsValues(points []transport.TSDataPoint) []float64 {
	out := make([]float64, 0, len(points))
	for _, p := range points {
		out = append(out, p.Value)
	}
	return out
}

// requireReplicasAgree requires the replicas of shard 1 on all nodes to
// report one digest at a common applied index that covers every write
// acknowledged before the call.
func requireReplicasAgree(t *testing.T, nodes []*multiProtoNode, proto multiProtocol) {
	t.Helper()
	// The leader applied each write before acknowledging it and is one of the
	// nodes, so the highest index any of them reports covers them all.
	var floor uint64
	for i, n := range nodes {
		r, ok := byShard(stateHashesCLI(t, n, proto, "--shard", "1"))[replicaKey{shard: 1}]
		if !ok {
			t.Fatalf("[%s] node %d: no digest for shard 1", proto.name, i)
		}
		floor = max(floor, r.AppliedIndex)
	}

	seen := make(stateHashObservations)
	var failure error
	if !pollUntil(60*time.Second, 100*time.Millisecond, func() bool {
		resps := make([]*transport.StateHashesResponse, len(nodes))
		errs := make([]error, len(nodes))
		var wg sync.WaitGroup
		for i, n := range nodes {
			wg.Go(func() {
				resps[i], errs[i] = fetchStateHashes(t, n, proto, "--shard", "1")
			})
		}
		wg.Wait()
		for i := range nodes {
			if errs[i] != nil {
				failure = errs[i]
				return true
			}
			r, ok := byShard(resps[i])[replicaKey{shard: 1}]
			if !ok {
				failure = fmt.Errorf("node %d: no digest for shard 1: %+v", i, resps[i].Replicas)
				return true
			}
			if r.AppliedIndex >= floor {
				seen.add(i, r)
			}
		}
		set, ok := seen.common(len(nodes))
		if ok {
			failure = replicasAgree(set)
		}
		return ok
	}) {
		t.Fatalf("[%s] shard 1 replicas were never observed at one applied index >= %d: %+v", proto.name, floor, seen)
	}
	if failure != nil {
		t.Fatalf("[%s] shard 1: %v", proto.name, failure)
	}
}
