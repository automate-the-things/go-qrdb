//go:build qrdb_embedded && qrdb_ts && qrdb_vector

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

package main

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestStartEmbedded_RecordsDataFeatureOnFirstWrite proves the desktop server
// commits a data feature to its data directory's activation ledger with the
// feature's first write, and not when it starts, in either run mode.
func TestStartEmbedded_RecordsDataFeatureOnFirstWrite(t *testing.T) {
	for _, raft := range []bool{false, true} {
		t.Run(map[bool]string{false: "standalone", true: "raft"}[raft], func(t *testing.T) {
			t.Setenv("XDG_CONFIG_HOME", t.TempDir())
			log := testLogger(t)
			conn := NewConnectionBinding(log)
			esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))
			dataDir := t.TempDir()
			if err := esb.StartEmbedded(&EmbeddedConfig{StorageBackend: "pebble", RaftEnabled: raft, DataDir: dataDir}); err != nil {
				t.Fatalf("StartEmbedded: %v", err)
			}
			t.Cleanup(func() { _ = esb.StopEmbedded() })
			recorded, err := featuregate.ReadLedger(dataDir)
			if err != nil {
				t.Fatal(err)
			}
			if slices.ContainsFunc(recorded, featuregate.IsDataFeature) {
				t.Fatalf("the start recorded a data feature before any write: %v", recorded)
			}

			client, err := conn.loadClient()
			if err != nil {
				t.Fatalf("client: %v", err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			// The embedded raft state machine serves no time series.
			want := featuregate.TimeSeriesData
			if raft {
				want = featuregate.VectorData
				_, err = client.Vector().CreateNamespace(ctx, &transport.CreateNamespaceRequest{Namespace: "ns-first", Dimension: 2, DistanceMetric: "cosine", IndexType: "flat"})
			} else {
				err = client.TimeSeries().TSWrite(ctx, &transport.TSDataPoint{Metric: "m-first", Value: 1, TimestampNs: time.Now().UnixNano()})
			}
			if err != nil {
				t.Fatalf("write: %v", err)
			}
			recorded, err = featuregate.ReadLedger(dataDir)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Contains(recorded, want) {
				t.Fatalf("ledger after the first write = %v, want it to hold %s", recorded, want)
			}
		})
	}
}
