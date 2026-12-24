//go:build qrdb_ts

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

package standalone

import (
	"context"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// TestNewServer_RecordsDataFeatureOnFirstWrite proves a standalone server
// commits time-series-data to its data directory's activation ledger with the
// first time-series write, and not when it starts.
func TestNewServer_RecordsDataFeatureOnFirstWrite(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	srv, err := NewServer(ctx, &ServerConfig{Backend: database.BackendPebble, DataDir: dataDir})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(ctx) })

	recorded, err := featuregate.ReadLedger(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(recorded, featuregate.IsDataFeature) {
		t.Fatalf("the start recorded a data feature before any write: %v", recorded)
	}
	if err := writeClientMetric(srv, "m-first"); err != nil {
		t.Fatalf("write: %v", err)
	}
	recorded, err = featuregate.ReadLedger(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(recorded, featuregate.TimeSeriesData) {
		t.Fatalf("ledger after the first write = %v, want it to hold %s", recorded, featuregate.TimeSeriesData)
	}
}
