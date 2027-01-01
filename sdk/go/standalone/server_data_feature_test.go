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

package standalone

import (
	"context"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// An embedded server's start records no data feature, and its first
// time-series write records that one, in the ledger its next start checks.
func TestNewServer_RecordsDataFeatureOnFirstWrite(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	srv, err := NewServer(ctx, &ServerConfig{Backend: database.BackendPebble, DataDir: dataDir})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(ctx) })

	started, err := featuregate.ReadLedger(dataDir)
	if err != nil {
		t.Fatalf("ReadLedger after the start: %v", err)
	}
	if slices.ContainsFunc(started, featuregate.IsDataFeature) {
		t.Fatalf("the start recorded %v, want no data feature", started)
	}
	if err := writeClientMetric(srv, "cpu"); err != nil {
		t.Fatalf("TSWrite: %v", err)
	}
	written, err := featuregate.ReadLedger(dataDir)
	if err != nil {
		t.Fatalf("ReadLedger after the write: %v", err)
	}
	added := slices.DeleteFunc(written, featuregate.IsDataFeature)
	if !slices.Equal(added, started) {
		t.Fatalf("features other than data features after the write: %v, want %v", added, started)
	}
	if again, err := featuregate.ReadLedger(dataDir); err != nil || !slices.Contains(again, featuregate.TimeSeriesData) || len(again) != len(started)+1 {
		t.Fatalf("ledger after the write = %v, %v; want %v and %s", again, err, started, featuregate.TimeSeriesData)
	}
}
