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

package main

import (
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The desktop's embedded server records no data feature when it starts, and
// time-series data on its first write.
func TestStartEmbedded_RecordsDataFeatureOnFirstWrite(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))
	dataDir := t.TempDir()
	if err := esb.StartEmbedded(&EmbeddedConfig{StorageBackend: "pebble", DataDir: dataDir}); err != nil {
		t.Fatalf("StartEmbedded: %v", err)
	}
	t.Cleanup(func() { _ = esb.StopEmbedded() })

	started, err := featuregate.ReadLedger(dataDir)
	if err != nil {
		t.Fatalf("ReadLedger after the start: %v", err)
	}
	if slices.ContainsFunc(started, featuregate.IsDataFeature) {
		t.Fatalf("the start recorded %v, want no data feature", started)
	}
	if err := NewTimeSeriesBinding(log, conn).Write("", &transport.TSDataPoint{Metric: "cpu", Value: 1, TimestampNs: 1_700_000_000_000_000_000}); err != nil {
		t.Fatalf("Write: %v", err)
	}
	written, err := featuregate.ReadLedger(dataDir)
	if err != nil {
		t.Fatalf("ReadLedger after the write: %v", err)
	}
	if !slices.Contains(written, featuregate.TimeSeriesData) || len(written) != len(started)+1 {
		t.Fatalf("ledger after the write = %v, want %v and %s", written, started, featuregate.TimeSeriesData)
	}
}

// The raft mode's host records a data feature in the data directory it was
// given, and nothing without one.
func TestHostAdapter_RecordDataFeature(t *testing.T) {
	dataDir := t.TempDir()
	if err := (&hostAdapter{ledger: featuregate.NewDataLedger(dataDir)}).RecordDataFeature(1, featuregate.TimeSeriesData); err != nil {
		t.Fatalf("RecordDataFeature: %v", err)
	}
	got, err := featuregate.ReadLedger(dataDir)
	if err != nil || !slices.Equal(got, []feature.Feature{featuregate.TimeSeriesData}) {
		t.Fatalf("ledger = %v, %v; want %s", got, err, featuregate.TimeSeriesData)
	}
	if err := (&hostAdapter{}).RecordDataFeature(1, featuregate.TimeSeriesData); err != nil {
		t.Fatalf("RecordDataFeature without a ledger: %v", err)
	}
}
