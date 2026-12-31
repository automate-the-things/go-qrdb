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

package server

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// requireLedger fails unless dir's activation ledger records exactly want.
func requireLedger(t *testing.T, dir string, want ...feature.Feature) {
	t.Helper()
	got, err := featuregate.ReadLedger(dir)
	if err != nil {
		t.Fatalf("ReadLedger: %v", err)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("ledger records %v, want %v", got, want)
	}
}

// newDataFeatureTenantHost is a volume tenant's Host built with rec, and the
// tenant's data root.
func newDataFeatureTenantHost(t *testing.T, rec dataFeatureRecord) (*tenantHost, string) {
	t.Helper()
	reg := newVolumePooledRegistry(t)
	dataRoot, tb := registerVolumeTenant(t, reg, "t1")
	th, err := newTenantHost(context.Background(), "t1", dataRoot, tb, qrdbconfig.ImportSessionConfig{}, qrdbconfig.IndexConfig{}, qrdbconfig.TimeSeriesConfig{}, qrdbconfig.RaftConfig{}, nil, nil, volTestLogger(), rec)
	if err != nil {
		t.Fatalf("newTenantHost: %v", err)
	}
	t.Cleanup(func() { _ = th.Close() })
	return th, dataRoot
}

// soloFeatureGate is a gate over a one-member group that has activated
// nothing.
func soloFeatureGate(t *testing.T) *featuregate.Gate {
	t.Helper()
	gate, err := featuregate.New(featuregate.Config{
		Self:          featuregate.Self{ReplicaID: 1},
		SystemShardID: 1,
		Members:       staticGroups{1: {ConfigChangeID: 1, Replicas: map[uint64]string{1: "127.0.0.1:63911"}}},
	})
	if err != nil {
		t.Fatalf("featuregate.New: %v", err)
	}
	return gate
}

// A volume tenant's first time-series write is recorded in the node's own
// data directory, the one a starting binary checks, and not in the tenant's
// data root; the tenant's start records nothing.
func TestTenantHost_RecordsDataFeatureInTheNodeLedger(t *testing.T) {
	nodeDir := t.TempDir()
	th, dataRoot := newDataFeatureTenantHost(t, dataFeatureRecord{ledgerDir: nodeDir})
	requireLedger(t, nodeDir)

	assertTimeSeriesLeg(context.Background(), t, th.services.TimeSeries, "", "cpu")
	requireLedger(t, nodeDir, featuregate.TimeSeriesData)
	requireLedger(t, dataRoot)
}

// On a gated node a volume tenant's time-series write is refused until the
// cluster has activated the feature, and the ledger is left to the gate.
func TestTenantHost_GatedNodeRefusesAnInactiveDataFeature(t *testing.T) {
	nodeDir := t.TempDir()
	th, _ := newDataFeatureTenantHost(t, dataFeatureRecord{gate: soloFeatureGate(t), ledgerDir: nodeDir})
	ctx := context.Background()

	at := time.Now()
	err := th.services.TimeSeries.Write(ctx, "cpu", 1, at, nil)
	var inactive *feature.NotActiveError
	if !errors.As(err, &inactive) || inactive.Feature != featuregate.TimeSeriesData {
		t.Fatalf("Write before activation = %v (%T), want *feature.NotActiveError for %s", err, err, featuregate.TimeSeriesData)
	}
	points, err := th.services.TimeSeries.Query(ctx, "cpu", at.Add(-time.Minute), at.Add(time.Minute))
	if err != nil || len(points) != 0 {
		t.Fatalf("Query after the refusal = %v, %v; want no point", points, err)
	}
	requireLedger(t, nodeDir)
	if err := th.services.KV.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("KV.Put on a gated node's tenant host: %v", err)
	}
}

// A dedicated raft database on a node without a gate records its first
// time-series write in the node's data directory.
func TestRaftBackendFactory_RecordsDataFeatureInTheNodeLedger(t *testing.T) {
	host, _ := newSharedTestHost(t)
	reg := newVolumePooledRegistry(t)
	src := newFakeRaftInfoSource()
	nodeDir := t.TempDir()
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src, volTestLogger(), withLedgerDir(nodeDir))
	t.Cleanup(func() { _ = f.CloseAll() })
	dataRoot, _ := registerVolumeTenant(t, reg, "rt")
	src.add("rt", "app", 1000, dataRoot)

	ctx := context.Background()
	svcs, err := f.Services(ctx, "rt", "app")
	if err != nil {
		t.Fatalf("Services: %v", err)
	}
	requireLedger(t, nodeDir)
	assertTimeSeriesLeg(ctx, t, svcs.TimeSeries, "", "cpu")
	requireLedger(t, nodeDir, featuregate.TimeSeriesData)
}
