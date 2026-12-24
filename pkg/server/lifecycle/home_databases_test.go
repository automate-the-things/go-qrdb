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

package lifecycle

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// homeDatabaseSource is what the server serves a tenant's databases from.
type homeDatabaseSource interface {
	homeServicesSource
	HomeServices(tenantID string) (*server.DatabaseServices, error)
}

// TestHomeServices_OpenTheHomeForEachCall: the engines a tenant's databases
// are served from reach the home's own store, enforce the node's limits, and
// hold neither the home nor the gate between calls. The same engines are
// refused past a closed gate and once the tenant is sealed.
func TestHomeServices_OpenTheHomeForEachCall(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	gate := &closableGate{}
	n := &Node{
		StoreResolver: &homeRouterResolver{}, homeBackend: database.BackendMemory,
		homeLimits: homeLimits{timeSeries: []service.TimeSeriesServiceOption{service.WithMaxMetrics(1)}},
	}
	if !AttachLocalTenantHomes(n, f.reg, gate) {
		t.Fatal("AttachLocalTenantHomes refused")
	}
	t.Cleanup(func() { _ = n.localHomes.Close() })
	src, ok := homecoord.HomeServices(f.reg).(homeDatabaseSource)
	if !ok {
		t.Fatalf("published source is %T", homecoord.HomeServices(f.reg))
	}
	tb := f.addTenant(t, "acme")

	svcs, err := src.HomeServices("acme")
	if err != nil {
		t.Fatalf("HomeServices: %v", err)
	}
	if again, err := src.HomeServices("acme"); err != nil || again != svcs {
		t.Errorf("HomeServices again = %p, %v; want the same %p", again, err, svcs)
	}
	if _, err := src.HomeServices("nobody"); err == nil {
		t.Error("an unknown tenant has home services")
	}

	watcher, err := svcs.Watch.WatchPrefix(ctx, "k")
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	t.Cleanup(func() { _ = watcher.Close() })
	if one, err := svcs.Watch.Watch(ctx, "k"); err != nil {
		t.Errorf("Watch: %v", err)
	} else {
		_ = one.Close()
	}
	if err := svcs.KV.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	select {
	case <-watcher.Events():
	case <-time.After(5 * time.Second):
		t.Error("the watch saw no event of the write")
	}
	if err := svcs.KV.PutWithMode(ctx, "k2", []byte("v"), writemode.Sync); err != nil {
		t.Errorf("PutWithMode: %v", err)
	}
	if got, err := svcs.KV.GetStale(ctx, "k"); err != nil || string(got) != "v" {
		t.Errorf("GetStale = %q, %v", got, err)
	}
	for _, level := range []consistency.Level{consistency.Strong, consistency.Linearizable, consistency.Eventual} {
		if got, err := svcs.KV.GetWithConsistency(ctx, "k", consistency.ReadOptions{Consistency: level}); err != nil || string(got) != "v" {
			t.Errorf("GetWithConsistency(%v) = %q, %v", level, got, err)
		}
	}
	opened, release, err := src.OpenHomeServices(ctx, "acme")
	if err != nil {
		t.Fatalf("OpenHomeServices: %v", err)
	}
	if got, err := opened.KV.Get(ctx, "k"); err != nil || string(got) != "v" {
		t.Errorf("the home store reads %q, %v; want the record", got, err)
	}
	release()

	if err := svcs.TimeSeries.Write(ctx, "m1", 1, time.Now(), nil); err != nil {
		t.Fatalf("first metric: %v", err)
	}
	var limit *service.MetricLimitError
	if err := svcs.TimeSeries.Write(ctx, "m2", 1, time.Now(), nil); !errors.As(err, &limit) {
		t.Errorf("metric past the node's limit = %v, want *service.MetricLimitError", err)
	}
	if !svcs.MVCC.(service.ShardLeader).LeadsShard() {
		t.Error("the home's store does not lead itself")
	}
	if gate.held != 0 {
		t.Errorf("the gate holds %d operations between calls", gate.held)
	}

	gate.closed = true
	if _, err := svcs.KV.Get(ctx, "k"); !errors.Is(err, errGateClosed) {
		t.Errorf("Get past a closed gate = %v, want errGateClosed", err)
	}
	gate.closed = false
	if err := tb.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := svcs.KV.Put(ctx, "k", []byte("w")); err == nil {
		t.Error("a write was stored in a sealed tenant's home")
	}
	if _, err := svcs.Watch.WatchPrefix(ctx, "k"); err == nil {
		t.Error("a sealed tenant's home was watched")
	}
	if gate.held != 0 {
		t.Errorf("refused calls left the gate holding %d operations", gate.held)
	}
}

// TestLeasedHomeHost_IsAStandaloneHost: the host names no Raft peer, leads
// its own store, and closing it leaves the home to LocalTenantHomes.
func TestLeasedHomeHost_IsAStandaloneHost(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	n := &Node{StoreResolver: &homeRouterResolver{}, homeBackend: database.BackendMemory}
	if !AttachLocalTenantHomes(n, f.reg, &closableGate{}) {
		t.Fatal("AttachLocalTenantHomes refused")
	}
	t.Cleanup(func() { _ = n.localHomes.Close() })
	f.addTenant(t, "acme")
	src := homecoord.HomeServices(f.reg).(*homeServiceSource)
	h := &leasedHomeHost{src: src, tenantID: "acme"}
	if h.ID() != database.TenantHomeName || h.RaftAddress() != "" || h.NodeIdentity() != "" {
		t.Errorf("host = %q, %q, %q", h.ID(), h.RaftAddress(), h.NodeIdentity())
	}
	if err := h.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	if _, _, err := h.LeaderID(0); err != nil {
		t.Errorf("LeaderID: %v", err)
	}
	if err := service.NewKVService(h, 0).Put(ctx, "k", []byte("v")); err != nil {
		t.Errorf("Put after Close: %v", err)
	}
	if _, _, err := (&leasedHomeHost{src: src, tenantID: "nobody"}).LeaderID(0); err == nil {
		t.Error("an unknown tenant's home reports a leader")
	}
}
