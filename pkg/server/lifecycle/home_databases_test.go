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
	"github.com/jeremyhahn/go-qrdb/internal/homevector"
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
	SweepServices(tenantID string) *server.DatabaseServices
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

// TestHomeServices_SweepLeavesAnIdleHomeIdle: the schedulers read the open
// home's records without making it look used, so the pool closes it, and they
// neither open it again nor pass a closed gate. A tenant's own call does count
// as a use.
func TestHomeServices_SweepLeavesAnIdleHomeIdle(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	gate := &closableGate{}
	src := homeDatabaseSource(&homeServiceSource{homes: f.homes, registry: f.reg, gate: gate})
	f.addTenant(t, "acme")
	svcs, err := src.HomeServices("acme")
	if err != nil {
		t.Fatalf("HomeServices: %v", err)
	}
	if err := svcs.KV.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	lastUsed := func() time.Time {
		f.homes.mu.Lock()
		defer f.homes.mu.Unlock()
		since, idle := f.homes.homes["acme"].idleSince()
		if !idle {
			t.Error("the home is in use between calls")
		}
		return since
	}

	used := lastUsed()
	states, ok := src.SweepServices("acme").MVCC.(service.CompactionStateStore)
	if !ok {
		t.Fatal("the home's MVCC engine lists no compaction states")
	}
	if _, err := states.CompactionStates(ctx); err != nil {
		t.Errorf("CompactionStates: %v", err)
	}
	if got := lastUsed(); !got.Equal(used) {
		t.Errorf("a sweep moved the home's last use from %v to %v", used, got)
	}
	if _, err := svcs.KV.Get(ctx, "k"); err != nil {
		t.Errorf("Get by the tenant: %v", err)
	}
	if got := lastUsed(); !got.After(used) {
		t.Error("the tenant's own call does not count as a use")
	}

	gate.closed = true
	if _, err := states.CompactionStates(ctx); !errors.Is(err, errGateClosed) {
		t.Errorf("sweep past a closed gate = %v, want errGateClosed", err)
	}
	gate.closed = false
	f.homes.mu.Lock()
	f.homes.pool.idle = 0
	f.homes.mu.Unlock()
	f.homes.sweepIdle()
	if _, err := states.CompactionStates(ctx); !errors.Is(err, homecoord.ErrHomeUnavailable) {
		t.Errorf("sweep of a closed home = %v, want homecoord.ErrHomeUnavailable", err)
	}
	if f.homeIsOpen("acme") {
		t.Error("the sweep opened the home again")
	}
	if gate.held != 0 {
		t.Errorf("the gate holds %d operations between calls", gate.held)
	}
}

// TestLocalTenantHome_VisitRefusedWhileClosing: a closing home admits no
// visit, as it admits no lease.
func TestLocalTenantHome_VisitRefusedWhileClosing(t *testing.T) {
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	h := &LocalTenantHome{tenantID: "acme", barrier: tb, closing: true}
	src := &homeServiceSource{homes: &LocalTenantHomes{homes: map[string]*LocalTenantHome{"acme": h}}, registry: f.reg}
	if _, _, err := src.visit(context.Background(), "acme"); !errors.Is(err, ErrLocalHomeClosing) {
		t.Errorf("visit of a closing home = %v, want ErrLocalHomeClosing", err)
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

// TestLeasedHomeHost_OpenVectorsReleasesARefusedHome: a home whose vector
// store does not open is released, and its error names the tenant.
func TestLeasedHomeHost_OpenVectorsReleasesARefusedHome(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	gate := &closableGate{}
	src := &homeServiceSource{homes: f.homes, registry: f.reg, gate: gate}
	f.addTenant(t, "acme")
	home, release, err := src.open(ctx, "acme")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer release()
	if err := home.vectors.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	held := gate.held
	svc, drop, err := (&leasedHomeHost{src: src, tenantID: "acme"}).openVectors(ctx)
	var herr *LocalTenantHomeError
	if svc != nil || drop != nil || !errors.Is(err, homevector.ErrClosed) || !errors.As(err, &herr) || herr.TenantID != "acme" {
		t.Errorf("openVectors = %v, %v; want acme's ErrClosed", svc, err)
	}
	if gate.held != held {
		t.Errorf("the gate holds %d operations after the refusal, want %d", gate.held, held)
	}
}

// TestLeasedHome_EveryCallReturnsTheRefusal: no call of a home's host or watch
// service reaches the store past a closed gate.
func TestLeasedHome_EveryCallReturnsTheRefusal(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	gate := &closableGate{}
	src := &homeServiceSource{homes: f.homes, registry: f.reg, gate: gate}
	f.addTenant(t, "acme")
	h := &leasedHomeHost{src: src, tenantID: "acme"}
	w := &leasedHomeWatch{host: h}
	calls := map[string]func() error{
		"SyncPropose": func() error { _, err := h.SyncPropose(ctx, 0, nil); return err },
		"SyncRead":    func() error { _, err := h.SyncRead(ctx, 0, nil); return err },
		"ProposeWithMode": func() error {
			_, err := h.ProposeWithMode(ctx, 0, nil, writemode.Sync)
			return err
		},
		"StaleRead": func() error { _, err := h.StaleRead(ctx, 0, nil); return err },
		"ReadWithConsistency": func() error {
			_, err := h.ReadWithConsistency(ctx, 0, nil, consistency.ReadOptions{})
			return err
		},
		"FollowerRead": func() error { _, err := h.FollowerRead(ctx, 0, nil); return err },
		"LeaderID":     func() error { _, _, err := h.LeaderID(0); return err },
		"ShardInfo":    func() error { _, err := h.ShardInfo(0); return err },
		"Watch":        func() error { _, err := w.Watch(ctx, "k"); return err },
		"WatchPrefix":  func() error { _, err := w.WatchPrefix(ctx, "k"); return err },
		"WatchEntity":  func() error { _, err := w.WatchEntity(ctx, &service.WatchEntityRequest{}); return err },
		"WatchEntityType": func() error {
			_, err := w.WatchEntityType(ctx, &service.WatchEntityTypeRequest{})
			return err
		},
	}
	for name, call := range calls {
		gate.closed = false
		if err := call(); errors.Is(err, errGateClosed) {
			t.Errorf("%s past an open gate = %v", name, err)
		}
		gate.closed = true
		if err := call(); !errors.Is(err, errGateClosed) {
			t.Errorf("%s past a closed gate = %v, want errGateClosed", name, err)
		}
	}
	if gate.held != 0 {
		t.Errorf("refused calls left the gate holding %d operations", gate.held)
	}
}
