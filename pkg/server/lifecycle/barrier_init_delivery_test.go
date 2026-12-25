// Copyright (c) 2026 Jeremy Hahn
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
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// deliveryWiringDouble is a tenant service that records the init delivery it
// is wired with.
type deliveryWiringDouble struct {
	tenant.TenantServicer
	delivery tenant.BarrierInitDelivery
}

func (d *deliveryWiringDouble) SetBarrierInitDelivery(delivery tenant.BarrierInitDelivery) {
	d.delivery = delivery
}

var _ tenant.BarrierInitDeliveryWiring = (*deliveryWiringDouble)(nil)

// newUnpolledDelivery returns a watcherDelivery over bi whose watcher serves
// every tenant barrier and never polls on its own, so each delivery a test
// sees is one it asked for.
func newUnpolledDelivery(t *testing.T, bi *BarrierInit) watcherDelivery {
	t.Helper()
	w, err := barrierinit.NewWatcher(barrierinit.WatcherConfig{
		KV:      bi.KV,
		Anchors: bi.anchors,
		Serves:  func(context.Context, clusterseal.Barrier) (bool, error) { return true, nil },
		Handle:  (&barrierInitWatch{init: bi}).handle,
		Logger:  slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("NewWatcher: %v", err)
	}
	return watcherDelivery{watcher: w}
}

// TestWatcherDelivery_DeliversTheClaimedStatementNow is the regression for
// go-qrdb#812 at the composition: a node asked about a tenant's barrier
// before its watcher polled initializes the barrier from the claimed
// statement on demand.
func TestWatcherDelivery_DeliversTheClaimedStatementNow(t *testing.T) {
	bi, self := newClaimedBarrierInit(t, "acme")
	d := newUnpolledDelivery(t, bi)

	if err := d.DeliverTenantInit(context.Background(), "acme"); err != nil {
		t.Fatalf("DeliverTenantInit: %v", err)
	}
	select {
	case got := <-self.calls:
		if want := (selfInitCall{tenantID: "acme", strategy: seal.StrategyNone, epoch: 1}); got != want {
			t.Fatalf("self-init = %+v, want %+v", got, want)
		}
	default:
		t.Fatal("DeliverTenantInit returned before the barrier was initialized")
	}
}

func TestWatcherDelivery_ATenantWithNoStatementDeliversNothing(t *testing.T) {
	bi, self := newClaimedBarrierInit(t, "acme")
	d := newUnpolledDelivery(t, bi)

	if err := d.DeliverTenantInit(context.Background(), "globex"); err != nil {
		t.Fatalf("DeliverTenantInit: %v", err)
	}
	select {
	case got := <-self.calls:
		t.Fatalf("self-init %+v for a tenant with no statement", got)
	default:
	}
}

// The watcher a node starts is the delivery its tenant service answers holder
// quorum requests through; a tenant service that takes none still gets the
// watcher.
func TestRunBarrierInitWatcher_WiresTheTenantServiceDelivery(t *testing.T) {
	ctx := context.Background()
	serves := func(context.Context, clusterseal.Barrier) (bool, error) { return false, nil }
	handle := func(context.Context, barrierinit.InitStatement) error { return nil }

	for name, tc := range map[string]struct {
		svc   tenant.TenantServicer
		wired func(tenant.TenantServicer) bool
	}{
		"wiring": {
			svc:   &deliveryWiringDouble{},
			wired: func(s tenant.TenantServicer) bool { return s.(*deliveryWiringDouble).delivery != nil },
		},
		"no wiring": {svc: unwiredTenantService{}, wired: func(tenant.TenantServicer) bool { return true }},
		"no tenant": {wired: func(tenant.TenantServicer) bool { return true }},
	} {
		t.Run(name, func(t *testing.T) {
			bi, _ := newClaimedBarrierInit(t, "acme")
			n := &Node{BarrierInit: bi, Tenant: tc.svc}
			if err := runBarrierInitWatcher(n, serves, handle, slog.New(slog.DiscardHandler)); err != nil {
				t.Fatalf("runBarrierInitWatcher: %v", err)
			}
			if !tc.wired(tc.svc) {
				t.Fatal("the tenant service was not wired with the watcher's delivery")
			}
			if err := n.Stop(ctx); err != nil {
				t.Fatalf("Stop: %v", err)
			}
		})
	}
}

// TestRunBarrierInitWatcher_StopsWithTheNodeWork: the watcher is the node's
// own work, so StopWork -- which shutdown calls before it closes the Raft
// hosts -- ends it, and it does not go on polling through a closing host
// until the node's closers run.
func TestRunBarrierInitWatcher_StopsWithTheNodeWork(t *testing.T) {
	bi, _ := newClaimedBarrierInit(t, "acme")
	n := &Node{BarrierInit: bi}
	polled := make(chan context.Context, 1)
	serves := func(ctx context.Context, _ clusterseal.Barrier) (bool, error) {
		select {
		case polled <- ctx:
		default:
		}
		return false, nil
	}
	handle := func(context.Context, barrierinit.InitStatement) error { return nil }
	if err := runBarrierInitWatcher(n, serves, handle, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatalf("runBarrierInitWatcher: %v", err)
	}
	var pollCtx context.Context
	select {
	case pollCtx = <-polled:
	case <-time.After(10 * time.Second):
		t.Fatal("the watcher never polled")
	}

	n.StopWork()

	select {
	case <-pollCtx.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("StopWork left the barrier-init watcher running")
	}
	if err := n.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

// TestRunBarrierInitWatcher_StopsOnAClosedRaftHost pins the closed-host check
// the node hands the watcher: a poll that fails with go-quicraft's
// ErrClosed, wrapped as a read through the host wraps it, ends the watcher
// on its own, before any StopWork, instead of polling the closed host again.
func TestRunBarrierInitWatcher_StopsOnAClosedRaftHost(t *testing.T) {
	bi, _ := newClaimedBarrierInit(t, "acme")
	n := &Node{BarrierInit: bi}
	var calls atomic.Int32
	serves := func(context.Context, clusterseal.Barrier) (bool, error) {
		calls.Add(1)
		return false, fmt.Errorf("read placement through raft: %w", quicraft.ErrClosed)
	}
	handle := func(context.Context, barrierinit.InitStatement) error { return nil }
	logs := &lockedBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	if err := runBarrierInitWatcher(n, serves, handle, logger); err != nil {
		t.Fatalf("runBarrierInitWatcher: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(logs.String(), "raft host closed; watcher stopping") {
		if time.Now().After(deadline) {
			t.Fatalf("the watcher did not stop on a closed Raft host; serves called %d times; log:\n%s", calls.Load(), logs.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if strings.Contains(logs.String(), "poll incomplete; retrying") {
		t.Errorf("the watcher treated a closed host as retryable; log:\n%s", logs.String())
	}
	if err := n.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

// TestRaftHostClosed checks the predicate against go-quicraft's sentinel as
// callers see it -- wrapped, and joined with other errors -- and refuses an
// error that only looks alike.
func TestRaftHostClosed(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{quicraft.ErrClosed, true},
		{fmt.Errorf("scan: %w", quicraft.ErrClosed), true},
		{errors.Join(errors.New("scan"), quicraft.ErrClosed), true},
		{errors.New("quicraft: host closed"), false},
		{context.Canceled, false},
		{nil, false},
	} {
		if got := raftHostClosed(tc.err); got != tc.want {
			t.Errorf("raftHostClosed(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}
