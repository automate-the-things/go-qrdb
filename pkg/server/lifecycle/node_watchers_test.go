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

package lifecycle

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

func TestStartNodeWatchers_NothingToStart(t *testing.T) {
	for name, n := range map[string]*Node{"nil node": nil, "bare node": {}} {
		t.Run(name, func(t *testing.T) {
			if err := StartNodeWatchers(context.Background(), n); err != nil {
				t.Fatalf("StartNodeWatchers = %v, want nil", err)
			}
		})
	}
}

// Each watcher is started under the caller's context and is the node's own
// work, and a failure to start one is reported, not swallowed.
func TestStartNodeWatchers_StartsAndReportsEachWatcher(t *testing.T) {
	ctx := context.Background()
	watcher := newCertProviderWithWatch(nil)
	n := &Node{CertProv: watcher}
	if err := StartNodeWatchers(ctx, n); err != nil {
		t.Fatalf("StartNodeWatchers: %v", err)
	}
	if watcher.watchCalls != 1 {
		t.Fatalf("Key B eviction watch started %d times, want once", watcher.watchCalls)
	}
	if err := n.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	select {
	case <-watcher.exited:
	default:
		t.Fatal("the Key B eviction watch was still running when Stop returned")
	}

	failing := newCertProviderWithWatch(errors.New("hub unavailable"))
	if err := StartNodeWatchers(ctx, &Node{CertProv: failing}); !errors.Is(err, failing.watchErr) {
		t.Fatalf("StartNodeWatchers = %v, want %v", err, failing.watchErr)
	}
}

// The sweep of abandoned reservations runs on the node, and is over once Stop
// returns or the caller's context has ended, even when that finds it in the
// middle of a layer's question.
func TestStartNodeWatchers_ReservationSweepEndsWithTheNode(t *testing.T) {
	interval := reservationSweepInterval
	reservationSweepInterval = time.Millisecond
	t.Cleanup(func() { reservationSweepInterval = interval })

	for name, end := range map[string]func(cancel context.CancelFunc, n *Node){
		"Stop":     func(_ context.CancelFunc, n *Node) { _ = n.Stop(context.Background()) },
		"StopWork": func(_ context.CancelFunc, n *Node) { n.StopWork() },
		"the caller's context": func(cancel context.CancelFunc, n *Node) {
			cancel()
			n.work.wg.Wait()
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			n := &Node{Reservations: abandonedReservation(t)}
			asked, exited := make(chan struct{}), make(chan struct{})
			if err := n.Reservations.RegisterExists("quicbaas", func(ctx context.Context, _ string, _ tenant.ReservationHolder) (bool, error) {
				close(asked)
				<-ctx.Done()
				time.Sleep(20 * time.Millisecond)
				close(exited)
				return false, ctx.Err()
			}); err != nil {
				t.Fatalf("RegisterExists: %v", err)
			}
			if err := StartNodeWatchers(ctx, n); err != nil {
				t.Fatalf("StartNodeWatchers: %v", err)
			}
			select {
			case <-asked:
			case <-time.After(30 * time.Second):
				t.Fatal("the sweep did not ask for the abandoned reservation")
			}
			end(cancel, n)
			select {
			case <-exited:
			default:
				t.Fatal("the sweep was still running")
			}
			// On a stopped node nothing starts; a second question would close
			// asked again.
			n.StopWork()
			if err := StartNodeWatchers(t.Context(), n); err != nil {
				t.Fatalf("StartNodeWatchers on a stopped node: %v", err)
			}
			time.Sleep(10 * time.Millisecond)
		})
	}
}

// abandonedReservation returns reservations with one of tenant acme whose time
// has passed.
func abandonedReservation(t *testing.T) *tenant.Reservations {
	t.Helper()
	dimensions := quota.NewRegistry(false)
	if err := dimensions.Register("quicbaas", quota.Dimension{Name: "quicbaas.units", Unit: "units", Kind: quota.DimensionQuota, Default: 1}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	barriers, _, _ := sealtest.PooledRegistry(t, sealtest.UnsealedBarrier(t))
	svc, err := tenant.NewTenantService(seal.NewMemoryBackend(), barriers, slog.New(slog.DiscardHandler),
		tenant.WithPlanRecord(dimensions, nil))
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	if _, err := svc.CreateTenant(t.Context(), "acme", "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	reservations, err := tenant.NewReservations(svc, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewReservations: %v", err)
	}
	if err := reservations.Reserve(t.Context(), "acme", tenant.ReservationHolder{Kind: "quicbaas.unit", ID: "u-1"},
		map[string]int64{"quicbaas.units": 1}, time.Nanosecond); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	return reservations
}
