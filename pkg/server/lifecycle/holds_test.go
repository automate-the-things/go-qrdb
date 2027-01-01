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
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/holds"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

const holdsWait = 10 * time.Second

var (
	acmeUnpaid = holds.ID{Kind: "tenant", Target: "acme", Source: "billing"}
	errAudit   = errors.New("audit sink down")
)

// holdsNode builds a node over a memory engine, with an audit trail. adjust, if
// any, changes its Infra first.
func holdsNode(t *testing.T, adjust func(*Infra)) *Node {
	t.Helper()
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	eng, err := engine.NewMVCCEngine(memory.NewStorage(), engine.WithMVCCWatchHub(hub))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	infra := Infra{Host: host, WatchHub: hub, DataDir: t.TempDir(), AuditLogger: audit.NewRingBuffer(16)}
	if adjust != nil {
		adjust(&infra)
	}
	n, err := BuildServices(context.Background(), infra)
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	return n
}

// billingRegistry knows the kind "tenant" and the source "billing", which ada
// may act as.
func billingRegistry(t *testing.T) *holds.Registry {
	t.Helper()
	reg := holds.NewRegistry()
	if err := registerBilling(reg); err != nil {
		t.Fatalf("register: %v", err)
	}
	return reg
}

func registerBilling(reg *holds.Registry) error {
	onlyAda := func(_ context.Context, id *auth.Identity) error {
		if id.Subject != "ada" {
			return errors.New("not ada")
		}
		return nil
	}
	return errors.Join(reg.RegisterKind("tenant"), reg.RegisterSource("billing", onlyAda, "unpaid"))
}

func asAda() context.Context {
	return auth.WithIdentity(context.Background(), &auth.Identity{Subject: "ada", TenantID: "ops"})
}

// eventuallyHeld waits until the node's answer for acme names want. A cached
// answer is dropped by the watch, shortly after the write is applied.
func eventuallyHeld(t *testing.T, n *Node, want ...string) {
	t.Helper()
	deadline := time.Now().Add(holdsWait)
	for {
		held, sources, err := n.Holds.IsHeld(context.Background(), "tenant", "acme")
		if err != nil || held != (len(sources) > 0) {
			t.Fatalf("IsHeld = %v, %q, %v", held, sources, err)
		}
		if slices.Equal(sources, want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("IsHeld sources = %q, want %q", sources, want)
		}
		time.Sleep(time.Millisecond)
	}
}

func nextHoldEvent(t *testing.T, l *holds.Listener) (holds.Event, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), holdsWait)
	defer cancel()
	return l.Next(ctx)
}

// The node's service places, answers and lifts through the node's own store,
// for the names the embedder registered, and raises each change through the
// node's own watch.
func TestBuildServices_HoldsFromInfraRegistry(t *testing.T) {
	reg := billingRegistry(t)
	n := holdsNode(t, func(i *Infra) { i.HoldRegistry = reg })
	if n.Holds.Registry() != reg {
		t.Fatal("the node's holds do not use the registry it was given")
	}
	if err := StartNodeWatchers(context.Background(), n); err != nil {
		t.Fatalf("StartNodeWatchers: %v", err)
	}
	l := n.Holds.Listen()
	eventuallyHeld(t, n)

	if placed, err := n.Holds.Place(asAda(), acmeUnpaid, "unpaid", "invoice 7"); err != nil || !placed {
		t.Fatalf("Place = %v, %v, want it placed", placed, err)
	}
	eventuallyHeld(t, n, "billing")
	key, err := acmeUnpaid.Key()
	if err != nil {
		t.Fatalf("Key: %v", err)
	}
	if _, err := n.KV.Get(context.Background(), key); err != nil {
		t.Fatalf("the hold is not in the node's store: %v", err)
	}

	if lifted, err := n.Holds.Lift(asAda(), acmeUnpaid); err != nil || !lifted {
		t.Fatalf("Lift = %v, %v, want it lifted", lifted, err)
	}
	eventuallyHeld(t, n)
	for _, want := range []holds.Change{holds.ChangePlaced, holds.ChangeLifted} {
		if ev, err := nextHoldEvent(t, l); err != nil || ev != (holds.Event{Change: want, ID: acmeUnpaid}) {
			t.Fatalf("event = %+v, %v, want %s %+v", ev, err, want, acmeUnpaid)
		}
	}
}

// refusingSink refuses every audit record.
type refusingSink struct{ audit.AuditLogger }

func (refusingSink) Emit(context.Context, audit.AuditEvent) error { return errAudit }

// A placing is recorded on the node's own trail. When the trail refuses the
// record, the node's failure posture decides whether the hold is placed.
func TestBuildServices_HoldsAuditUsesInfraLoggerAndPolicy(t *testing.T) {
	for name, tc := range map[string]struct {
		sink   audit.AuditLogger
		policy audit.FailurePolicy
		placed bool
	}{
		"recorded":             {audit.NewRingBuffer(16), audit.FailClosed, true},
		"refused, fail closed": {refusingSink{audit.NewRingBuffer(1)}, audit.FailClosed, false},
		"refused, fail open":   {refusingSink{audit.NewRingBuffer(1)}, audit.FailOpen, true},
	} {
		t.Run(name, func(t *testing.T) {
			reg := billingRegistry(t)
			n := holdsNode(t, func(i *Infra) {
				i.HoldRegistry, i.AuditLogger, i.AuditFailurePolicy = reg, tc.sink, tc.policy
			})
			placed, err := n.Holds.Place(asAda(), acmeUnpaid, "unpaid", "")
			if placed != tc.placed || (err == nil) != tc.placed || (err != nil && !errors.Is(err, errAudit)) {
				t.Fatalf("Place = %v, %v, want placed %v", placed, err, tc.placed)
			}
			held, _, err := n.Holds.IsHeld(context.Background(), "tenant", "acme")
			if err != nil || held != tc.placed {
				t.Fatalf("IsHeld = %v, %v, want %v", held, err, tc.placed)
			}
			ring, ok := tc.sink.(*audit.RingBuffer)
			if !ok {
				return
			}
			if !slices.ContainsFunc(ring.Snapshot(), func(ev audit.AuditEvent) bool {
				return ev.Action == "hold.place" && ev.Actor == "ada" && ev.Outcome == audit.OutcomeSuccess
			}) {
				t.Fatalf("the node's trail holds no record of the placing: %+v", ring.Snapshot())
			}
		})
	}
}

// A node without an audit trail refuses to place and to lift under fail
// closed, which is the posture of a node that names none. Under fail open it
// does both.
func TestBuildServices_HoldsWithoutAnAuditTrail(t *testing.T) {
	for policy, changes := range map[audit.FailurePolicy]bool{audit.FailClosed: false, audit.FailOpen: true} {
		t.Run(policy.String(), func(t *testing.T) {
			n := holdsNode(t, func(i *Infra) {
				i.HoldRegistry, i.AuditLogger, i.AuditFailurePolicy = billingRegistry(t), nil, policy
			})
			check := func(call string, changed bool, err error) {
				t.Helper()
				var gate *audit.GateError
				if changed != changes || (err == nil) != changes || (err != nil && !errors.As(err, &gate)) {
					t.Fatalf("%s = %v, %v, want a change: %v", call, changed, err, changes)
				}
			}
			placed, err := n.Holds.Place(asAda(), acmeUnpaid, "unpaid", "")
			check("Place", placed, err)
			held, _, err := n.Holds.IsHeld(context.Background(), "tenant", "acme")
			if err != nil || held != changes {
				t.Fatalf("IsHeld = %v, %v, want %v", held, err, changes)
			}
			lifted, err := n.Holds.Lift(asAda(), acmeUnpaid)
			check("Lift", lifted, err)
		})
	}
}

// Without a registry of the embedder's no hold can be placed, whether a target
// is held is still answered, and what is registered on the node's own registry
// later is known.
func TestBuildServices_HoldsWithoutRegistry(t *testing.T) {
	n := holdsNode(t, nil)
	var unknown *holds.UnregisteredError
	if placed, err := n.Holds.Place(asAda(), acmeUnpaid, "unpaid", ""); placed || !errors.As(err, &unknown) {
		t.Fatalf("Place = %v, %v, want an UnregisteredError", placed, err)
	}
	if held, sources, err := n.Holds.IsHeld(context.Background(), "tenant", "acme"); held || len(sources) != 0 || err != nil {
		t.Fatalf("IsHeld = %v, %q, %v, want not held", held, sources, err)
	}

	if err := registerBilling(n.Holds.Registry()); err != nil {
		t.Fatalf("register: %v", err)
	}
	if placed, err := n.Holds.Place(asAda(), acmeUnpaid, "unpaid", ""); err != nil || !placed {
		t.Fatalf("Place after registering = %v, %v, want it placed", placed, err)
	}
	if other := holdsNode(t, nil); other.Holds.Registry() == n.Holds.Registry() {
		t.Fatal("two nodes share a registry neither was given")
	}
}

// slowWatches counts the open watches on the hold records. The Close of the
// slow-th of them, from 0, takes a while.
type slowWatches struct {
	service.WatchServicer
	slow, opened int
	open         atomic.Int64
}

func (w *slowWatches) WatchPrefix(ctx context.Context, prefix string, opts ...watch.WatchOption) (watch.Watcher, error) {
	got, err := w.WatchServicer.WatchPrefix(ctx, prefix, opts...)
	if err != nil || prefix != holds.KeyPrefix {
		return got, err
	}
	var delay time.Duration
	if w.opened == w.slow {
		delay = 100 * time.Millisecond
	}
	w.opened++
	w.open.Add(1)
	return &slowWatcher{Watcher: got, open: &w.open, delay: delay}, nil
}

type slowWatcher struct {
	watch.Watcher
	open  *atomic.Int64
	delay time.Duration
}

func (w *slowWatcher) CreatedRevision() (int64, bool) { return watch.CreatedRevision(w.Watcher) }

func (w *slowWatcher) Close() error {
	time.Sleep(w.delay)
	w.open.Add(-1)
	return w.Watcher.Close()
}

// heldWatches holds up one step of the start of the followers, until release
// closes: the opening of the at-th watch on the hold records, from 0, or its
// Close.
type heldWatches struct {
	*slowWatches
	closing          bool
	at, asked        int
	reached, release chan struct{}
}

func (w *heldWatches) hold() {
	close(w.reached)
	<-w.release
}

func (w *heldWatches) WatchPrefix(ctx context.Context, prefix string, opts ...watch.WatchOption) (watch.Watcher, error) {
	if prefix != holds.KeyPrefix {
		return w.slowWatches.WatchPrefix(ctx, prefix, opts...)
	}
	here := w.asked == w.at
	w.asked++
	if here && !w.closing {
		w.hold()
	}
	got, err := w.slowWatches.WatchPrefix(ctx, prefix, opts...)
	if err != nil || !here || !w.closing {
		return got, err
	}
	return &heldWatcher{Watcher: got, hold: w.hold}, nil
}

type heldWatcher struct {
	watch.Watcher
	hold func()
}

func (w *heldWatcher) CreatedRevision() (int64, bool) { return watch.CreatedRevision(w.Watcher) }

func (w *heldWatcher) Close() error {
	w.hold()
	return w.Watcher.Close()
}

// Stop waits for followers that are still starting, whichever step they are
// at, and leaves no watch open.
func TestNodeStop_WaitsForHoldsFollowersThatStart(t *testing.T) {
	for name, step := range map[string]struct {
		at      int
		closing bool
	}{
		"opening the watch of the answers": {at: 0},
		"opening the watch of the events":  {at: 1},
		"closing the watch of the history": {at: 2, closing: true},
	} {
		t.Run(name, func(t *testing.T) {
			n := holdsNode(t, nil)
			watches := &heldWatches{
				slowWatches: &slowWatches{WatchServicer: n.Watch, slow: -1},
				at:          step.at, closing: step.closing,
				reached: make(chan struct{}), release: make(chan struct{}),
			}
			n.Watch = watches
			started, stopped := make(chan error, 1), make(chan error, 1)
			go func() { started <- StartNodeWatchers(context.Background(), n) }()
			select {
			case <-watches.reached:
			case <-time.After(holdsWait):
				t.Fatal("the followers did not get to the step")
			}
			go func() { stopped <- n.Stop(context.Background()) }()
			select {
			case err := <-stopped:
				close(watches.release)
				t.Fatalf("Stop = %v while the followers were starting", err)
			case <-time.After(200 * time.Millisecond):
			}
			close(watches.release)
			select {
			case err := <-stopped:
				if err != nil {
					t.Fatalf("Stop: %v", err)
				}
			case <-time.After(holdsWait):
				t.Fatal("Stop did not return once the followers had started")
			}
			if open := watches.open.Load(); open != 0 {
				t.Fatalf("%d watches on the holds are still open", open)
			}
			// What a start that Stop cut short reports is not fixed.
			select {
			case <-started:
			case <-time.After(holdsWait):
				t.Fatal("StartNodeWatchers did not return")
			}
		})
	}
}

// Stop returns once the follower of the answers and that of the events have
// both ended, whichever takes longer, and the listeners with them. A node that
// has stopped starts neither.
func TestNodeStop_EndsTheHoldsFollowers(t *testing.T) {
	requireStopped := func(t *testing.T, watches *slowWatches, l *holds.Listener) {
		t.Helper()
		if open := watches.open.Load(); open != 0 {
			t.Fatalf("%d watches on the holds are still open", open)
		}
		var ended *holds.ListenerEndedError
		if ev, err := nextHoldEvent(t, l); !errors.As(err, &ended) {
			t.Fatalf("Next = %+v, %v, want a ListenerEndedError", ev, err)
		}
	}
	for slow, name := range []string{"slow first watch", "slow second watch"} {
		t.Run(name, func(t *testing.T) {
			n := holdsNode(t, nil)
			watches := &slowWatches{WatchServicer: n.Watch, slow: slow}
			n.Watch = watches
			l := n.Holds.Listen()
			if err := StartNodeWatchers(context.Background(), n); err != nil {
				t.Fatalf("StartNodeWatchers: %v", err)
			}
			if open := watches.open.Load(); open != 2 {
				t.Fatalf("%d watches on the holds are open, want one for the answers and one for the events", open)
			}
			if err := n.Stop(context.Background()); err != nil {
				t.Fatalf("Stop: %v", err)
			}
			requireStopped(t, watches, l)
		})
	}
	t.Run("stopped before", func(t *testing.T) {
		n := holdsNode(t, nil)
		watches := &slowWatches{WatchServicer: n.Watch}
		n.Watch = watches
		l := n.Holds.Listen()
		if err := n.Stop(context.Background()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		// A node that never followed its holds ends its listeners too.
		requireStopped(t, watches, l)
		requireStopped(t, watches, n.Holds.Listen())
		// Whether a watch still opens under the ended context is the hub's
		// affair; none may be left.
		_ = startHoldsWatch(context.Background(), n)
		requireStopped(t, watches, l)
	})
}
