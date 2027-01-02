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

package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/clock"
	"github.com/jeremyhahn/go-qrdb/pkg/clock/clocktest"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// tenantRefusedError stands in for the middleware's typed refusal; the
// service package cannot import the middleware.
type tenantRefusedError struct{ tenantID string }

func (e *tenantRefusedError) Error() string { return "tenant " + e.tenantID + " is not active" }

// testStatusTTL stands in for middleware.TenantStatusTTL: how long an
// admission answered after a fresh status read holds.
const testStatusTTL = time.Second

// switchAdmitter admits until refuse is set, recording each identity and
// whether the context it was asked under was already canceled. Each
// admission holds for the next entry of holds, as an answer from a status
// cache entry holds only for what is left of it, and for testStatusTTL, an
// answer from a fresh read, once holds is exhausted.
type switchAdmitter struct {
	mu         sync.Mutex
	refuse     error
	holds      []time.Duration
	identities []*auth.Identity
	canceled   []bool
}

func (a *switchAdmitter) AdmitStream(ctx context.Context, identity *auth.Identity) (time.Duration, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.identities = append(a.identities, identity)
	a.canceled = append(a.canceled, ctx.Err() != nil)
	if a.refuse != nil {
		return 0, a.refuse
	}
	if len(a.holds) == 0 {
		return testStatusTTL, nil
	}
	holds := a.holds[0]
	a.holds = a.holds[1:]
	return holds, nil
}

// holdFor makes the next admissions hold for d each, in order.
func (a *switchAdmitter) holdFor(d ...time.Duration) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.holds = append(a.holds, d...)
}

func (a *switchAdmitter) set(err error) {
	a.mu.Lock()
	a.refuse = err
	a.mu.Unlock()
}

func (a *switchAdmitter) seen() ([]*auth.Identity, []bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]*auth.Identity(nil), a.identities...), append([]bool(nil), a.canceled...)
}

// admitTestWatcher is a watcher a test pushes responses onto; Close is
// safe from the forwarding goroutine and the test at once.
type admitTestWatcher struct {
	events chan watch.WatchResponse
	closed chan struct{}
	once   sync.Once
	err    error
}

func newAdmitTestWatcher() *admitTestWatcher {
	return &admitTestWatcher{events: make(chan watch.WatchResponse, 4), closed: make(chan struct{})}
}

func (w *admitTestWatcher) Events() <-chan watch.WatchResponse { return w.events }
func (w *admitTestWatcher) WatchID() int64                     { return 7 }
func (w *admitTestWatcher) Err() error                         { return w.err }
func (w *admitTestWatcher) Close() error {
	w.once.Do(func() { close(w.closed) })
	return nil
}

// admitTestService returns the configured watcher and entity channel.
type admitTestService struct {
	WatchServicer
	watcher *admitTestWatcher
	entity  chan WatchEntityEvent
	openErr error
}

func (s *admitTestService) Watch(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
	if s.openErr != nil {
		return nil, s.openErr
	}
	return s.watcher, nil
}

func (s *admitTestService) WatchPrefix(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
	if s.openErr != nil {
		return nil, s.openErr
	}
	return s.watcher, nil
}

func (s *admitTestService) WatchEntity(context.Context, *WatchEntityRequest) (<-chan WatchEntityEvent, error) {
	if s.openErr != nil {
		return nil, s.openErr
	}
	return s.entity, nil
}

func (s *admitTestService) WatchEntityType(context.Context, *WatchEntityTypeRequest) (<-chan WatchEntityEvent, error) {
	if s.openErr != nil {
		return nil, s.openErr
	}
	return s.entity, nil
}

const admitTestEntity EntityType = "user"

func acmeIdentityCtx() (context.Context, *auth.Identity) {
	id := &auth.Identity{Subject: "bob", TenantID: "acme"}
	return auth.WithIdentity(context.Background(), id), id
}

func TestNewAdmittedWatch_NilArgumentsReturnServiceUnchanged(t *testing.T) {
	svc := &admitTestService{}
	if got := NewAdmittedWatch(svc, nil); got != WatchServicer(svc) {
		t.Fatalf("NewAdmittedWatch(svc, nil) = %T, want svc unchanged", got)
	}
	if got := NewAdmittedWatch(nil, &switchAdmitter{}); got != nil {
		t.Fatalf("NewAdmittedWatch(nil, admitter) = %T, want nil", got)
	}
}

// A watch opened while its tenant was admitted ends on its next event once
// the admitter refuses, with the admitter's typed error from Err, and the
// inner watcher is closed.
func TestAdmittedWatch_RefusalEndsStreamOnNextEvent(t *testing.T) {
	for _, open := range []struct {
		name string
		fn   func(WatchServicer, context.Context) (watch.Watcher, error)
	}{
		{"Watch", func(s WatchServicer, ctx context.Context) (watch.Watcher, error) { return s.Watch(ctx, "k") }},
		{"WatchPrefix", func(s WatchServicer, ctx context.Context) (watch.Watcher, error) { return s.WatchPrefix(ctx, "p/") }},
	} {
		t.Run(open.name, func(t *testing.T) {
			inner := newAdmitTestWatcher()
			admitter := &switchAdmitter{}
			ctx, id := acmeIdentityCtx()
			w, err := open.fn(NewAdmittedWatch(&admitTestService{watcher: inner}, admitter), ctx)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer w.Close()

			inner.events <- watch.WatchResponse{Revision: 1}
			if resp, ok := <-w.Events(); !ok || resp.Revision != 1 {
				t.Fatalf("first event = %+v, %v; want revision 1 delivered", resp, ok)
			}

			refusal := &tenantRefusedError{tenantID: "acme"}
			admitter.set(refusal)
			inner.events <- watch.WatchResponse{Revision: 2}
			if resp, ok := <-w.Events(); ok {
				t.Fatalf("event after refusal delivered: %+v", resp)
			}
			var got *tenantRefusedError
			if !errors.As(w.Err(), &got) || got != refusal {
				t.Fatalf("Err() = %v, want the admitter's refusal", w.Err())
			}
			select {
			case <-inner.closed:
			default:
				t.Fatal("inner watcher not closed after refusal")
			}
			ids, _ := admitter.seen()
			if len(ids) != 2 || ids[0] != id || ids[1] != id {
				t.Fatalf("admitted identities = %v, want the opening identity twice", ids)
			}
		})
	}
}

// The check runs under a context detached from the stream's cancellation:
// its answer is about the tenant, not about a client that hung up.
func TestAdmittedWatch_AdmitsUnderDetachedContext(t *testing.T) {
	inner := newAdmitTestWatcher()
	admitter := &switchAdmitter{}
	idCtx, id := acmeIdentityCtx()
	ctx, cancel := context.WithCancel(idCtx)
	w, err := NewAdmittedWatch(&admitTestService{watcher: inner}, admitter).Watch(ctx, "k")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer w.Close()
	cancel()

	inner.events <- watch.WatchResponse{}
	if _, ok := <-w.Events(); !ok {
		t.Fatal("event not delivered")
	}
	ids, canceled := admitter.seen()
	if len(ids) != 1 || ids[0] != id || canceled[0] {
		t.Fatalf("admit saw identities %v canceled %v, want the identity under a live context", ids, canceled)
	}
}

// A context without an identity is handed to the admitter as nil; the
// admitter, not the wrapper, decides (the middleware refuses it).
func TestAdmittedWatch_NoIdentityIsAdmitterDecision(t *testing.T) {
	inner := newAdmitTestWatcher()
	admitter := &switchAdmitter{refuse: auth.ErrUnauthenticated}
	w, err := NewAdmittedWatch(&admitTestService{watcher: inner}, admitter).WatchPrefix(context.Background(), "p/")
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	defer w.Close()
	inner.events <- watch.WatchResponse{}
	if _, ok := <-w.Events(); ok {
		t.Fatal("event delivered without an identity")
	}
	if !errors.Is(w.Err(), auth.ErrUnauthenticated) {
		t.Fatalf("Err() = %v, want ErrUnauthenticated", w.Err())
	}
	if ids, _ := admitter.seen(); len(ids) != 1 || ids[0] != nil {
		t.Fatalf("admitted identities = %v, want one nil", ids)
	}
}

// Without a refusal the wrapper is transparent: the inner watcher's ID,
// its own end and its own error pass through, and Close is idempotent.
func TestAdmittedWatch_TransparentWithoutRefusal(t *testing.T) {
	inner := newAdmitTestWatcher()
	inner.err = errors.New("compacted")
	ctx, _ := acmeIdentityCtx()
	w, err := NewAdmittedWatch(&admitTestService{watcher: inner}, &switchAdmitter{}).Watch(ctx, "k")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	if w.WatchID() != 7 {
		t.Fatalf("WatchID() = %d, want 7", w.WatchID())
	}
	close(inner.events)
	if _, ok := <-w.Events(); ok {
		t.Fatal("Events still open after inner closed")
	}
	if w.Err() != inner.err {
		t.Fatalf("Err() = %v, want the inner watcher's error", w.Err())
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// Close ends the forwarder even while an event is pending delivery.
func TestAdmittedWatch_CloseReleasesPendingDelivery(t *testing.T) {
	inner := newAdmitTestWatcher()
	ctx, _ := acmeIdentityCtx()
	w, err := NewAdmittedWatch(&admitTestService{watcher: inner}, &switchAdmitter{}).Watch(ctx, "k")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	inner.events <- watch.WatchResponse{}
	_ = w.Close()
	for range w.Events() {
	}
	if w.Err() != nil {
		t.Fatalf("Err() after Close = %v, want nil", w.Err())
	}
}

func TestAdmittedWatch_OpenErrorsPropagate(t *testing.T) {
	openErr := errors.New("no such shard")
	svc := NewAdmittedWatch(&admitTestService{openErr: openErr}, &switchAdmitter{})
	ctx, _ := acmeIdentityCtx()
	if _, err := svc.Watch(ctx, "k"); err != openErr {
		t.Fatalf("Watch err = %v", err)
	}
	if _, err := svc.WatchPrefix(ctx, "p/"); err != openErr {
		t.Fatalf("WatchPrefix err = %v", err)
	}
	if _, err := svc.WatchEntity(ctx, &WatchEntityRequest{EntityType: admitTestEntity}); err != openErr {
		t.Fatalf("WatchEntity err = %v", err)
	}
	if _, err := svc.WatchEntityType(ctx, &WatchEntityTypeRequest{EntityType: admitTestEntity}); err != openErr {
		t.Fatalf("WatchEntityType err = %v", err)
	}
}

// entityWatchOpeners opens each kind of entity watch on admitTestEntity.
var entityWatchOpeners = []struct {
	name string
	fn   func(WatchServicer, context.Context) (<-chan WatchEntityEvent, error)
}{
	{"WatchEntity", func(s WatchServicer, ctx context.Context) (<-chan WatchEntityEvent, error) {
		return s.WatchEntity(ctx, &WatchEntityRequest{EntityType: admitTestEntity, ID: "u1"})
	}},
	{"WatchEntityType", func(s WatchServicer, ctx context.Context) (<-chan WatchEntityEvent, error) {
		return s.WatchEntityType(ctx, &WatchEntityTypeRequest{EntityType: admitTestEntity})
	}},
}

// An entity watch delivers admitted events, then ends a refused one with a
// single terminal Canceled event carrying the refusal, like any reasoned
// end.
func TestAdmittedWatch_EntityRefusalDeliversTerminalEvent(t *testing.T) {
	for _, open := range entityWatchOpeners {
		t.Run(open.name, func(t *testing.T) {
			in := make(chan WatchEntityEvent, 2)
			admitter := &switchAdmitter{}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx = auth.WithIdentity(ctx, &auth.Identity{Subject: "bob", TenantID: "acme"})
			out, err := open.fn(NewAdmittedWatch(&admitTestService{entity: in}, admitter), ctx)
			if err != nil {
				t.Fatalf("open: %v", err)
			}

			in <- WatchEntityEvent{EntityType: admitTestEntity, ID: "u1"}
			if ev := <-out; ev.ID != "u1" || ev.Canceled {
				t.Fatalf("first event = %+v, want u1 delivered", ev)
			}

			refusal := &tenantRefusedError{tenantID: "acme"}
			admitter.set(refusal)
			in <- WatchEntityEvent{EntityType: admitTestEntity, ID: "u2"}
			ev, ok := <-out
			if !ok || !ev.Canceled || ev.CancelReason != refusal.Error() || ev.EntityType != admitTestEntity || ev.ID != "" {
				t.Fatalf("event after refusal = %+v (open %v), want one terminal Canceled event", ev, ok)
			}
			if ev, ok := <-out; ok {
				t.Fatalf("event after terminal: %+v", ev)
			}
		})
	}
}

// releaseWatcher is a hub watcher that reports its Close: the hub's
// subscription for it is released.
type releaseWatcher struct {
	*mockWatcher
	once   sync.Once
	closed chan struct{}
}

func (w *releaseWatcher) Close() error {
	w.once.Do(func() { close(w.closed) })
	return nil
}

// A refused entity watch releases its underlying subscription when the relay
// ends, while the stream's context is still live: the hub watcher behind the
// real WatchService is closed, for both entity-watch methods.
func TestAdmittedWatch_EntityRefusalReleasesTheSubscription(t *testing.T) {
	for _, open := range entityWatchOpeners {
		t.Run(open.name, func(t *testing.T) {
			sub := &releaseWatcher{mockWatcher: &mockWatcher{eventsCh: make(chan watch.WatchResponse, 1)}, closed: make(chan struct{})}
			subscribe := func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) { return sub, nil }
			hub := &mockWatchHub{watchFn: subscribe, watchPrefixFn: subscribe}
			ctx, _ := acmeIdentityCtx()
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			refusal := &tenantRefusedError{tenantID: "acme"}
			out, err := open.fn(NewAdmittedWatch(NewWatchService(hub), &switchAdmitter{refuse: refusal}), ctx)
			if err != nil {
				t.Fatalf("open: %v", err)
			}

			sub.eventsCh <- watch.WatchResponse{Revision: 1, Events: []*watch.Event{{
				Type: watch.EventPut,
				Kv:   &kv.KeyValue{Key: []byte(string(admitTestEntity) + "/u1"), Value: []byte(`{}`)},
			}}}
			if ev, ok := <-out; !ok || !ev.Canceled || ev.CancelReason != refusal.Error() {
				t.Fatalf("event after refusal = %+v (open %v), want one terminal Canceled event", ev, ok)
			}
			if ev, ok := <-out; ok {
				t.Fatalf("event after terminal: %+v", ev)
			}
			select {
			case <-sub.closed:
			case <-time.After(10 * time.Second):
				t.Fatal("the refused watch's hub subscription was never released")
			}
			if ctx.Err() != nil {
				t.Fatal("the stream's context ended; the release must not depend on it")
			}
		})
	}
}

// An entity watch closes when its source closes or its stream ends.
func TestAdmittedWatch_EntityEndsWithSourceOrContext(t *testing.T) {
	ctx, _ := acmeIdentityCtx()
	in := make(chan WatchEntityEvent)
	out, err := NewAdmittedWatch(&admitTestService{entity: in}, &switchAdmitter{}).WatchEntityType(ctx, &WatchEntityTypeRequest{EntityType: admitTestEntity})
	if err != nil {
		t.Fatalf("WatchEntityType: %v", err)
	}
	close(in)
	if ev, ok := <-out; ok {
		t.Fatalf("event after source closed: %+v", ev)
	}

	cctx, cancel := context.WithCancel(ctx)
	in = make(chan WatchEntityEvent)
	out, err = NewAdmittedWatch(&admitTestService{entity: in}, &switchAdmitter{}).WatchEntity(cctx, &WatchEntityRequest{EntityType: admitTestEntity, ID: "u1"})
	if err != nil {
		t.Fatalf("WatchEntity: %v", err)
	}
	cancel()
	if ev, ok := <-out; ok {
		t.Fatalf("event after context canceled: %+v", ev)
	}
}

// These tests hold a delivery its consumer is not taking -- nothing reads
// the stream until the assertion -- and drive what happens meanwhile with a
// fake clock and channels (#809).

// signalAdmitter is a switchAdmitter that reports each admission it decides.
type signalAdmitter struct {
	switchAdmitter
	calls chan struct{}
}

func newSignalAdmitter() *signalAdmitter {
	return &signalAdmitter{calls: make(chan struct{}, admittedBacklog+8)}
}

func (a *signalAdmitter) AdmitStream(ctx context.Context, identity *auth.Identity) (time.Duration, error) {
	holds, err := a.switchAdmitter.AdmitStream(ctx, identity)
	a.calls <- struct{}{}
	return holds, err
}

// awaitAdmissions waits for n more admissions.
func awaitAdmissions(t *testing.T, a *signalAdmitter, n int) {
	t.Helper()
	for range n {
		select {
		case <-a.calls:
		case <-time.After(10 * time.Second):
			t.Fatal("admission never ran")
		}
	}
}

// resetClock is a fake clock that signals each completed timer Reset. The
// relay re-arms its lapse timer only after the admission it times has
// returned, so an admission's own signal does not mean the timer carries
// that admission's deadline: advancing the clock before the re-arm fires a
// stale deadline that the re-arm then drains, and the lapse is lost.
type resetClock struct {
	*clocktest.Fake
	resets chan struct{}
}

func newResetClock() *resetClock {
	return &resetClock{Fake: clocktest.New(), resets: make(chan struct{}, admittedBacklog+8)}
}

func (c *resetClock) NewTimer(d time.Duration) clock.Timer {
	return &resetTimer{Timer: c.Fake.NewTimer(d), resets: c.resets}
}

type resetTimer struct {
	clock.Timer
	resets chan<- struct{}
}

func (t *resetTimer) Reset(d time.Duration) bool {
	active := t.Timer.Reset(d)
	t.resets <- struct{}{}
	return active
}

// lapseAdmission waits until the relay has re-armed its lapse timer for
// each of the n admissions so far, then moves the clock past it.
func lapseAdmission(t *testing.T, clk *resetClock, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case <-clk.resets:
		case <-time.After(10 * time.Second):
			t.Fatalf("lapse timer re-armed %d of %d times", i, n)
		}
	}
	clk.Advance(testStatusTTL)
}

var keyWatchOpeners = []struct {
	name string
	fn   func(WatchServicer, context.Context) (watch.Watcher, error)
}{
	{"Watch", func(s WatchServicer, ctx context.Context) (watch.Watcher, error) { return s.Watch(ctx, "k") }},
	{"WatchPrefix", func(s WatchServicer, ctx context.Context) (watch.Watcher, error) { return s.WatchPrefix(ctx, "p/") }},
}

// TestAdmittedWatch_SuspendedWhileBlockedEndsTheWatch: a response admitted
// before its consumer stopped reading is not handed over once the tenant is
// suspended; the admission lapses, is refused, and the watch ends with the
// refusal.
func TestAdmittedWatch_SuspendedWhileBlockedEndsTheWatch(t *testing.T) {
	for _, open := range keyWatchOpeners {
		t.Run(open.name, func(t *testing.T) {
			clk := newResetClock()
			inner := newAdmitTestWatcher()
			admitter := newSignalAdmitter()
			ctx, _ := acmeIdentityCtx()
			w, err := open.fn(newAdmittedWatch(&admitTestService{watcher: inner}, admitter, clk), ctx)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer w.Close()

			inner.events <- watch.WatchResponse{Revision: 1}
			awaitAdmissions(t, admitter, 1)
			refusal := &tenantRefusedError{tenantID: "acme"}
			admitter.set(refusal)
			lapseAdmission(t, clk, 1)
			awaitAdmissions(t, admitter, 1)

			if resp, ok := <-w.Events(); ok {
				t.Fatalf("retained response delivered after suspension: %+v", resp)
			}
			var got *tenantRefusedError
			if !errors.As(w.Err(), &got) || got != refusal {
				t.Fatalf("Err() = %v, want the admitter's refusal", w.Err())
			}
			select {
			case <-inner.closed:
			default:
				t.Fatal("inner watcher not closed after refusal")
			}
		})
	}
}

// TestAdmittedWatch_InnerEndWhileBlockedEndsTheWatch: a seal ends the inner
// watcher while a response waits on its consumer; the watch ends at once
// and the response is never handed over.
func TestAdmittedWatch_InnerEndWhileBlockedEndsTheWatch(t *testing.T) {
	for _, open := range keyWatchOpeners {
		t.Run(open.name, func(t *testing.T) {
			inner := newAdmitTestWatcher()
			sealed := errors.New("barrier sealed")
			inner.err = sealed
			admitter := newSignalAdmitter()
			ctx, _ := acmeIdentityCtx()
			w, err := open.fn(newAdmittedWatch(&admitTestService{watcher: inner}, admitter, clocktest.New()), ctx)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer w.Close()

			inner.events <- watch.WatchResponse{Revision: 1}
			awaitAdmissions(t, admitter, 1)
			close(inner.events)
			select {
			case <-inner.closed:
			case <-time.After(10 * time.Second):
				t.Fatal("the relay did not end with its inner watcher")
			}
			if resp, ok := <-w.Events(); ok {
				t.Fatalf("response delivered after the inner watcher ended: %+v", resp)
			}
			if !errors.Is(w.Err(), sealed) {
				t.Fatalf("Err() = %v, want the inner watcher's error", w.Err())
			}
		})
	}
}

// TestAdmittedWatch_ActiveBlockedDeliversInOrder: responses that queue
// behind a consumer of an active tenant are re-admitted when their
// admission lapses and then delivered, in order.
func TestAdmittedWatch_ActiveBlockedDeliversInOrder(t *testing.T) {
	for _, open := range keyWatchOpeners {
		t.Run(open.name, func(t *testing.T) {
			clk := newResetClock()
			inner := newAdmitTestWatcher()
			admitter := newSignalAdmitter()
			ctx, _ := acmeIdentityCtx()
			w, err := open.fn(newAdmittedWatch(&admitTestService{watcher: inner}, admitter, clk), ctx)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer w.Close()

			for rev := int64(1); rev <= 3; rev++ {
				inner.events <- watch.WatchResponse{Revision: rev}
			}
			awaitAdmissions(t, admitter, 3)
			lapseAdmission(t, clk, 3)
			awaitAdmissions(t, admitter, 1)
			for rev := int64(1); rev <= 3; rev++ {
				if resp, ok := <-w.Events(); !ok || resp.Revision != rev {
					t.Fatalf("response = %+v, %v; want revision %d", resp, ok, rev)
				}
			}
		})
	}
}

// entityCtxService is an entity watch source that keeps the context its
// watch was opened under, which the relay cancels when it ends.
type entityCtxService struct {
	WatchServicer
	in  chan WatchEntityEvent
	ctx context.Context
}

func (s *entityCtxService) WatchEntity(ctx context.Context, _ *WatchEntityRequest) (<-chan WatchEntityEvent, error) {
	s.ctx = ctx
	return s.in, nil
}

func (s *entityCtxService) WatchEntityType(ctx context.Context, _ *WatchEntityTypeRequest) (<-chan WatchEntityEvent, error) {
	s.ctx = ctx
	return s.in, nil
}

// TestAdmittedWatch_EntitySuspendedWhileBlockedDeliversTheRefusal: the
// entity relay's analog of the key watch case -- the consumer, once it
// reads, gets the terminal refusal and not the retained event.
func TestAdmittedWatch_EntitySuspendedWhileBlockedDeliversTheRefusal(t *testing.T) {
	for _, open := range entityWatchOpeners {
		t.Run(open.name, func(t *testing.T) {
			clk := newResetClock()
			in := make(chan WatchEntityEvent, 1)
			admitter := newSignalAdmitter()
			ctx, _ := acmeIdentityCtx()
			out, err := open.fn(newAdmittedWatch(&admitTestService{entity: in}, admitter, clk), ctx)
			if err != nil {
				t.Fatalf("open: %v", err)
			}

			in <- WatchEntityEvent{EntityType: admitTestEntity, ID: "u1"}
			awaitAdmissions(t, admitter, 1)
			refusal := &tenantRefusedError{tenantID: "acme"}
			admitter.set(refusal)
			lapseAdmission(t, clk, 1)
			awaitAdmissions(t, admitter, 1)

			ev, ok := <-out
			if !ok || !ev.Canceled || ev.CancelReason != refusal.Error() || ev.ID != "" {
				t.Fatalf("first read = %+v (open %v), want the terminal refusal", ev, ok)
			}
			if ev, ok := <-out; ok {
				t.Fatalf("event after terminal: %+v", ev)
			}
		})
	}
}

// A response admitted and held for a consumer not yet reading reaches it
// ahead of the refusal of the next one: the refusal ends the watch, it does
// not take back what was admitted before it.
func TestAdmittedWatch_RefusedAfterAdmittedDeliversTheAdmittedFirst(t *testing.T) {
	for _, open := range keyWatchOpeners {
		t.Run(open.name, func(t *testing.T) {
			clk := clocktest.New()
			inner := newAdmitTestWatcher()
			admitter := newSignalAdmitter()
			ctx, _ := acmeIdentityCtx()
			w, err := open.fn(newAdmittedWatch(&admitTestService{watcher: inner}, admitter, clk), ctx)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer w.Close()

			inner.events <- watch.WatchResponse{Revision: 1}
			awaitAdmissions(t, admitter, 1)
			refusal := &tenantRefusedError{tenantID: "acme"}
			admitter.set(refusal)
			inner.events <- watch.WatchResponse{Revision: 2}
			awaitAdmissions(t, admitter, 1)

			if resp, ok := <-w.Events(); !ok || resp.Revision != 1 {
				t.Fatalf("first read = %+v (open %v), want the admitted revision 1", resp, ok)
			}
			if resp, ok := <-w.Events(); ok {
				t.Fatalf("refused response delivered: %+v", resp)
			}
			var got *tenantRefusedError
			if !errors.As(w.Err(), &got) || got != refusal {
				t.Fatalf("Err() = %v, want the admitter's refusal", w.Err())
			}
		})
	}
}

// The entity relay hands over an admitted, held event before the terminal
// refusal of the next one.
func TestAdmittedWatch_EntityRefusedAfterAdmittedDeliversTheAdmittedFirst(t *testing.T) {
	for _, open := range entityWatchOpeners {
		t.Run(open.name, func(t *testing.T) {
			clk := clocktest.New()
			in := make(chan WatchEntityEvent, 2)
			admitter := newSignalAdmitter()
			ctx, _ := acmeIdentityCtx()
			out, err := open.fn(newAdmittedWatch(&admitTestService{entity: in}, admitter, clk), ctx)
			if err != nil {
				t.Fatalf("open: %v", err)
			}

			in <- WatchEntityEvent{EntityType: admitTestEntity, ID: "u1"}
			awaitAdmissions(t, admitter, 1)
			refusal := &tenantRefusedError{tenantID: "acme"}
			admitter.set(refusal)
			in <- WatchEntityEvent{EntityType: admitTestEntity, ID: "u2"}
			awaitAdmissions(t, admitter, 1)

			if ev, ok := <-out; !ok || ev.ID != "u1" || ev.Canceled {
				t.Fatalf("first read = %+v (open %v), want the admitted u1", ev, ok)
			}
			ev, ok := <-out
			if !ok || !ev.Canceled || ev.CancelReason != refusal.Error() || ev.ID != "" {
				t.Fatalf("second read = %+v (open %v), want the terminal refusal", ev, ok)
			}
			if ev, ok := <-out; ok {
				t.Fatalf("event after terminal: %+v", ev)
			}
		})
	}
}

// TestAdmittedWatch_EntityInnerEndWhileBlockedEndsTheWatch: the entity
// source closing -- a seal ends it -- while an event waits ends the relay at
// once, releasing the source; the event is never handed over.
func TestAdmittedWatch_EntityInnerEndWhileBlockedEndsTheWatch(t *testing.T) {
	for _, open := range entityWatchOpeners {
		t.Run(open.name, func(t *testing.T) {
			svc := &entityCtxService{in: make(chan WatchEntityEvent, 1)}
			admitter := newSignalAdmitter()
			ctx, _ := acmeIdentityCtx()
			out, err := open.fn(newAdmittedWatch(svc, admitter, clocktest.New()), ctx)
			if err != nil {
				t.Fatalf("open: %v", err)
			}

			svc.in <- WatchEntityEvent{EntityType: admitTestEntity, ID: "u1"}
			awaitAdmissions(t, admitter, 1)
			close(svc.in)
			select {
			case <-svc.ctx.Done():
			case <-time.After(10 * time.Second):
				t.Fatal("the relay did not end with its source")
			}
			if ev, ok := <-out; ok {
				t.Fatalf("event delivered after the source ended: %+v", ev)
			}
		})
	}
}

// TestAdmittedWatch_EntityActiveBlockedDeliversInOrder: events of an active
// tenant queued behind their consumer are re-admitted on lapse and then
// delivered in order.
func TestAdmittedWatch_EntityActiveBlockedDeliversInOrder(t *testing.T) {
	for _, open := range entityWatchOpeners {
		t.Run(open.name, func(t *testing.T) {
			clk := newResetClock()
			in := make(chan WatchEntityEvent, 3)
			admitter := newSignalAdmitter()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx = auth.WithIdentity(ctx, &auth.Identity{Subject: "bob", TenantID: "acme"})
			out, err := open.fn(newAdmittedWatch(&admitTestService{entity: in}, admitter, clk), ctx)
			if err != nil {
				t.Fatalf("open: %v", err)
			}

			ids := []string{"u1", "u2", "u3"}
			for _, id := range ids {
				in <- WatchEntityEvent{EntityType: admitTestEntity, ID: id}
			}
			awaitAdmissions(t, admitter, len(ids))
			lapseAdmission(t, clk, len(ids))
			awaitAdmissions(t, admitter, 1)
			for _, id := range ids {
				if ev, ok := <-out; !ok || ev.ID != id {
					t.Fatalf("event = %+v, %v; want %s", ev, ok, id)
				}
			}
		})
	}
}

// TestRelayAdmitted_BacklogOverflowEndsTheRelay: a consumer that lets more
// than admittedBacklog items queue is ended rather than buffered without
// limit.
// lapseAfter asserts that the delivery held under the last admission lapses
// exactly d after it was admitted: not a nanosecond sooner, and not a moment
// later -- the one admission that follows is the lapse's, nothing else
// arriving to be admitted.
func lapseAfter(t *testing.T, clk *clocktest.Fake, admitter *signalAdmitter, d time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := clk.BlockUntil(ctx, 1); err != nil {
		t.Fatalf("lapse timer never armed: %v", err)
	}
	clk.Advance(d - time.Nanosecond)
	if n := clk.Waiters(); n != 1 {
		t.Fatalf("admission lapsed before %v (waiters %d)", d, n)
	}
	clk.Advance(time.Nanosecond)
	awaitAdmissions(t, admitter, 1)
}

// heldAdmissions are the two answers an admission can hold a delivery
// under: one from a status-cache entry about to expire, which holds only
// for what is left of that entry, and one from a fresh status read, which
// holds for the cache's whole TTL.
var heldAdmissions = []struct {
	name  string
	holds time.Duration
}{
	{"CacheEntryAboutToExpire", 10 * time.Millisecond},
	{"FreshRead", testStatusTTL},
}

// TestAdmittedWatch_HeldDeliveryExpiresWithItsAdmission: a response held
// while its consumer is not reading is re-admitted when the admission it
// arrived under runs out -- what was left of the status-cache entry, not a
// fresh TTL -- so a suspension refuses it no later than the cache would
// itself have stopped serving the status.
func TestAdmittedWatch_HeldDeliveryExpiresWithItsAdmission(t *testing.T) {
	for _, open := range keyWatchOpeners {
		for _, held := range heldAdmissions {
			t.Run(open.name+"/"+held.name, func(t *testing.T) {
				clk := clocktest.New()
				inner := newAdmitTestWatcher()
				admitter := newSignalAdmitter()
				admitter.holdFor(held.holds)
				ctx, _ := acmeIdentityCtx()
				w, err := open.fn(newAdmittedWatch(&admitTestService{watcher: inner}, admitter, clk), ctx)
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer w.Close()

				inner.events <- watch.WatchResponse{Revision: 1}
				awaitAdmissions(t, admitter, 1)
				refusal := &tenantRefusedError{tenantID: "acme"}
				admitter.set(refusal)
				lapseAfter(t, clk, admitter, held.holds)

				if resp, ok := <-w.Events(); ok {
					t.Fatalf("held response delivered after suspension: %+v", resp)
				}
				var got *tenantRefusedError
				if !errors.As(w.Err(), &got) || got != refusal {
					t.Fatalf("Err() = %v, want the admitter's refusal", w.Err())
				}
			})
		}
	}
}

// TestAdmittedWatch_EntityHeldDeliveryExpiresWithItsAdmission is
// TestAdmittedWatch_HeldDeliveryExpiresWithItsAdmission for entity events:
// the held event is replaced by the terminal refusal once the admission it
// arrived under runs out.
func TestAdmittedWatch_EntityHeldDeliveryExpiresWithItsAdmission(t *testing.T) {
	for _, open := range entityWatchOpeners {
		for _, held := range heldAdmissions {
			t.Run(open.name+"/"+held.name, func(t *testing.T) {
				clk := clocktest.New()
				in := make(chan WatchEntityEvent, 1)
				admitter := newSignalAdmitter()
				admitter.holdFor(held.holds)
				ctx, _ := acmeIdentityCtx()
				out, err := open.fn(newAdmittedWatch(&admitTestService{entity: in}, admitter, clk), ctx)
				if err != nil {
					t.Fatalf("open: %v", err)
				}

				in <- WatchEntityEvent{EntityType: admitTestEntity, ID: "u1"}
				awaitAdmissions(t, admitter, 1)
				refusal := &tenantRefusedError{tenantID: "acme"}
				admitter.set(refusal)
				lapseAfter(t, clk, admitter, held.holds)

				ev, ok := <-out
				if !ok || !ev.Canceled || ev.CancelReason != refusal.Error() || ev.ID != "" {
					t.Fatalf("first read = %+v (open %v), want the terminal refusal", ev, ok)
				}
				if ev, ok := <-out; ok {
					t.Fatalf("event after terminal: %+v", ev)
				}
			})
		}
	}
}

// TestRelayAdmitted_RenewalHoldsForWhatItsAdmissionAnswers: a renewed
// admission sets the next lapse to what that admission answers, so a
// renewal answered from an expiring cache entry is itself renewed when
// that entry expires.
func TestRelayAdmitted_RenewalHoldsForWhatItsAdmissionAnswers(t *testing.T) {
	clk := clocktest.New()
	admitter := newSignalAdmitter()
	admitter.holdFor(testStatusTTL, 10*time.Millisecond)
	in := make(chan int, 1)
	in <- 1
	stop := make(chan struct{})
	done := make(chan error, 1)
	admit := func() (time.Duration, error) { return admitter.AdmitStream(context.Background(), nil) }
	go func() {
		done <- relayAdmitted(in, make(chan int), stop, clk, admission{admit: admit}, func(int) bool { return false })
	}()
	awaitAdmissions(t, admitter, 1)
	lapseAfter(t, clk, admitter, testStatusTTL)
	refusal := &tenantRefusedError{tenantID: "acme"}
	admitter.set(refusal)
	lapseAfter(t, clk, admitter, 10*time.Millisecond)
	select {
	case err := <-done:
		var got *tenantRefusedError
		if !errors.As(err, &got) || got != refusal {
			t.Fatalf("relayAdmitted = %v, want the admitter's refusal", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("refused renewal did not end the relay")
	}
}

// oneService knows one service principal, whatever it is asked for.
type oneService struct{ auth.ServiceCredentials }

func (oneService) ServiceByCredential(_ context.Context, tenantID, principalID, credentialID string) (auth.ServiceLogin, error) {
	return auth.ServiceLogin{TenantID: tenantID, PrincipalID: principalID, CredentialID: credentialID, Name: "billing"}, nil
}

// TestAdmittedWatch_IdleServiceStreamEndsWhenRefused: a service principal's
// watch and entity watch end, with nothing delivered, once its admission is
// refused, while a user's idle watch is not asked again.
func TestAdmittedWatch_IdleServiceStreamEndsWhenRefused(t *testing.T) {
	clk := clocktest.New()
	admitter := newSignalAdmitter()
	inner := newAdmitTestWatcher()
	svc := newAdmittedWatch(&admitTestService{watcher: inner, entity: make(chan WatchEntityEvent)}, admitter, clk)

	userCtx, _ := acmeIdentityCtx()
	userWatch, err := newAdmittedWatch(&admitTestService{watcher: newAdmitTestWatcher()}, admitter, clk).Watch(userCtx, "k")
	if err != nil {
		t.Fatal(err)
	}
	defer userWatch.Close()

	service, err := auth.ForwardedServiceLogin(context.Background(), oneService{}, "acme", "sp-1", "cred-1")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(auth.WithIdentity(context.Background(), service), 30*time.Second)
	defer cancel()
	w, err := svc.Watch(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	awaitAdmissions(t, admitter, 1)
	entities, err := svc.WatchEntity(ctx, &WatchEntityRequest{EntityType: admitTestEntity})
	if err != nil {
		t.Fatal(err)
	}
	awaitAdmissions(t, admitter, 1)

	refusal := &tenantRefusedError{tenantID: "acme"}
	admitter.set(refusal)
	if err := clk.BlockUntil(ctx, 2); err != nil {
		t.Fatalf("the lapse timers never armed: %v", err)
	}
	clk.Advance(testStatusTTL)
	select {
	case resp, ok := <-w.Events():
		if ok {
			t.Fatalf("event %+v on an idle refused watch", resp)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the refused watch is still open")
	}
	var got *tenantRefusedError
	if !errors.As(w.Err(), &got) {
		t.Fatalf("Err = %v, want the refusal", w.Err())
	}
	select {
	case ev := <-entities:
		if !ev.Canceled || ev.CancelReason != refusal.Error() {
			t.Fatalf("entity event = %+v, want the refusal", ev)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the refused entity watch is still open")
	}
	ids, _ := admitter.seen()
	for _, id := range ids {
		if !auth.ServiceHeld(id) {
			t.Fatalf("an idle watch of %s was admitted again", id.Subject)
		}
	}
	select {
	case _, ok := <-userWatch.Events():
		t.Fatalf("the user's watch moved (open = %v)", ok)
	default:
	}
}

func TestRelayAdmitted_BacklogOverflowEndsTheRelay(t *testing.T) {
	in := make(chan int, admittedBacklog+1)
	for i := range admittedBacklog + 1 {
		in <- i
	}
	err := relayAdmitted(in, make(chan int), make(chan struct{}), clocktest.New(), admission{admit: func() (time.Duration, error) { return testStatusTTL, nil }}, func(int) bool { return false })
	var canceled *WatchCanceledError
	if !errors.As(err, &canceled) {
		t.Fatalf("relayAdmitted = %v, want *WatchCanceledError", err)
	}
}

// TestRelayAdmitted_StopEndsAWaitingDelivery: stop ends the relay while a
// delivery waits, with no error.
func TestRelayAdmitted_StopEndsAWaitingDelivery(t *testing.T) {
	in := make(chan int, 1)
	in <- 1
	stop := make(chan struct{})
	admitted := make(chan struct{}, 1)
	done := make(chan error, 1)
	go func() {
		done <- relayAdmitted(in, make(chan int), stop, clocktest.New(), admission{admit: func() (time.Duration, error) { admitted <- struct{}{}; return testStatusTTL, nil }}, func(int) bool { return false })
	}()
	<-admitted
	close(stop)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("relayAdmitted = %v, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("stop did not end the relay")
	}
}

// TestDeliverTerminal_HandsOverOnlyTerminalItems: when the source ends, a
// held reason still reaches the consumer and held data does not.
func TestDeliverTerminal_HandsOverOnlyTerminalItems(t *testing.T) {
	out := make(chan WatchEntityEvent)
	held := []WatchEntityEvent{{ID: "u1"}, {Canceled: true, CancelReason: "compacted"}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		deliverTerminal(held, out, make(chan struct{}), func(ev WatchEntityEvent) bool { return ev.Canceled })
	}()
	if ev := <-out; !ev.Canceled || ev.CancelReason != "compacted" {
		t.Fatalf("delivered %+v, want only the terminal event", ev)
	}
	<-done
}

// TestDeliverTerminal_StopEndsTheHandOver: stop ends a terminal hand-over
// its consumer is not taking.
func TestDeliverTerminal_StopEndsTheHandOver(t *testing.T) {
	stop := make(chan struct{})
	close(stop)
	deliverTerminal([]int{1}, make(chan int), stop, func(int) bool { return true })
}

func TestDeliverAdmitted_HandsOverInOrderAndDiscardsUnadmitted(t *testing.T) {
	in := make(chan int, 1)
	in <- 99
	out := make(chan int)
	done := make(chan struct{})
	go func() {
		defer close(done)
		deliverAdmitted([]int{1, 2}, in, out, make(chan struct{}), nil, func(int) bool { return false })
	}()
	for want := 1; want <= 2; want++ {
		if got := <-out; got != want {
			t.Fatalf("delivered %d, want %d", got, want)
		}
	}
	<-done
}

func TestDeliverAdmitted_LapseDropsTheRest(t *testing.T) {
	out := make(chan int)
	lapsed := make(chan time.Time, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		deliverAdmitted([]int{1, 2}, make(chan int), out, make(chan struct{}), lapsed, func(int) bool { return false })
	}()
	if got := <-out; got != 1 {
		t.Fatalf("delivered %d, want 1", got)
	}
	lapsed <- time.Time{}
	<-done
}

func TestDeliverAdmitted_InEndDropsData(t *testing.T) {
	in := make(chan WatchEntityEvent)
	close(in)
	held := []WatchEntityEvent{{ID: "u1"}}
	deliverAdmitted(held, in, nil, make(chan struct{}), nil, func(ev WatchEntityEvent) bool { return ev.Canceled })
}

func TestDeliverAdmitted_StopEndsTheHandOver(t *testing.T) {
	stop := make(chan struct{})
	close(stop)
	deliverAdmitted([]int{1}, make(chan int), make(chan int), stop, nil, func(int) bool { return false })
}
