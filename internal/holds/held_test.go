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

package holds

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

var (
	errAbsent = errors.New("absent")
	errDisk   = errors.New("disk")
	errHub    = errors.New("hub not ready")
)

// member is one member's copy of the store as a View reads it. Writes made
// through its kv reach the View only when notify reports them.
type member struct {
	kv              kvstore.AtomicKVStore
	getErr, listErr error
	// beforeGet runs ahead of each read of a value.
	beforeGet func(key string)
	lists     atomic.Int64
}

func (m *member) GetStale(ctx context.Context, key string) ([]byte, error) {
	if m.beforeGet != nil {
		m.beforeGet(key)
	}
	if m.getErr != nil {
		return nil, m.getErr
	}
	value, err := m.kv.Get(ctx, key)
	if err == nil && value == nil {
		return nil, errAbsent
	}
	return value, err
}

func (m *member) ListStale(ctx context.Context, prefix string) ([]string, error) {
	m.lists.Add(1)
	if m.listErr != nil {
		return nil, m.listErr
	}
	return m.kv.List(ctx, prefix)
}

func newMember(t *testing.T) (*member, *Store, *View) {
	t.Helper()
	m := &member{kv: kvstore.NewMemoryKVStore()}
	v, err := NewView(m)
	if err != nil {
		t.Fatalf("NewView: %v", err)
	}
	return m, newTestStore(t, m.kv), v
}

// recovery is a source of snapshot recoveries.
type recovery struct {
	fn      func()
	stopped bool
}

func (r *recovery) register(fn func()) func() {
	r.fn = fn
	return func() { r.stopped = true }
}

// follow runs v.Follow over w until the test ends.
func follow(t *testing.T, v *View, w WatchPrefixer) *recovery {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &recovery{}
	done, err := v.Follow(ctx, w, r.register)
	if err != nil {
		cancel()
		t.Fatalf("Follow: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		<-done
		if !r.stopped {
			t.Error("Follow ended without unregistering from snapshot recoveries")
		}
	})
	return r
}

func newHub(t *testing.T) *watch.Hub {
	t.Helper()
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	return hub
}

func requireSources(t *testing.T, v *View, kind, target string, want ...string) {
	t.Helper()
	held, sources, err := v.IsHeld(context.Background(), kind, target)
	if err != nil {
		t.Fatalf("IsHeld(%s, %s): %v", kind, target, err)
	}
	if held != (len(want) > 0) || !slices.Equal(sources, want) {
		t.Fatalf("IsHeld(%s, %s) = %v, %q, want the sources %q", kind, target, held, sources, want)
	}
}

// eventuallySources waits for the watch to deliver what the test notified.
func eventuallySources(t *testing.T, v *View, kind, target string, want ...string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, sources, err := v.IsHeld(context.Background(), kind, target)
		if err != nil {
			t.Fatalf("IsHeld(%s, %s): %v", kind, target, err)
		}
		if slices.Equal(sources, want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("IsHeld(%s, %s) sources = %q, want %q", kind, target, sources, want)
		}
		time.Sleep(time.Millisecond)
	}
}

// requireCached fails unless the target's answer comes from memory.
func requireCached(t *testing.T, m *member, v *View, kind, target string, want ...string) {
	t.Helper()
	before := m.lists.Load()
	requireSources(t, v, kind, target, want...)
	if got := m.lists.Load(); got != before {
		t.Fatalf("IsHeld(%s, %s) read the store, want the cached answer", kind, target)
	}
}

func mustRemove(t *testing.T, s *Store, id ID) {
	t.Helper()
	if removed, err := s.Remove(context.Background(), id); err != nil || !removed {
		t.Fatalf("Remove(%+v) = %v, %v, want it removed", id, removed, err)
	}
}

func event(t *testing.T, id ID) *kv.KeyValue {
	t.Helper()
	return &kv.KeyValue{Key: []byte(mustKey(t, id))}
}

func TestView_HeldWhileAnySourceHolds(t *testing.T) {
	_, s, v := newMember(t)
	requireSources(t, v, "tenant", "acme")

	billing := testRecord("tenant", "acme", "billing")
	abuse := testRecord("tenant", "acme", "abuse")
	mustPut(t, s, billing)
	mustPut(t, s, abuse)
	mustPut(t, s, testRecord("tenant", "acme2", "billing"))
	mustPut(t, s, testRecord("peer", "acme", "other"))
	requireSources(t, v, "tenant", "acme", "abuse", "billing")

	mustRemove(t, s, billing.ID)
	requireSources(t, v, "tenant", "acme", "abuse")
	mustRemove(t, s, abuse.ID)
	requireSources(t, v, "tenant", "acme")
}

func TestView_Listings(t *testing.T) {
	ctx := context.Background()
	_, s, v := newMember(t)
	acmeAbuse := testRecord("tenant", "acme", "abuse")
	acmeBilling := testRecord("tenant", "acme", "billing")
	globexBilling := testRecord("tenant", "globex", "billing")
	peerBilling := testRecord("peer", "acme", "billing")
	for _, r := range []Record{globexBilling, acmeBilling, peerBilling, acmeAbuse} {
		mustPut(t, s, r)
	}

	got, err := v.ByTarget(ctx, "tenant", "acme")
	if want := []Record{acmeAbuse, acmeBilling}; err != nil || !slices.Equal(got, want) {
		t.Errorf("ByTarget = %+v, %v, want %+v", got, err, want)
	}
	got, err = v.BySource(ctx, "billing")
	if want := []Record{peerBilling, acmeBilling, globexBilling}; err != nil || !slices.Equal(got, want) {
		t.Errorf("BySource = %+v, %v, want %+v", got, err, want)
	}
	if got, err := v.ByTarget(ctx, "tenant", "nobody"); err != nil || len(got) != 0 {
		t.Errorf("ByTarget of an active target = %+v, %v, want none", got, err)
	}
	if got, err := v.BySource(ctx, "nobody"); err != nil || len(got) != 0 {
		t.Errorf("BySource of a source with no hold = %+v, %v, want none", got, err)
	}
}

func TestView_FailedReadIsAnError(t *testing.T) {
	ctx := context.Background()
	hold := testRecord("tenant", "acme", "billing")
	for name, tc := range map[string]struct {
		fail func(t *testing.T, m *member)
		want func(error) bool
	}{
		"list": {
			fail: func(_ *testing.T, m *member) { m.listErr = errDisk },
			want: func(err error) bool { return errors.Is(err, errDisk) },
		},
		"get": {
			fail: func(_ *testing.T, m *member) { m.getErr = errDisk },
			want: func(err error) bool { return errors.Is(err, errDisk) },
		},
		"record": {
			fail: func(t *testing.T, m *member) {
				if err := m.kv.Put(ctx, mustKey(t, hold.ID), []byte("{")); err != nil {
					t.Fatalf("Put: %v", err)
				}
			},
			want: func(err error) bool { return errors.As(err, new(*MalformedRecordError)) },
		},
		"key": {
			fail: func(t *testing.T, m *member) {
				if err := m.kv.Put(ctx, mustKey(t, hold.ID)+"/more", []byte("{}")); err != nil {
					t.Fatalf("Put: %v", err)
				}
			},
			want: func(err error) bool { return errors.As(err, new(*MalformedKeyError)) },
		},
	} {
		t.Run(name, func(t *testing.T) {
			m, s, v := newMember(t)
			follow(t, v, newHub(t))
			mustPut(t, s, hold)
			tc.fail(t, m)
			// Asked twice: a failure is not cached as an answer either.
			for range 2 {
				if held, sources, err := v.IsHeld(ctx, "tenant", "acme"); !tc.want(err) {
					t.Errorf("IsHeld = %v, %q, %v, want the failure", held, sources, err)
				}
			}
			if got, err := v.ByTarget(ctx, "tenant", "acme"); !tc.want(err) {
				t.Errorf("ByTarget = %+v, %v, want the failure", got, err)
			}
			if got, err := v.BySource(ctx, "billing"); !tc.want(err) {
				t.Errorf("BySource = %+v, %v, want the failure", got, err)
			}
		})
	}
}

// A hold whose reason does not read still holds: every question about it is an
// error, also when another source's hold on the target reads.
func TestView_RecordWithoutAReasonIsAnError(t *testing.T) {
	ctx := context.Background()
	hold := testRecord("tenant", "acme", "billing")
	refused := func(err error) bool {
		var invalid *InvalidFieldError
		return errors.As(err, new(*MalformedRecordError)) && errors.As(err, &invalid) && invalid.Field == "reason"
	}
	for name, reason := range malformedReasons {
		t.Run(name, func(t *testing.T) {
			m, s, v := newMember(t)
			follow(t, v, newHub(t))
			if err := m.kv.Put(ctx, mustKey(t, hold.ID), withReason(t, hold, reason)); err != nil {
				t.Fatalf("Put: %v", err)
			}
			ask := func() {
				t.Helper()
				if held, sources, err := v.IsHeld(ctx, "tenant", "acme"); !refused(err) {
					t.Errorf("IsHeld = %v, %q, %v, want the malformed record", held, sources, err)
				}
				if got, err := v.ByTarget(ctx, "tenant", "acme"); !refused(err) {
					t.Errorf("ByTarget = %+v, %v, want the malformed record", got, err)
				}
				if got, err := v.BySource(ctx, "billing"); !refused(err) {
					t.Errorf("BySource = %+v, %v, want the malformed record", got, err)
				}
			}
			ask()
			mustPut(t, s, testRecord("tenant", "acme", "abuse"))
			ask()
		})
	}
}

func TestView_RefusesAnEmptyName(t *testing.T) {
	ctx := context.Background()
	_, _, v := newMember(t)
	var invalid *InvalidFieldError
	if _, _, err := v.IsHeld(ctx, "tenant", ""); !errors.As(err, &invalid) {
		t.Errorf("IsHeld with no target: %v, want an InvalidFieldError", err)
	}
	if _, err := v.BySource(ctx, ""); !errors.As(err, &invalid) {
		t.Errorf("BySource with no source: %v, want an InvalidFieldError", err)
	}
	if _, err := NewView(nil); !errors.As(err, new(*StoreRequiredError)) {
		t.Errorf("NewView(nil): %v, want a StoreRequiredError", err)
	}
}

// A target passed from one source to another while it is read was held
// throughout, and is answered as held.
func TestView_HoldHandedOverDuringTheRead(t *testing.T) {
	m, s, v := newMember(t)
	first := testRecord("tenant", "acme", "billing")
	second := testRecord("tenant", "acme", "abuse")
	mustPut(t, s, first)
	var once sync.Once
	m.beforeGet = func(string) {
		once.Do(func() {
			mustPut(t, s, second)
			mustRemove(t, s, first.ID)
		})
	}
	requireSources(t, v, "tenant", "acme", "abuse")
}

func TestView_CacheFollowsWritesMadeElsewhere(t *testing.T) {
	m, elsewhere, v := newMember(t)
	hub := newHub(t)
	follow(t, v, hub)
	hold := testRecord("tenant", "acme", "billing")
	requireSources(t, v, "tenant", "acme")
	requireCached(t, m, v, "tenant", "acme")
	requireSources(t, v, "tenant", "globex")

	mustPut(t, elsewhere, hold)
	hub.NotifyPut([]byte(mustKey(t, hold.ID)), event(t, hold.ID), nil)
	eventuallySources(t, v, "tenant", "acme", "billing")
	requireCached(t, m, v, "tenant", "acme", "billing")
	requireCached(t, m, v, "tenant", "globex")

	mustRemove(t, elsewhere, hold.ID)
	hub.NotifyDelete([]byte(mustKey(t, hold.ID)), event(t, hold.ID), nil)
	eventuallySources(t, v, "tenant", "acme")
	requireCached(t, m, v, "tenant", "acme")
}

// An answer read before a change was reported is not cached after it.
func TestView_AnswerOvertakenByAChangeIsNotCached(t *testing.T) {
	m, s, v := newMember(t)
	follow(t, v, newHub(t))
	billing := testRecord("tenant", "acme", "billing")
	abuse := testRecord("tenant", "acme", "abuse")
	mustPut(t, s, billing)
	var once sync.Once
	m.beforeGet = func(string) {
		once.Do(func() {
			mustPut(t, s, abuse)
			v.invalidate(&watch.Event{Type: watch.EventPut, Kv: event(t, abuse.ID)})
		})
	}
	requireSources(t, v, "tenant", "acme", "billing")
	requireSources(t, v, "tenant", "acme", "abuse", "billing")
}

func TestView_SnapshotRecoveryEmptiesTheCache(t *testing.T) {
	m, s, v := newMember(t)
	recovered := follow(t, v, newHub(t))
	requireSources(t, v, "tenant", "acme")
	mustPut(t, s, testRecord("tenant", "acme", "billing"))
	requireCached(t, m, v, "tenant", "acme")
	recovered.fn()
	requireSources(t, v, "tenant", "acme", "billing")
}

func TestView_EventNamingNoTargetEmptiesTheCache(t *testing.T) {
	for name, ev := range map[string]*watch.Event{
		"no event": nil,
		"no key":   {Type: watch.EventDelete},
		"bad key":  {Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte(KeyPrefix + "tenant")}},
	} {
		t.Run(name, func(t *testing.T) {
			_, s, v := newMember(t)
			follow(t, v, newHub(t))
			requireSources(t, v, "tenant", "acme")
			mustPut(t, s, testRecord("tenant", "acme", "billing"))
			v.invalidate(ev)
			requireSources(t, v, "tenant", "acme", "billing")
		})
	}
}

func TestView_CallerCannotChangeTheCachedAnswer(t *testing.T) {
	m, s, v := newMember(t)
	follow(t, v, newHub(t))
	mustPut(t, s, testRecord("tenant", "acme", "billing"))
	for range 2 {
		_, sources, err := v.IsHeld(context.Background(), "tenant", "acme")
		if err != nil {
			t.Fatalf("IsHeld: %v", err)
		}
		sources[0] = "changed"
	}
	requireCached(t, m, v, "tenant", "acme", "billing")
}

func TestView_CacheIsBounded(t *testing.T) {
	_, _, v := newMember(t)
	follow(t, v, newHub(t))
	for i := range maxCachedTargets + 1 {
		v.remember(targetKey{kind: "tenant", target: strconv.Itoa(i)}, nil, v.generation)
	}
	if got := len(v.sources); got != 1 {
		t.Errorf("%d answers cached after the bound was passed, want 1", got)
	}
}

// scriptedWatches gives out one watcher per call, and fails the calls that
// have an error.
type scriptedWatches struct {
	errs     []error
	watchers chan *scriptedWatcher
}

type scriptedWatcher struct {
	watch.Watcher
	events chan watch.WatchResponse
}

func (w *scriptedWatcher) Events() <-chan watch.WatchResponse { return w.events }
func (w *scriptedWatcher) Close() error                       { return nil }

func (s *scriptedWatches) WatchPrefix(_ context.Context, prefix string, _ ...watch.WatchOption) (watch.Watcher, error) {
	if prefix != KeyPrefix {
		return nil, errAbsent
	}
	if len(s.errs) > 0 {
		err := s.errs[0]
		s.errs = s.errs[1:]
		if err != nil {
			return nil, err
		}
	}
	w := &scriptedWatcher{events: make(chan watch.WatchResponse)}
	s.watchers <- w
	return w, nil
}

// While no watch stands every answer is read from the store, and the next
// watch starts from an empty cache.
func TestView_ClosedWatchIsEstablishedAgain(t *testing.T) {
	for name, end := range map[string]func(w *scriptedWatcher){
		"closed":   func(w *scriptedWatcher) { close(w.events) },
		"canceled": func(w *scriptedWatcher) { w.events <- watch.WatchResponse{Canceled: true} },
	} {
		t.Run(name, func(t *testing.T) {
			m, s, v := newMember(t)
			waits := make(chan time.Duration)
			resume := make(chan time.Time)
			v.after = func(d time.Duration) <-chan time.Time {
				waits <- d
				return resume
			}
			watches := &scriptedWatches{
				errs:     []error{nil, errHub, nil},
				watchers: make(chan *scriptedWatcher, 2),
			}
			follow(t, v, watches)
			requireSources(t, v, "tenant", "acme")
			requireCached(t, m, v, "tenant", "acme")

			end(<-watches.watchers)
			if got := <-waits; got != watchBackoff {
				t.Errorf("first wait = %v, want %v", got, watchBackoff)
			}
			// Neither write is reported to the view.
			hold := testRecord("tenant", "acme", "billing")
			mustPut(t, s, hold)
			requireSources(t, v, "tenant", "acme", "billing")
			mustRemove(t, s, hold.ID)
			requireSources(t, v, "tenant", "acme")

			resume <- time.Time{}
			if got := <-waits; got != 2*watchBackoff {
				t.Errorf("wait after a failure = %v, want %v", got, 2*watchBackoff)
			}
			resume <- time.Time{}
			next := <-watches.watchers
			// Once the new watch takes a response the view caches again.
			next.events <- watch.WatchResponse{}
			requireSources(t, v, "tenant", "acme")
			requireCached(t, m, v, "tenant", "acme")
		})
	}
}

func TestView_FollowReportsAFailedWatch(t *testing.T) {
	_, _, v := newMember(t)
	_, err := v.Follow(context.Background(), &scriptedWatches{errs: []error{errHub}}, (&recovery{}).register)
	if !errors.Is(err, errHub) || !errors.As(err, new(*StoreError)) {
		t.Errorf("Follow = %v, want a StoreError with the watch's failure", err)
	}
}
