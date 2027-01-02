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

package holds_test

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/internal/holds"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

const eventWait = 10 * time.Second

// member is one replica: a real engine and the hub its applies feed.
type member struct {
	hub *watch.Hub
	stg *memory.MemoryStorage
	eng *engine.MVCCEngine
}

func newMember(t *testing.T) *member {
	t.Helper()
	m := &member{hub: watch.NewHub(), stg: memory.NewStorage()}
	t.Cleanup(m.hub.Close)
	m.eng = openEngine(t, m.stg, m.hub)
	return m
}

func openEngine(t *testing.T, stg *memory.MemoryStorage, hub *watch.Hub) *engine.MVCCEngine {
	t.Helper()
	eng, err := engine.NewMVCCEngine(stg, engine.WithMVCCWatchHub(hub))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	return eng
}

// replicated applies every entry to the followers too, as a replicated log
// does. Reads are answered by the embedded engine.
type replicated struct {
	*engine.MVCCEngine
	followers []*engine.MVCCEngine
}

func (r *replicated) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	for _, f := range r.followers {
		if err := f.Update(ctx, entries, make([]sm.Result, len(entries))); err != nil {
			return err
		}
	}
	return r.MVCCEngine.Update(ctx, entries, results)
}

// storeOver returns the hold store of a node whose log applies to eng and to
// the followers.
func storeOver(t *testing.T, eng *engine.MVCCEngine, followers ...*engine.MVCCEngine) *holds.Store {
	t.Helper()
	return storeOn(t, &replicated{MVCCEngine: eng, followers: followers})
}

// storeOn returns the hold store of a node whose log applies to sm.
func storeOn(t *testing.T, sm backend.SMAdapter) *holds.Store {
	t.Helper()
	host := backend.NewLocalBackend(sm)
	t.Cleanup(func() { _ = host.Close() })
	kv, ok := lifecycle.NewKVStoreAdapter(service.NewKVService(host, 1)).(kvstore.AtomicKVStore)
	if !ok {
		t.Fatal("the node's system store is not a kvstore.AtomicKVStore")
	}
	s, err := holds.NewStore(kv)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return s
}

func openFeed(t *testing.T, watches holds.PrefixWatcher, s *holds.Store) *holds.Feed {
	t.Helper()
	f, err := holds.OpenFeed(context.Background(), watches, s, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("OpenFeed: %v", err)
	}
	t.Cleanup(f.Close)
	return f
}

func hold(target, source string) holds.ID {
	return holds.ID{Kind: "tenant", Target: target, Source: source}
}

// place asks for a hold and checks whether a record was written.
func place(t *testing.T, s *holds.Store, id holds.ID, want bool) {
	t.Helper()
	stored, err := s.PutIfAbsent(context.Background(), holds.Record{
		ID: id, Reason: "unpaid", RequestedBy: "alice", RequestedByTenant: "ops", PlacedAt: time.Unix(1700000000, 0).UTC(),
	})
	if err != nil || stored != want {
		t.Fatalf("PutIfAbsent(%+v) = %v, %v, want %v", id, stored, err, want)
	}
}

// lift lifts a hold and checks whether a record was deleted.
func lift(t *testing.T, s *holds.Store, id holds.ID, want bool) {
	t.Helper()
	removed, err := s.Remove(context.Background(), id)
	if err != nil || removed != want {
		t.Fatalf("Remove(%+v) = %v, %v, want %v", id, removed, err, want)
	}
}

func placed(id holds.ID) holds.Event { return holds.Event{Change: holds.ChangePlaced, ID: id} }
func lifted(id holds.ID) holds.Event { return holds.Event{Change: holds.ChangeLifted, ID: id} }

// requireEvents checks that the next events of l are exactly want, in order.
// A test ends with a change of its own, so an event too many shows as a wrong
// one before it.
func requireEvents(t *testing.T, l *holds.Listener, want ...holds.Event) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), eventWait)
	defer cancel()
	for i, w := range want {
		got, err := l.Next(ctx)
		if err != nil {
			t.Fatalf("event %d: %v, want %s %+v", i, err, w.Change, w.ID)
		}
		if got != w {
			t.Fatalf("event %d = %s %+v, want %s %+v", i, got.Change, got.ID, w.Change, w.ID)
		}
	}
}

func requireEnded(t *testing.T, l *holds.Listener) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), eventWait)
	defer cancel()
	var ended *holds.ListenerEndedError
	if ev, err := l.Next(ctx); !errors.As(err, &ended) || ended.Error() == "" {
		t.Fatalf("Next = %+v, %v, want a ListenerEndedError", ev, err)
	}
}

// Every member raises one event for each change, whichever member was asked,
// and none for a request that changed nothing.
func TestFeed_OneEventPerChangeOnEveryMember(t *testing.T) {
	a, b := newMember(t), newMember(t)
	onA := storeOver(t, a.eng, b.eng)
	onB := storeOver(t, b.eng)
	before := hold("initech", "billing")
	place(t, onA, before, true)

	var listeners []*holds.Listener
	for _, f := range []*holds.Feed{openFeed(t, a.hub, onA), openFeed(t, b.hub, onB)} {
		listeners = append(listeners, f.Listen(), f.Listen())
	}

	billing, abuse := hold("acme", "billing"), hold("acme", "abuse/eu")
	peer := holds.ID{Kind: "peer", Target: "acme", Source: "billing"}
	place(t, onA, billing, true)
	place(t, onA, billing, false)
	place(t, onA, before, false)
	lift(t, onA, abuse, false)
	place(t, onA, abuse, true)
	lift(t, onA, billing, true)
	lift(t, onA, billing, false)
	place(t, onA, billing, true)
	lift(t, onA, before, true)
	place(t, onA, peer, true)
	for _, l := range listeners {
		requireEvents(t, l, placed(billing), placed(abuse), lifted(billing), placed(billing), lifted(before), placed(peer))
	}
}

func TestFeed_RemovedListenerGetsNone(t *testing.T) {
	m := newMember(t)
	s := storeOver(t, m.eng)
	f := openFeed(t, m.hub, s)
	kept, removed, waiting := f.Listen(), f.Listen(), f.Listen()

	first, second := hold("acme", "billing"), hold("globex", "billing")
	place(t, s, first, true)
	requireEvents(t, kept, placed(first))
	requireEvents(t, waiting, placed(first))
	// removed has the first event queued, and gets neither it nor a later one.
	removed.Remove()
	removed.Remove()

	// A call that is waiting when its listener is removed returns.
	got := make(chan error, 1)
	go func() {
		_, err := waiting.Next(context.Background())
		got <- err
	}()
	waiting.Remove()
	var ended *holds.ListenerEndedError
	select {
	case err := <-got:
		if !errors.As(err, &ended) {
			t.Fatalf("a waiting Next returned %v, want a ListenerEndedError", err)
		}
	case <-time.After(eventWait):
		t.Fatal("a waiting Next did not return when its listener was removed")
	}

	place(t, s, second, true)
	requireEvents(t, kept, placed(second))
	requireEnded(t, removed)
	requireEnded(t, waiting)
}

// A listener nobody reads holds up neither the writes nor another listener,
// and loses nothing.
func TestFeed_SlowListenerDelaysNothing(t *testing.T) {
	m := newMember(t)
	s := storeOver(t, m.eng)
	f := openFeed(t, m.hub, s)
	slow, quick := f.Listen(), f.Listen()
	var want []holds.Event
	for i := range 200 {
		id := hold("t"+strconv.Itoa(i), "billing")
		place(t, s, id, true)
		want = append(want, placed(id))
	}
	requireEvents(t, quick, want...)
	requireEvents(t, slow, want...)
}

func TestFeed_CloseEndsItsListeners(t *testing.T) {
	m := newMember(t)
	s := storeOver(t, m.eng)
	f := openFeed(t, m.hub, s)
	l, other := f.Listen(), f.Listen()
	id := hold("acme", "billing")
	place(t, s, id, true)
	requireEvents(t, other, placed(id))

	expired, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := other.Next(expired); !errors.Is(err, context.Canceled) {
		t.Fatalf("Next under a cancelled context = %v, want context.Canceled", err)
	}

	f.Close()
	f.Close()
	requireEvents(t, l, placed(id))
	requireEnded(t, l)
	requireEnded(t, other)
	requireEnded(t, f.Listen())
}

// flakyWatches fails the opens it is given errors for, and runs opened after
// each open that succeeds.
type flakyWatches struct {
	holds.PrefixWatcher
	mu     sync.Mutex
	errs   []error
	opened func()
}

func (w *flakyWatches) set(opened func(), errs ...error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.opened, w.errs = opened, errs
}

func (w *flakyWatches) WatchPrefix(ctx context.Context, prefix string, opts ...watch.WatchOption) (watch.Watcher, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.errs) > 0 {
		err := w.errs[0]
		w.errs = w.errs[1:]
		return nil, err
	}
	got, err := w.PrefixWatcher.WatchPrefix(ctx, prefix, opts...)
	if err == nil && w.opened != nil {
		w.opened()
	}
	return got, err
}

// A member that recovers from a snapshot was handed none of the changes the
// snapshot carries. It raises each of them once, and goes on.
func TestFeed_SnapshotRecoveryRaisesTheMissedChanges(t *testing.T) {
	source := newMember(t)
	s := storeOver(t, source.eng)
	lagging := newMember(t)
	watches := &flakyWatches{PrefixWatcher: lagging.hub}
	l := openFeed(t, watches, s).Listen()

	x, y := hold("acme", "billing"), hold("globex", "billing")
	place(t, s, x, true)
	lift(t, s, x, true)
	place(t, s, y, true)

	// History is detached while a recovery runs, and an open then fails.
	watches.set(nil, watch.ErrStartRevisionUnsupported)
	after := storeOver(t, openEngine(t, source.stg, lagging.hub))
	lift(t, after, y, true)
	requireEvents(t, l, placed(x), lifted(x), placed(y), lifted(y))
}

// Where the missed changes were compacted, the feed raises the difference
// between the holds it knew and those that stand.
func TestFeed_CompactedGapRaisesTheDifference(t *testing.T) {
	source := newMember(t)
	s := storeOver(t, source.eng)
	kept, gone := hold("initech", "billing"), hold("umbrella", "billing")
	place(t, s, kept, true)
	place(t, s, gone, true)

	lagging := newMember(t)
	watches := &flakyWatches{PrefixWatcher: lagging.hub}
	l := openFeed(t, watches, s).Listen()

	brief, stays := hold("acme", "billing"), hold("globex", "billing")
	place(t, s, brief, true)
	lift(t, s, brief, true)
	lift(t, s, gone, true)
	place(t, s, stays, true)
	if err := source.eng.Store().CompactNodeKeyspace(source.eng.Store().CurrentRevision()); err != nil {
		t.Fatalf("CompactNodeKeyspace: %v", err)
	}

	// One more hold is lifted once the new watch is open and before the
	// standing holds are read: both show it, and it is raised once.
	recovered := make(chan *holds.Store, 1)
	var once sync.Once
	watches.set(func() {
		once.Do(func() {
			after := <-recovered
			if removed, err := after.Remove(context.Background(), kept); err != nil || !removed {
				t.Errorf("Remove = %v, %v, want it removed", removed, err)
			}
			recovered <- after
		})
	})
	after := storeOver(t, openEngine(t, source.stg, lagging.hub))
	recovered <- after

	// The order within the difference is not defined, but liftings come first.
	ctx, cancel := context.WithTimeout(context.Background(), eventWait)
	defer cancel()
	got := make(map[holds.Event]bool)
	for range 2 {
		ev, err := l.Next(ctx)
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		got[ev] = true
	}
	if !got[lifted(gone)] || !got[lifted(kept)] {
		t.Fatalf("first events = %v, want both liftings", got)
	}
	requireEvents(t, l, placed(stays))
	last := hold("hooli", "billing")
	place(t, after, last, true)
	requireEvents(t, l, placed(last))
}

// endingWatches ends the watch it opened last when told to.
type endingWatches struct {
	holds.PrefixWatcher
	mu  sync.Mutex
	end context.CancelFunc
}

func (w *endingWatches) WatchPrefix(ctx context.Context, prefix string, opts ...watch.WatchOption) (watch.Watcher, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	got, err := w.PrefixWatcher.WatchPrefix(ctx, prefix, opts...)
	if err != nil {
		cancel()
		return nil, err
	}
	w.end = cancel
	return got, nil
}

// endDuring ends the open watch and runs missed before another can open.
func (w *endingWatches) endDuring(missed func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.end()
	missed()
}

// A store that keeps no revision history cannot supply what was applied
// between two watches. The feed raises the difference, and goes on, each time
// its watch ends.
func TestFeed_WatchEndsOnAStoreWithoutHistory(t *testing.T) {
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	eng := engine.NewKVEngine(memory.NewStorage(), engine.WithKVWatchHub(hub))
	s := storeOn(t, eng)
	if _, err := hub.WatchPrefix(context.Background(), holds.KeyPrefix, watch.WithStartRevision(1)); !errors.Is(err, watch.ErrStartRevisionUnsupported) {
		t.Fatalf("a start-revision watch = %v, want %v", err, watch.ErrStartRevisionUnsupported)
	}
	held := hold("initech", "billing")
	place(t, s, held, true)

	watches := &endingWatches{PrefixWatcher: hub}
	l := openFeed(t, watches, s).Listen()
	for i := range 3 {
		next, live := hold("t"+strconv.Itoa(i), "billing"), hold("t"+strconv.Itoa(i), "abuse")
		watches.endDuring(func() {
			lift(t, s, held, true)
			place(t, s, next, true)
		})
		requireEvents(t, l, lifted(held), placed(next))
		place(t, s, live, true)
		requireEvents(t, l, placed(live))
		held = next
	}
}

// A key under the prefix that names no hold raises nothing and stops nothing.
func TestFeed_IgnoresAKeyThatNamesNoHold(t *testing.T) {
	m := newMember(t)
	host := backend.NewLocalBackend(m.eng)
	t.Cleanup(func() { _ = host.Close() })
	kv := service.NewKVService(host, 1)
	stray := func(name string) {
		t.Helper()
		if err := kv.Put(context.Background(), holds.KeyPrefix+name, []byte("{}")); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	stray("before")
	s := storeOver(t, m.eng)
	l := openFeed(t, m.hub, s).Listen()
	stray("after")
	id := hold("acme", "billing")
	place(t, s, id, true)
	requireEvents(t, l, placed(id))
}

// blindWatches opens watches that do not report the revision they start at.
type blindWatches struct{ holds.PrefixWatcher }

func (b blindWatches) WatchPrefix(ctx context.Context, prefix string, opts ...watch.WatchOption) (watch.Watcher, error) {
	w, err := b.PrefixWatcher.WatchPrefix(ctx, prefix, opts...)
	return struct{ watch.Watcher }{w}, err
}

// unlistableKV fails every List.
type unlistableKV struct {
	kvstore.AtomicKVStore
	err error
}

func (u unlistableKV) List(context.Context, string) ([]string, error) { return nil, u.err }

func TestOpenFeed_Refusals(t *testing.T) {
	m := newMember(t)
	s := storeOver(t, m.eng)
	fault := errors.New("no quorum")
	unlistable, err := holds.NewStore(unlistableKV{AtomicKVStore: kvstore.NewMemoryKVStore(), err: fault})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	tests := []struct {
		name    string
		watches holds.PrefixWatcher
		store   *holds.Store
		op      string
		cause   error
	}{
		{"no watch service", nil, s, "open", nil},
		{"no store", m.hub, nil, "open", nil},
		{"watch fails", &flakyWatches{errs: []error{fault}}, s, "watch", fault},
		{"revision unknown", blindWatches{m.hub}, s, "watch", nil},
		{"list fails", m.hub, unlistable, "list", fault},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := holds.OpenFeed(context.Background(), tt.watches, tt.store, nil)
			var feedErr *holds.FeedError
			if !errors.As(err, &feedErr) || feedErr.Op != tt.op || feedErr.Error() == "" {
				t.Fatalf("OpenFeed = %v, want a FeedError of %s", err, tt.op)
			}
			if tt.cause != nil && !errors.Is(err, tt.cause) {
				t.Fatalf("OpenFeed = %v, want its cause %v", err, tt.cause)
			}
		})
	}
}

func TestChange_String(t *testing.T) {
	for c, want := range map[holds.Change]string{
		holds.ChangePlaced: "placed", holds.ChangeLifted: "lifted", 0: "unknown",
	} {
		if got := c.String(); got != want {
			t.Errorf("Change(%d) = %q, want %q", c, got, want)
		}
	}
}
