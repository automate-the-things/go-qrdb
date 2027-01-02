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
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/internal/holds"
	"github.com/jeremyhahn/go-qrdb/internal/smwatch"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/store"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

var (
	errNoWatch = errors.New("no watch yet")
	errNoList  = errors.New("no list yet")
)

// followed is a hold service and the function that makes it follow a member.
type followed struct {
	*holds.Service
	follow func(context.Context, holds.WatchPrefixer, func(func()) func()) (<-chan struct{}, error)
}

// serviceOver returns a member's hold service, with the kind "tenant" and the
// sources "billing" and "abuse", which anyone may act as.
func serviceOver(t *testing.T, m *member) *followed {
	t.Helper()
	return serviceReading(t, m, asItIs)
}

// serviceReading is serviceOver with the member's own copy as wrap returns it.
func serviceReading(t *testing.T, m *member, wrap func(holds.LocalReader) holds.LocalReader) *followed {
	t.Helper()
	return serviceOn(t, m.eng, storeOver(t, m.eng), wrap)
}

// serviceOn is serviceReading for a member whose log applies to sm and whose
// hold store is records.
func serviceOn(t *testing.T, sm backend.SMAdapter, records *holds.Store, wrap func(holds.LocalReader) holds.LocalReader) *followed {
	t.Helper()
	host := backend.NewLocalBackend(sm)
	t.Cleanup(func() { _ = host.Close() })
	anyone := func(context.Context, *auth.Identity) error { return nil }
	reg := holds.NewRegistry()
	if err := errors.Join(
		reg.RegisterKind("tenant"),
		reg.RegisterSource("billing", anyone, "unpaid"),
		reg.RegisterSource("abuse", anyone, "spam"),
	); err != nil {
		t.Fatalf("register: %v", err)
	}
	s, follow, err := holds.NewService(context.Background(), reg, records, wrap(service.NewKVService(host, 1)), audit.NewRingBuffer(16), audit.FailClosed)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if s.Registry() != reg {
		t.Fatal("Registry is not the registry the service was given")
	}
	return &followed{Service: s, follow: follow}
}

func asItIs(local holds.LocalReader) holds.LocalReader { return local }

// noRecovery stands for a member that never recovers from a snapshot.
func noRecovery(func()) func() { return func() {} }

// change places or lifts a hold as ada and checks that it changed something.
func change(t *testing.T, s *followed, c holds.Change, id holds.ID, reason holds.Reason) {
	t.Helper()
	ctx := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "ada", TenantID: "ops"})
	var changed bool
	var err error
	if c == holds.ChangePlaced {
		changed, err = s.Place(ctx, id, reason, "")
	} else {
		changed, err = s.Lift(ctx, id)
	}
	if err != nil || !changed {
		t.Fatalf("%s %+v = %v, %v, want a change", c, id, changed, err)
	}
}

func requireHeldBy(t *testing.T, s *followed, target string, want ...string) {
	t.Helper()
	held, sources, err := s.IsHeld(context.Background(), "tenant", target)
	if err != nil || held != (len(want) > 0) || !slices.Equal(sources, want) {
		t.Fatalf("IsHeld(%s) = %v, %q, %v, want the sources %q", target, held, sources, err, want)
	}
}

func requireClosed(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(eventWait):
		t.Fatal("the followers did not end")
	}
}

// One value answers, lists and raises what was placed and lifted through it.
// The questions need no follower. A listener taken before Follow gets the
// changes applied after it, and ends with ctx.
func TestFollow_ServiceAnswersAndRaises(t *testing.T) {
	m := newMember(t)
	s := serviceOver(t, m)
	early := s.Listen()
	acme, globex := hold("acme", "billing"), hold("globex", "billing")
	change(t, s, holds.ChangePlaced, acme, "unpaid")
	requireHeldBy(t, s, "acme", "billing")

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done, err := s.follow(ctx, m.hub, noRecovery)
	if err != nil {
		t.Fatalf("Follow: %v", err)
	}
	change(t, s, holds.ChangePlaced, globex, "unpaid")
	change(t, s, holds.ChangePlaced, hold("acme", "abuse"), "spam")
	requireEvents(t, early, placed(globex), placed(hold("acme", "abuse")))

	onAcme, err := s.ByTarget(ctx, "tenant", "acme")
	if err != nil || len(onAcme) != 2 || onAcme[0].Source != "abuse" || onAcme[1].Source != "billing" {
		t.Fatalf("ByTarget = %+v, %v, want the holds of abuse and billing", onAcme, err)
	}
	byBilling, err := s.BySource(ctx, "billing")
	if err != nil || len(byBilling) != 2 || byBilling[0].ID != acme || byBilling[1].ID != globex {
		t.Fatalf("BySource = %+v, %v, want the holds on acme and globex", byBilling, err)
	}

	change(t, s, holds.ChangeLifted, globex, "")
	requireEvents(t, early, lifted(globex))

	cancel()
	requireClosed(t, done)
	requireEnded(t, early)
	requireEnded(t, s.Listen())
	requireHeldBy(t, s, "acme", "abuse", "billing")
}

// A member whose watches do not open at first says so, answers from its store,
// and raises every change made since, and none for a hold that stood.
func TestFollow_WatchThatDoesNotOpenAtFirst(t *testing.T) {
	m := newMember(t)
	s := serviceOver(t, m)
	before, after := hold("acme", "billing"), hold("globex", "billing")
	change(t, s, holds.ChangePlaced, before, "unpaid")

	opened := make(chan struct{}, 8)
	watches := &flakyWatches{PrefixWatcher: m.hub}
	// The answers' watch, the events' watch and its first retry fail.
	watches.set(func() { opened <- struct{}{} }, errNoWatch, errNoWatch, errNoWatch)
	l := s.Listen()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done, err := s.follow(ctx, watches, noRecovery)
	if !errors.Is(err, errNoWatch) {
		t.Fatalf("Follow = %v, want %v", err, errNoWatch)
	}
	requireHeldBy(t, s, "acme", "billing")
	change(t, s, holds.ChangePlaced, after, "unpaid")
	requireHeldBy(t, s, "globex", "billing")
	requireEvents(t, l, placed(after))
	requireClosed(t, opened)
	change(t, s, holds.ChangeLifted, after, "")
	requireEvents(t, l, lifted(after))

	cancel()
	requireClosed(t, done)
	requireEnded(t, l)
}

// durable is a state machine a member keeps its store in.
type durable interface {
	backend.SMAdapter
	Open(ctx context.Context, dir string, stopper <-chan struct{}) (uint64, error)
	Close(ctx context.Context) error
	PrepareSnapshot() (any, error)
	SaveSnapshot(ctx context.Context, snapshot any, w io.Writer, stopper <-chan struct{}) error
	RecoverFromSnapshot(ctx context.Context, r io.Reader, stopper <-chan struct{}) error
}

// registered returns the state machine the registry composes for smType over
// storage of its own, as a node's system shard is composed.
func registered(t *testing.T, smType string, hub *watch.Hub) backend.SMAdapter {
	t.Helper()
	create, err := statemachine.ResolveTypedWithStorage(smType, "", statemachine.StorageConfig{Root: t.TempDir()}, smwatch.Into(hub))
	if err != nil {
		t.Fatalf("resolve %s: %v", smType, err)
	}
	sm, ok := create(1, 1).(backend.SMAdapter)
	if !ok {
		t.Fatalf("the state machine %s is not a backend.SMAdapter", smType)
	}
	return sm
}

// durableMember opens sm over a hub of its own and returns the state machine,
// its hold service and the hub.
func durableMember(t *testing.T, open func(hub *watch.Hub) durable) (durable, *followed, *watch.Hub) {
	t.Helper()
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	sm := open(hub)
	if _, err := sm.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = sm.Close(context.Background()) })
	return sm, serviceOn(t, sm, storeOn(t, sm), asItIs), hub
}

// install replaces the store of to by a snapshot of from.
func install(t *testing.T, from, to durable) {
	t.Helper()
	snapshot, err := from.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	var stream bytes.Buffer
	if err := from.SaveSnapshot(context.Background(), snapshot, &stream, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if err := to.RecoverFromSnapshot(context.Background(), &stream, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}
}

// A snapshot changes holds with no watch event. Once it is installed the
// answers are those of the new store, a listener gets what differs, and the
// changes applied after it follow.
func TestFollow_SnapshotRecovery(t *testing.T) {
	for name, open := range map[string]func(hub *watch.Hub) durable{
		"mvcc": func(hub *watch.Hub) durable {
			sm := store.NewMVCCStateMachine(&pebble.Options{FS: vfs.NewMem()})
			sm.SetWatchHub(hub)
			return sm
		},
		"pebble": func(hub *watch.Hub) durable {
			sm := store.NewPebbleStateMachine(&pebble.Options{FS: vfs.NewMem()})
			sm.SetWatchHub(hub)
			return sm
		},
		"disk": func(hub *watch.Hub) durable {
			sm, ok := registered(t, "disk", hub).(durable)
			if !ok {
				t.Fatal("the state machine disk is not a durable one")
			}
			return sm
		},
	} {
		t.Run(name, func(t *testing.T) {
			ahead, leader, _ := durableMember(t, open)
			behind, s, hub := durableMember(t, open)
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			done, err := s.follow(ctx, hub, store.OnSnapshotRecovered)
			if err != nil {
				t.Fatalf("Follow: %v", err)
			}
			l := s.Listen()
			both, missed, later := hold("globex", "billing"), hold("acme", "billing"), hold("hooli", "billing")
			change(t, leader, holds.ChangePlaced, both, "unpaid")
			change(t, s, holds.ChangePlaced, both, "unpaid")
			requireEvents(t, l, placed(both))
			requireHeldBy(t, s, "globex", "billing")
			requireHeldBy(t, s, "acme")

			change(t, leader, holds.ChangeLifted, both, "")
			change(t, leader, holds.ChangePlaced, missed, "unpaid")
			install(t, ahead, behind)
			requireHeldBy(t, s, "globex")
			requireHeldBy(t, s, "acme", "billing")
			requireEvents(t, l, lifted(both), placed(missed))

			change(t, s, holds.ChangePlaced, later, "unpaid")
			requireEvents(t, l, placed(later))
			cancel()
			requireClosed(t, done)
		})
	}
}

// A member whose system shard runs a state machine of the registry answers
// and raises what that state machine applies.
func TestFollow_RegistryStateMachines(t *testing.T) {
	for _, smType := range []string{"memory", "standard", "concurrent", "highperf", "fast", "disk"} {
		t.Run(smType, func(t *testing.T) {
			hub := watch.NewHub()
			t.Cleanup(hub.Close)
			sm := registered(t, smType, hub)
			if onDisk, ok := sm.(durable); ok {
				if _, err := onDisk.Open(context.Background(), "sm", nil); err != nil {
					t.Fatalf("Open: %v", err)
				}
			}
			t.Cleanup(func() { _ = sm.Close(context.Background()) })
			s := serviceOn(t, sm, storeOn(t, sm), asItIs)
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			done, err := s.follow(ctx, hub, store.OnSnapshotRecovered)
			if err != nil {
				t.Fatalf("Follow: %v", err)
			}
			l := s.Listen()
			acme := hold("acme", "billing")
			requireHeldBy(t, s, "acme")
			change(t, s, holds.ChangePlaced, acme, "unpaid")
			requireEvents(t, l, placed(acme))
			requireHeldBy(t, s, "acme", "billing")
			change(t, s, holds.ChangeLifted, acme, "")
			requireEvents(t, l, lifted(acme))
			requireHeldBy(t, s, "acme")
			cancel()
			requireClosed(t, done)
		})
	}
}

// unlistable fails the first lists of every hold, as many as fails says.
type unlistable struct {
	holds.LocalReader
	fails atomic.Int64
}

func (u *unlistable) ListStale(ctx context.Context, prefix string) ([]string, error) {
	if prefix == holds.KeyPrefix && u.fails.Add(-1) >= 0 {
		return nil, errNoList
	}
	return u.LocalReader.ListStale(ctx, prefix)
}

// A member that cannot list the standing holds at start raises the changes its
// watch delivers, and lists them later: a watch that closes then still raises
// only what changed.
func TestFollow_StandingHoldsNotListedAtFirst(t *testing.T) {
	m := newMember(t)
	var local *unlistable
	s := serviceReading(t, m, func(r holds.LocalReader) holds.LocalReader {
		local = &unlistable{LocalReader: r}
		local.fails.Store(2)
		return local
	})
	stood, first, second := hold("acme", "billing"), hold("globex", "billing"), hold("hooli", "billing")
	change(t, s, holds.ChangePlaced, stood, "unpaid")

	watches := &noHistory{PrefixWatcher: m.hub, opened: make(chan watch.Watcher, 8)}
	l := s.Listen()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done, err := s.follow(ctx, watches, noRecovery)
	if err != nil {
		t.Fatalf("Follow: %v", err)
	}
	change(t, s, holds.ChangePlaced, first, "unpaid")
	requireEvents(t, l, placed(first))

	deadline := time.Now().Add(eventWait)
	for local.fails.Load() >= 0 {
		if time.Now().After(deadline) {
			t.Fatal("the standing holds were not listed again")
		}
		time.Sleep(time.Millisecond)
	}
	// The first watch is the answers', the second the events'.
	<-watches.opened
	if err := (<-watches.opened).Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	change(t, s, holds.ChangePlaced, second, "unpaid")
	requireEvents(t, l, placed(second))

	cancel()
	requireClosed(t, done)
	requireEnded(t, l)
}

// lateAnswers opens watches of which the first, the answers', delivers nothing.
type lateAnswers struct {
	holds.PrefixWatcher
	opened atomic.Int64
}

func (w *lateAnswers) WatchPrefix(ctx context.Context, prefix string, opts ...watch.WatchOption) (watch.Watcher, error) {
	got, err := w.PrefixWatcher.WatchPrefix(ctx, prefix, opts...)
	if err == nil && w.opened.Add(1) == 1 {
		return silentWatcher{got}, nil
	}
	return got, err
}

type silentWatcher struct{ watch.Watcher }

func (silentWatcher) Events() <-chan watch.WatchResponse { return nil }

// A listener that has the event of a change gets the answer that holds it, also
// when the cache has not read its own watch yet.
func TestFollow_AnswerChangesBeforeTheEvent(t *testing.T) {
	m := newMember(t)
	s := serviceOver(t, m)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done, err := s.follow(ctx, &lateAnswers{PrefixWatcher: m.hub}, noRecovery)
	if err != nil {
		t.Fatalf("Follow: %v", err)
	}
	l := s.Listen()
	acme := hold("acme", "billing")
	requireHeldBy(t, s, "acme")
	change(t, s, holds.ChangePlaced, acme, "unpaid")
	requireEvents(t, l, placed(acme))
	requireHeldBy(t, s, "acme", "billing")
	change(t, s, holds.ChangeLifted, acme, "")
	requireEvents(t, l, lifted(acme))
	requireHeldBy(t, s, "acme")
	cancel()
	requireClosed(t, done)
}
