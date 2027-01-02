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

package database

import (
	"context"
	"errors"
	"testing"
	"time"
)

// etcdTurnWait bounds a wait in a test for something the etcd turns do.
const etcdTurnWait = 10 * time.Second

// eventually fails the test unless cond holds within etcdTurnWait.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(etcdTurnWait); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("not within %s: %s", etcdTurnWait, what)
		}
	}
}

// awaitEtcdTurnsEnded waits until m runs no etcd observer call and none is
// asked for.
func awaitEtcdTurnsEnded(t *testing.T, m *Manager) {
	t.Helper()
	eventually(t, "every etcd turn ends", func() bool {
		m.etcdTurnsMu.Lock()
		defer m.etcdTurnsMu.Unlock()
		return len(m.etcdTurns) == 0
	})
}

// within returns what c delivers, and fails the test when that takes longer
// than etcdTurnWait.
func within(t *testing.T, what string, c <-chan error) error {
	t.Helper()
	select {
	case err := <-c:
		return err
	case <-time.After(etcdTurnWait):
		t.Fatalf("%s did not return within %s", what, etcdTurnWait)
		return nil
	}
}

// TestEtcdObserver_BlockedCallDoesNotHoldItsCaller: a caller whose change
// starts the observer's first call returns when its context ends, with the
// call still running. A change asked for meanwhile is told after that call,
// by the same run.
func TestEtcdObserver_BlockedCallDoesNotHoldItsCaller(t *testing.T) {
	moved := &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2380"}
	callers := map[string]struct {
		run  func(ctx context.Context, a, b *Manager) error
		want error
	}{
		"update": {
			run: func(ctx context.Context, a, _ *Manager) error {
				return a.UpdateEtcdForTenant(ctx, settingsOrderDB, settingsOrderEtcd())
			},
			want: context.Canceled,
		},
		"follow": {
			run: func(ctx context.Context, a, b *Manager) error {
				if err := b.UpdateEtcd(settingsOrderDB, settingsOrderEtcd()); err != nil {
					return err
				}
				return a.FollowCatalogRecord(ctx, settingsOrderTenant, settingsOrderDB)
			},
		},
	}
	for name, caller := range callers {
		t.Run(name, func(t *testing.T) {
			a, b, _ := newSettingsOrderNodes(t)
			if err := a.UpdateEtcd(settingsOrderDB, &EtcdConfig{}); err != nil {
				t.Fatalf("UpdateEtcd(disabled): %v", err)
			}
			o := newBlockingObserver()
			a.SetEtcdObserver(o.observe)

			ctx, cancel := context.WithCancel(tenantContext(settingsOrderTenant))
			defer cancel()
			returned := make(chan error, 1)
			go func() { returned <- caller.run(ctx, a, b) }()
			<-o.entered
			cancel()
			select {
			case err := <-returned:
				if !errors.Is(err, caller.want) {
					t.Errorf("caller returned %v, want %v", err, caller.want)
				}
			case <-time.After(etcdTurnWait):
				t.Errorf("the caller is held by the observer's call past its context")
			}

			if err := b.UpdateEtcd(settingsOrderDB, moved); err != nil {
				t.Errorf("UpdateEtcd on node b: %v", err)
			}
			if err := a.FollowCatalogRecord(context.Background(), settingsOrderTenant, settingsOrderDB); err != nil {
				t.Errorf("FollowCatalogRecord: %v", err)
			}
			close(o.release)
			awaitEtcdTurnsEnded(t, a)
			if len(o.applied) != 2 || !sameEtcd(o.applied[1], moved) {
				t.Fatalf("observer applied %+v, want two calls and %+v last", o.applied, moved)
			}
		})
	}
}

// TestDrop_WaitsForTheEtcdListener: a drop made while the observer is busy
// gives up its claims on the name and then waits until the observer has been
// told that the database is gone, or until its context ends. The database is
// dropped either way.
func TestDrop_WaitsForTheEtcdListener(t *testing.T) {
	start := func(t *testing.T) (o *blockingObserver, finish, cancel func(), dropped chan error) {
		t.Helper()
		a, b, _ := newSettingsOrderNodes(t)
		o = newBlockingObserver()
		finish = startBlockedFollow(t, a, b, o, settingsOrderEtcd())
		t.Cleanup(finish)
		ctx, cancel := context.WithCancel(tenantContext(settingsOrderTenant))
		t.Cleanup(cancel)
		dropped = make(chan error, 1)
		go func() { dropped <- a.DropForTenant(ctx, settingsOrderDB) }()

		key := keyFor(settingsOrderTenant, settingsOrderDB)
		eventually(t, "the drop releases its claims on the name", func() bool {
			if _, dropping := a.dropping.Load(key); dropping || !etcdTurnAsked(a) {
				return false
			}
			unclaim, ok := a.tryClaim(key)
			if ok {
				unclaim()
			}
			return ok
		})
		select {
		case err := <-dropped:
			t.Fatalf("the drop returned %v before the observer was told", err)
		case <-time.After(100 * time.Millisecond):
		}
		return o, finish, cancel, dropped
	}

	t.Run("told", func(t *testing.T) {
		o, finish, _, dropped := start(t)
		go finish()
		if err := within(t, "DropForTenant", dropped); err != nil {
			t.Fatalf("DropForTenant: %v", err)
		}
		o.mu.Lock()
		defer o.mu.Unlock()
		if n := len(o.applied); n != 2 || o.applied[1] != nil {
			t.Fatalf("observer applied %+v when the drop returned, want the setting and then nil", o.applied)
		}
	})
	t.Run("context ends", func(t *testing.T) {
		_, _, cancel, dropped := start(t)
		cancel()
		if err := within(t, "DropForTenant", dropped); err != nil {
			t.Fatalf("DropForTenant = %v, want nil: the database is dropped", err)
		}
	})
}

// TestUpdateEtcd_DatabaseGoneBeforeItsTurn: an update whose turn comes once
// its database was dropped, or dropped and created anew, says so, whatever the
// observer made of the database that has the name now.
func TestUpdateEtcd_DatabaseGoneBeforeItsTurn(t *testing.T) {
	moved := &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2380"}
	cases := map[string]struct {
		recreate bool
		err      error // what the observer returns for the update's turn
	}{
		"dropped":                       {},
		"created anew":                  {recreate: true},
		"created anew, and not applied": {recreate: true, err: listenerRefusedError{}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			a, b, _ := newSettingsOrderNodes(t)
			o := newBlockingObserver()
			o.err = tc.err
			finish := startBlockedFollow(t, a, b, o, settingsOrderEtcd())
			defer finish()

			updated := make(chan error, 1)
			go func() { updated <- a.UpdateEtcd(settingsOrderDB, moved) }()
			eventually(t, "the update asks for a turn", func() bool { return etcdTurnAsked(a) })

			ctx, cancel := context.WithCancel(tenantContext(settingsOrderTenant))
			defer cancel()
			dropped := make(chan error, 1)
			go func() { dropped <- a.DropForTenant(ctx, settingsOrderDB) }()
			key := keyFor(settingsOrderTenant, settingsOrderDB)
			eventually(t, "the drop releases its claims on the name", func() bool {
				if _, held := a.Local(settingsOrderDB, settingsOrderTenant); held {
					return false
				}
				unclaim, ok := a.tryClaim(key)
				if ok {
					unclaim()
				}
				return ok
			})
			cancel()
			if err := within(t, "DropForTenant", dropped); err != nil {
				t.Fatalf("DropForTenant: %v", err)
			}
			if tc.recreate {
				cfg := validMemoryConfig(settingsOrderDB)
				cfg.Backend = BackendRaft
				cfg.Protocol = ProtocolConfig{Etcd: settingsOrderEtcd()}
				if _, err := a.CreateForTenant(tenantContext(settingsOrderTenant), cfg); err != nil {
					t.Fatalf("CreateForTenant again: %v", err)
				}
			}
			finish()

			err := within(t, "UpdateEtcd", updated)
			var notApplied *SettingsNotAppliedError
			var notFound *NotFoundError
			if !errors.As(err, &notApplied) || !errors.As(err, &notFound) || notFound.Name != settingsOrderDB {
				t.Fatalf("UpdateEtcd = %v, want *SettingsNotAppliedError wrapping *NotFoundError", err)
			}
		})
	}
}

// TestUpdateEtcd_RecordChangedBeforeItsTurn: another node drops the database,
// or drops it and creates it anew, after a queued update was read back, and
// this node has not followed the catalog when the turn runs. The update is not
// acknowledged, whether it turns etcd off or moves it, and neither is one whose
// record cannot be read by then.
func TestUpdateEtcd_RecordChangedBeforeItsTurn(t *testing.T) {
	drop := func(t *testing.T, b *Manager) {
		t.Helper()
		if err := b.DropForTenant(tenantContext(settingsOrderTenant), settingsOrderDB); err != nil {
			t.Fatalf("DropForTenant on node b: %v", err)
		}
	}
	notFound := func(err error) bool {
		var gone *NotFoundError
		return errors.As(err, &gone) && gone.Name == settingsOrderDB
	}
	changes := map[string]struct {
		change func(t *testing.T, b *Manager, cat *updateHookCatalog)
		want   func(error) bool
	}{
		"dropped": {
			change: func(t *testing.T, b *Manager, _ *updateHookCatalog) { drop(t, b) },
			want:   notFound,
		},
		"created anew": {
			change: func(t *testing.T, b *Manager, _ *updateHookCatalog) {
				drop(t, b)
				// As on every node that serves, so the successor has an
				// incarnation of its own.
				b.SetKeyspaceReclaimer(&spyReclaimer{})
				b.SetShardIDClaimer(testShardClaimer(t))
				cfg := validMemoryConfig(settingsOrderDB)
				cfg.Backend = BackendRaft
				cfg.Protocol = ProtocolConfig{Etcd: settingsOrderEtcd()}
				if _, err := b.CreateForTenant(tenantContext(settingsOrderTenant), cfg); err != nil {
					t.Fatalf("CreateForTenant on node b: %v", err)
				}
			},
			want: notFound,
		},
		"not readable": {
			change: func(_ *testing.T, _ *Manager, cat *updateHookCatalog) { cat.getErr = catalogGetFailedError{} },
			want:   func(err error) bool { return errors.Is(err, catalogGetFailedError{}) },
		},
	}
	settings := map[string]*EtcdConfig{
		"disabled": {},
		"moved":    {Enabled: true, ListenAddr: "127.0.0.1:2380"},
	}
	for name, tc := range changes {
		for setting, etcd := range settings {
			t.Run(name+"/"+setting, func(t *testing.T) {
				a, b, cat := newSettingsOrderNodes(t)
				finish := startBlockedFollow(t, a, b, newBlockingObserver(), settingsOrderEtcd())
				defer finish()
				held, _ := a.Local(settingsOrderDB, settingsOrderTenant)

				updated := make(chan error, 1)
				go func() { updated <- a.UpdateEtcd(settingsOrderDB, etcd) }()
				eventually(t, "the update asks for a turn", func() bool { return etcdTurnAsked(a) })
				tc.change(t, b, cat)
				finish()

				err := within(t, "UpdateEtcd", updated)
				var notApplied *SettingsNotAppliedError
				if !errors.As(err, &notApplied) || !tc.want(err) {
					t.Errorf("UpdateEtcd = %v, want *SettingsNotAppliedError for the record", err)
				}
				if db, ok := a.Local(settingsOrderDB, settingsOrderTenant); !ok || db != held {
					t.Error("node a followed the catalog, want the update to find the change itself")
				}
			})
		}
	}
}

// TestSameDatabase: a database opened again is the one it was, by its
// incarnation; two without one are told apart by their entries.
func TestSameDatabase(t *testing.T) {
	first, none := &Database{incarnation: "1"}, &Database{}
	cases := map[string]struct {
		a, b *Database
		want bool
	}{
		"one entry":             {a: first, b: first, want: true},
		"one, no incarnation":   {a: none, b: none, want: true},
		"opened again":          {a: first, b: &Database{incarnation: "1"}, want: true},
		"created anew":          {a: first, b: &Database{incarnation: "2"}},
		"two, no incarnation":   {a: none, b: &Database{}},
		"not open on this node": {a: nil, b: first},
		"neither is open":       {},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := sameDatabase(tc.a, tc.b); got != tc.want {
				t.Errorf("sameDatabase = %t, want %t", got, tc.want)
			}
			if got := sameDatabase(tc.b, tc.a); got != tc.want {
				t.Errorf("sameDatabase, the other way round = %t, want %t", got, tc.want)
			}
		})
	}
}

// TestManagerClose_EndsAQueuedEtcdTurnOnce: a turn asked for while Close waits
// for the running observer call fails at once and leaves the queued turn to the
// running one, which ends it.
func TestManagerClose_EndsAQueuedEtcdTurnOnce(t *testing.T) {
	a, b, _ := newSettingsOrderNodes(t)
	o := newBlockingObserver()
	finish := startBlockedFollow(t, a, b, o, settingsOrderEtcd())
	defer finish()

	queued, _ := a.takeEtcdTurn(settingsOrderTenant, settingsOrderDB)
	closed := make(chan error, 1)
	go func() { closed <- a.Close() }()
	eventually(t, "Close stops the turns", func() bool {
		a.etcdTurnsMu.Lock()
		defer a.etcdTurnsMu.Unlock()
		return a.etcdTurnsClosed
	})

	ended, cancel := context.WithCancel(context.Background())
	cancel()
	late, starts := a.takeEtcdTurn(settingsOrderTenant, settingsOrderDB)
	if starts || !late.wait(ended) || !errors.Is(late.err, errEtcdTurnsClosed) {
		t.Errorf("a turn taken during Close: starts = %t, error = %v, want one that has ended with %v", starts, late.err, errEtcdTurnsClosed)
	}
	if late == queued || queued.wait(ended) {
		t.Error("the queued turn ended before the running one")
	}

	finish()
	if err := within(t, "Close", closed); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !queued.wait(ended) || !errors.Is(queued.err, errEtcdTurnsClosed) {
		t.Errorf("the queued turn's error after Close = %v, want %v", queued.err, errEtcdTurnsClosed)
	}
	if len(o.applied) != 1 {
		t.Errorf("observer called %d times, want only the call that was running", len(o.applied))
	}
}

// TestManagerClose_EndsTheEtcdTurns: Close returns once the running observer
// call has ended. The turn behind it is not run, and its waiter is told so, as
// is one that asks for a turn of the closed manager.
func TestManagerClose_EndsTheEtcdTurns(t *testing.T) {
	a, b, _ := newSettingsOrderNodes(t)
	o := newBlockingObserver()
	finish := startBlockedFollow(t, a, b, o, settingsOrderEtcd())
	defer finish()
	db, _ := a.Local(settingsOrderDB, settingsOrderTenant)

	queued := make(chan error, 1)
	go func() { queued <- a.applyEtcd(context.Background(), db) }()
	eventually(t, "the update asks for a turn", func() bool { return etcdTurnAsked(a) })
	closed := make(chan error, 1)
	go func() { closed <- a.Close() }()
	eventually(t, "Close stops the turns", func() bool {
		a.etcdTurnsMu.Lock()
		defer a.etcdTurnsMu.Unlock()
		return a.etcdTurnsClosed
	})
	select {
	case err := <-closed:
		t.Fatalf("Close returned %v while the observer was called", err)
	case <-time.After(100 * time.Millisecond):
	}
	finish()
	if err := within(t, "Close", closed); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := within(t, "the queued update", queued); !errors.Is(err, errEtcdTurnsClosed) {
		t.Fatalf("the queued update = %v, want %v", err, errEtcdTurnsClosed)
	}
	if err := a.applyEtcd(context.Background(), db); !errors.Is(err, errEtcdTurnsClosed) {
		t.Fatalf("an update after Close = %v, want %v", err, errEtcdTurnsClosed)
	}
	if len(o.applied) != 1 {
		t.Fatalf("observer called %d times, want only the call that was running", len(o.applied))
	}
}
