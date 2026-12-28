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

package tenant

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// watchedHome is a home store whose watch is a hub the test publishes to.
type watchedHome struct {
	HomeKVStore
	hub      *watch.Hub
	indexErr error
}

func (h *watchedHome) WatchPrefix(ctx context.Context, prefix string, startRevision int64) (watch.Watcher, error) {
	return h.hub.WatchPrefix(ctx, prefix, watch.WithStartRevision(startRevision))
}

func (h *watchedHome) RegisterEntityIndexes(entityType string, indexes []kvstore.EntityIndex) error {
	if h.indexErr != nil {
		return h.indexErr
	}
	return h.HomeKVStore.RegisterEntityIndexes(entityType, indexes)
}

// watchedHomeOpener opens watchedHomes over the homes of a memHomeOpener.
type watchedHomeOpener struct {
	*memHomeOpener
	hub      *watch.Hub
	indexErr error
}

func (o *watchedHomeOpener) OpenHome(ctx context.Context, tb *seal.TenantBarrier) (HomeKVStore, func(), error) {
	home, release, err := o.memHomeOpener.OpenHome(ctx, tb)
	if err != nil {
		return nil, nil, err
	}
	return &watchedHome{HomeKVStore: home, hub: o.hub, indexErr: o.indexErr}, release, nil
}

// watchedHomeFixture returns the home store of an isolated tenant, "vault",
// whose homes opener opens.
func watchedHomeFixture(t *testing.T, opener HomeOpener, admission HomeAdmission) (*homeFixture, kvstore.WatchableKVStore) {
	t.Helper()
	f := newHomeFixture(t)
	f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
	homes, err := NewLocalHomes(f.reg, opener, WithHomeAdmission(admission))
	if err != nil {
		t.Fatalf("NewLocalHomes: %v", err)
	}
	store, err := homes.HomeStore(context.Background(), "vault")
	if err != nil {
		t.Fatalf("HomeStore: %v", err)
	}
	watchable, ok := store.(kvstore.WatchableKVStore)
	if !ok {
		t.Fatalf("%T is not a kvstore.WatchableKVStore", store)
	}
	return f, watchable
}

func newWatchedOpener(t *testing.T) *watchedHomeOpener {
	t.Helper()
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	return &watchedHomeOpener{memHomeOpener: newMemHomeOpener(), hub: hub}
}

// Opening the watch is one admitted operation; the open watch holds no
// admission, so it cannot stall the migration that waits them out.
func TestAdmittedHomeStoreWatch_HoldsNoAdmissionWhileOpen(t *testing.T) {
	opener := newWatchedOpener(t)
	admission := &countingAdmission{}
	_, store := watchedHomeFixture(t, opener, admission)

	w, err := store.WatchPrefix(context.Background(), "job/", 0)
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	if admitted, released, inflight := admission.counts(); admitted != 1 || released != 1 || inflight != 0 {
		t.Fatalf("admitted %d, released %d, in flight %d with the watch open; want 1, 1, 0", admitted, released, inflight)
	}

	opener.hub.NotifyPut([]byte("job/1"), &kv.KeyValue{Key: []byte("job/1"), Value: []byte("v"), ModRevision: 3}, nil)
	select {
	case resp := <-w.Events():
		if len(resp.Events) != 1 || string(resp.Events[0].Kv.Key) != "job/1" {
			t.Fatalf("response = %+v; want one event of job/1", resp)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no event arrived")
	}
}

// A tenant whose home cannot be reached is refused when the watch opens, with
// the typed error resolving its store gives.
func TestAdmittedHomeStoreWatch_UnreachableHomeIsRefused(t *testing.T) {
	fenced := errors.New("fenced")
	cases := map[string]struct {
		admission *countingAdmission
		before    func(t *testing.T, f *homeFixture)
		want      error
	}{
		"sealed": {
			admission: &countingAdmission{},
			before: func(t *testing.T, f *homeFixture) {
				if err := f.reg.SealTenant("vault"); err != nil {
					t.Fatalf("SealTenant: %v", err)
				}
			},
			want: seal.ErrSealed,
		},
		"unregistered": {
			admission: &countingAdmission{},
			before: func(t *testing.T, f *homeFixture) {
				if err := f.reg.UnregisterTenant("vault"); err != nil {
					t.Fatalf("UnregisterTenant: %v", err)
				}
			},
			want: seal.ErrTenantNotFound,
		},
		"admission refused": {
			admission: &countingAdmission{err: fenced},
			before:    func(*testing.T, *homeFixture) {},
			want:      fenced,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f, store := watchedHomeFixture(t, newWatchedOpener(t), tc.admission)
			tc.before(t, f)

			_, err := store.WatchPrefix(context.Background(), "", 0)
			var unavailable *TenantHomeUnavailableError
			if !errors.As(err, &unavailable) || unavailable.TenantID != "vault" {
				t.Fatalf("WatchPrefix = %v; want *TenantHomeUnavailableError for vault", err)
			}
			if !errors.Is(err, ErrTenantSealed) || !errors.Is(err, tc.want) {
				t.Fatalf("WatchPrefix = %v; want it to match ErrTenantSealed and %v", err, tc.want)
			}
		})
	}
}

// A caller that gave up is told so, not that the home is unavailable.
func TestAdmittedHomeStoreWatch_CancelledContextIsNotAnUnavailableHome(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, store := watchedHomeFixture(t, newWatchedOpener(t), &countingAdmission{err: ctx.Err()})

	_, err := store.WatchPrefix(ctx, "", 0)
	if !errors.Is(err, context.Canceled) || errors.Is(err, ErrTenantSealed) {
		t.Fatalf("WatchPrefix = %v; want context.Canceled alone", err)
	}
}

// The home's own answer to the open is returned unchanged.
func TestAdmittedHomeStoreWatch_TheHomesRefusalIsReturned(t *testing.T) {
	_, store := watchedHomeFixture(t, newWatchedOpener(t), &countingAdmission{})

	_, err := store.WatchPrefix(context.Background(), "", 5)
	if !errors.Is(err, watch.ErrStartRevisionUnsupported) || errors.Is(err, ErrTenantSealed) {
		t.Fatalf("WatchPrefix = %v; want watch.ErrStartRevisionUnsupported alone", err)
	}
}

// A declaration the home refused is reported to the watch that applied it, as
// to any other operation, and the next open goes through.
func TestAdmittedHomeStoreWatch_RefusedIndexIsReportedOnce(t *testing.T) {
	opener := newWatchedOpener(t)
	opener.indexErr = kvstore.ErrIndexUnsupported
	_, store := watchedHomeFixture(t, opener, &countingAdmission{})
	if err := store.RegisterEntityIndexes("member", []kvstore.EntityIndex{{FieldName: "Team"}}); err != nil {
		t.Fatalf("RegisterEntityIndexes: %v", err)
	}

	_, err := store.WatchPrefix(context.Background(), "", 0)
	var refused *HomeIndexRefusedError
	if !errors.As(err, &refused) || errors.Is(err, ErrTenantSealed) {
		t.Fatalf("WatchPrefix = %v; want *HomeIndexRefusedError alone", err)
	}
	w, err := store.WatchPrefix(context.Background(), "", 0)
	if err != nil {
		t.Fatalf("second WatchPrefix: %v", err)
	}
	_ = w.Close()
}

// A home that offers no watch is refused with a typed error that names the
// tenant; it is not polled, and it is not called sealed.
func TestAdmittedHomeStoreWatch_UnwatchableHomeIsRefused(t *testing.T) {
	_, store := watchedHomeFixture(t, newMemHomeOpener(), &countingAdmission{})

	_, err := store.WatchPrefix(context.Background(), "", 0)
	if !errors.Is(err, errors.ErrUnsupported) || errors.Is(err, ErrTenantSealed) {
		t.Fatalf("WatchPrefix = %v; want errors.ErrUnsupported alone", err)
	}
	if !strings.Contains(err.Error(), `"vault"`) {
		t.Fatalf("WatchPrefix = %q; want it to name the tenant", err)
	}
}
