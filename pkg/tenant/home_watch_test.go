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

package tenant

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// stubHomeWatcher is a home group's watch service; the resolver only hands
// it out, so it is never asked to watch.
type stubHomeWatcher struct{}

func (stubHomeWatcher) WatchPrefix(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
	return nil, errors.New("stubHomeWatcher: not watched")
}

// watchingHomeSource is a fakeHomeSource that also hands out its tenants'
// home-group watch services.
type watchingHomeSource struct {
	*fakeHomeSource
	watcher    HomeWatcher
	watchErr   error
	watchCalls []string
}

func (s *watchingHomeSource) HomeWatch(_ context.Context, tenantID string) (HomeWatcher, error) {
	s.watchCalls = append(s.watchCalls, tenantID)
	if s.watchErr != nil {
		return nil, s.watchErr
	}
	return s.watcher, nil
}

func homeWatchOf(t *testing.T, f *homeFixture) HomeWatchSource {
	t.Helper()
	hw, ok := f.resolver.(HomeWatchSource)
	if !ok {
		t.Fatal("the default StoreResolver must implement HomeWatchSource")
	}
	return hw
}

func TestStoreResolver_HomeWatch(t *testing.T) {
	ctx := context.Background()

	t.Run("hands out the source's watcher", func(t *testing.T) {
		f := newHomeFixture(t)
		f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
		src := &watchingHomeSource{fakeHomeSource: newFakeHomeSource(), watcher: stubHomeWatcher{}}
		f.router.SetHomeStoreSource(src)

		w, err := homeWatchOf(t, f).HomeWatch(ctx, "vault")
		if err != nil {
			t.Fatalf("HomeWatch: %v", err)
		}
		if w != src.watcher {
			t.Fatalf("HomeWatch = %v, want the source's watcher", w)
		}
		if len(src.watchCalls) != 1 || src.watchCalls[0] != "vault" {
			t.Fatalf("source asked for %v, want [vault]", src.watchCalls)
		}
	})

	t.Run("no source attached", func(t *testing.T) {
		f := newHomeFixture(t)
		f.createIsolated(t, "vault", TenantIsolationPolicyInherit)

		_, err := homeWatchOf(t, f).HomeWatch(ctx, "vault")
		var unavailable *TenantHomeUnavailableError
		if !errors.As(err, &unavailable) || !errors.Is(err, ErrTenantHomeNotAttached) {
			t.Fatalf("err = %v, want TenantHomeUnavailableError wrapping ErrTenantHomeNotAttached", err)
		}
	})

	t.Run("source without a watch service", func(t *testing.T) {
		f := newHomeFixture(t)
		f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
		f.router.SetHomeStoreSource(newFakeHomeSource())

		_, err := homeWatchOf(t, f).HomeWatch(ctx, "vault")
		if !errors.Is(err, ErrHomeWatchUnsupported) {
			t.Fatalf("err = %v, want ErrHomeWatchUnsupported", err)
		}
	})

	t.Run("source fails", func(t *testing.T) {
		f := newHomeFixture(t)
		f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
		down := errors.New("home group unreachable")
		f.router.SetHomeStoreSource(&watchingHomeSource{fakeHomeSource: newFakeHomeSource(), watchErr: down})

		_, err := homeWatchOf(t, f).HomeWatch(ctx, "vault")
		var unavailable *TenantHomeUnavailableError
		if !errors.As(err, &unavailable) || !errors.Is(err, down) {
			t.Fatalf("err = %v, want TenantHomeUnavailableError wrapping the source's error", err)
		}
	})

	t.Run("sealed tenant never reaches the source", func(t *testing.T) {
		f := newHomeFixture(t)
		f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
		src := &watchingHomeSource{fakeHomeSource: newFakeHomeSource(), watcher: stubHomeWatcher{}}
		f.router.SetHomeStoreSource(src)
		if err := f.reg.SealTenant("vault"); err != nil {
			t.Fatalf("SealTenant: %v", err)
		}

		w, err := homeWatchOf(t, f).HomeWatch(ctx, "vault")
		if !errors.Is(err, ErrTenantSealed) || w != nil {
			t.Fatalf("HomeWatch = (%v, %v), want ErrTenantSealed and no watcher", w, err)
		}
		if len(src.watchCalls) != 0 {
			t.Fatalf("source consulted %d times for a sealed tenant", len(src.watchCalls))
		}
	})
}
