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

package backend

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// mustFence takes the write fence of lb.
func mustFence(t *testing.T, lb *LocalBackend) func() {
	t.Helper()
	release, err := lb.Fence(context.Background())
	if err != nil {
		t.Fatalf("Fence: %v", err)
	}
	return release
}

// proposeAsync proposes cmd on its own goroutine and returns where its error
// arrives.
func proposeAsync(lb *LocalBackend, cmd string) <-chan error {
	done := make(chan error, 1)
	go func() {
		_, err := lb.SyncPropose(context.Background(), 1, []byte(cmd))
		done <- err
	}()
	return done
}

// requireWaiting fails the test if a proposal has returned once every
// goroutine of the bubble is blocked.
func requireWaiting(t *testing.T, done <-chan error) {
	t.Helper()
	synctest.Wait()
	select {
	case err := <-done:
		t.Fatalf("SyncPropose returned under the fence: %v; want it to wait", err)
	default:
	}
}

// TestLocalBackend_FenceHoldsWrites: a write issued while the fence is held
// waits for it, neither applied nor refused, and applies once the fence is
// released. A second release of one fence does not lift the next one.
func TestLocalBackend_FenceHoldsWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSlowSyncSM(0)
		lb := NewLocalBackend(s)

		release := mustFence(t, lb)
		first := proposeAsync(lb, "k1")
		requireWaiting(t, first)
		if s.isSynced([]byte("k1")) {
			t.Fatal("the write was applied under the fence")
		}

		release()
		if err := <-first; err != nil {
			t.Fatalf("SyncPropose after release: %v", err)
		}
		if !s.isSynced([]byte("k1")) {
			t.Fatal("the write was not applied after the release")
		}

		releaseNext := mustFence(t, lb)
		release()
		second := proposeAsync(lb, "k2")
		requireWaiting(t, second)
		releaseNext()
		if err := <-second; err != nil {
			t.Fatalf("SyncPropose after the second release: %v", err)
		}
	})
}

// TestLocalBackend_FenceWaitsForUpdateInFlight: the fence is granted only when
// the Update that was running has returned, so its cut holds all of that
// Update or none of it.
func TestLocalBackend_FenceWaitsForUpdateInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSlowSyncSM(time.Second)
		lb := NewLocalBackend(s)
		done := proposeAsync(lb, "k1")
		synctest.Wait()

		release := mustFence(t, lb)
		defer release()
		if !s.isSynced([]byte("k1")) {
			t.Fatal("the fence was granted while an Update was in flight")
		}
		if err := <-done; err != nil {
			t.Fatalf("SyncPropose: %v", err)
		}
	})
}

// TestLocalBackend_FenceHonoursContext: a fence waiting on a held token ends
// with its context, and a context that has ended never gets a fence, also
// when the token is free.
func TestLocalBackend_FenceHonoursContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lb := NewLocalBackend(newSlowSyncSM(0))
		release := mustFence(t, lb)
		ctx, cancel := context.WithCancel(context.Background())
		waiting := make(chan error, 1)
		go func() {
			_, err := lb.Fence(ctx)
			waiting <- err
		}()
		synctest.Wait()
		cancel()
		if err := <-waiting; !errors.Is(err, context.Canceled) {
			t.Fatalf("waiting Fence = %v; want context.Canceled", err)
		}
		release()

		// select picks at random between the free token and the ended
		// context, so one call would not show that both are refused.
		for range 64 {
			if _, err := lb.Fence(ctx); !errors.Is(err, context.Canceled) {
				t.Fatalf("Fence with an ended context = %v; want context.Canceled", err)
			}
		}
		// None of the refused calls kept the token.
		if err := <-proposeAsync(lb, "k1"); err != nil {
			t.Fatalf("SyncPropose after refused fences: %v", err)
		}
	})
}

// TestLocalBackend_FenceFailsWhenClosed: a closed backend gives no fence, and
// neither does one that closes while the fence is waited for.
func TestLocalBackend_FenceFailsWhenClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lb := NewLocalBackend(newSlowSyncSM(0))
		release := mustFence(t, lb)
		waiting := make(chan error, 1)
		go func() {
			_, err := lb.Fence(context.Background())
			waiting <- err
		}()
		synctest.Wait()
		if err := lb.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		release()

		var closed *BackendClosedError
		if err := <-waiting; !errors.As(err, &closed) {
			t.Fatalf("Fence on a backend closed during the wait = %v; want BackendClosedError", err)
		}
		if len(lb.applier) != 0 {
			t.Fatal("the refused fence kept the applier token")
		}
		if _, err := lb.Fence(context.Background()); !errors.As(err, &closed) {
			t.Fatalf("Fence on a closed backend = %v; want BackendClosedError", err)
		}
	})
}

// reloadingSM is a state machine that keeps the counters, indexes and
// leases an online restore asks the backend to reload.
type reloadingSM struct {
	*SimpleStateMachine
	reloaded []string
	err      error
}

func (r *reloadingSM) ReloadRevision() error {
	r.reloaded = append(r.reloaded, "revision")
	return r.err
}

func (r *reloadingSM) ReloadIndexes() error {
	r.reloaded = append(r.reloaded, "indexes")
	return r.err
}

func (r *reloadingSM) ReloadLeases() error {
	r.reloaded = append(r.reloaded, "leases")
	return r.err
}

func TestLocalBackend_ReloadsReachTheStateMachine(t *testing.T) {
	plain := newTestLocalBackend()
	for name, reload := range map[string]func() error{
		"revision": plain.ReloadRevision, "indexes": plain.ReloadIndexes, "leases": plain.ReloadLeases,
	} {
		if err := reload(); err != nil {
			t.Fatalf("Reload %s on a state machine without it = %v", name, err)
		}
	}

	sm := &reloadingSM{SimpleStateMachine: NewSimpleStateMachine(memory.NewStorage(), nil)}
	lb := NewLocalBackend(sm)
	if err := lb.ReloadRevision(); err != nil {
		t.Fatal(err)
	}
	if err := lb.ReloadIndexes(); err != nil {
		t.Fatal(err)
	}
	if err := lb.ReloadLeases(); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(sm.reloaded, ","); got != "revision,indexes,leases" {
		t.Fatalf("reloaded %q", got)
	}
	sm.err = errors.New("reload failed")
	for _, reload := range []func() error{lb.ReloadRevision, lb.ReloadIndexes, lb.ReloadLeases} {
		if err := reload(); !errors.Is(err, sm.err) {
			t.Fatalf("reload = %v; want the state machine's error", err)
		}
	}
}

func TestLocalBackend_ObserverAndFollowerRead(t *testing.T) {
	lb := newTestLocalBackend()
	var opErr *ClusterOperationError
	if _, err := lb.RequestAddObserverWithIdentity(context.Background(), 1, 2, "addr", "id", 0); !errors.As(err, &opErr) {
		t.Fatalf("RequestAddObserverWithIdentity = %v; want ClusterOperationError", err)
	}
	want, wantErr := lb.SyncRead(context.Background(), 1, []byte("k"))
	got, err := lb.FollowerRead(context.Background(), 1, []byte("k"))
	if (err == nil) != (wantErr == nil) || fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("FollowerRead = %v, %v; SyncRead = %v, %v", got, err, want, wantErr)
	}
}
