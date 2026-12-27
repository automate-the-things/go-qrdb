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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// keyedFixture is a keyedInits over doubles: calls receives each statement
// handled, answer what each call returns.
type keyedFixture struct {
	*keyedInits
	cancel  context.CancelFunc
	calls   chan barrierinit.InitStatement
	answer  func(context.Context, barrierinit.InitStatement) error
	awaited atomic.Bool
	unread  atomic.Bool
	foreign atomic.Bool
}

var errPlacementsUnread = errors.New("placements cannot be read")

func newKeyedFixture(t *testing.T) *keyedFixture {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f := &keyedFixture{cancel: cancel, calls: make(chan barrierinit.InitStatement, 100),
		answer: func(context.Context, barrierinit.InitStatement) error { return nil }}
	f.keyedInits = newKeyedInits(ctx,
		func(clusterseal.Barrier) bool { return f.awaited.Load() },
		func(context.Context, clusterseal.Barrier) (bool, error) {
			if f.unread.Load() {
				return false, errPlacementsUnread
			}
			return !f.foreign.Load(), nil
		},
		func(ctx context.Context, s barrierinit.InitStatement) error {
			f.calls <- s
			return f.answer(ctx, s)
		}, slog.New(slog.DiscardHandler))
	f.patience, f.interval = 10*time.Second, 5*time.Millisecond
	t.Cleanup(func() { cancel(); f.wait() })
	return f
}

func keyedStatement(tenantID string, epoch uint64) barrierinit.InitStatement {
	return barrierinit.InitStatement{Barrier: clusterseal.TenantBarrier(tenantID), Epoch: epoch, StrategyID: "test-kms", KeyRef: "kms://owner-key"}
}

// settled waits for every call a poll started.
func (f *keyedFixture) settled(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		for _, e := range f.kept {
			if e.busy {
				return false
			}
		}
		return true
	}, 10*time.Second, time.Millisecond)
}

// A handled statement is handled again only while its barrier waits to be
// unsealed and this node serves it, and always at its latest epoch.
func TestKeyedInits_HandlesAgainWhileTheBarrierWaits(t *testing.T) {
	f := newKeyedFixture(t)
	require.NoError(t, f.handle(context.Background(), keyedStatement("acme", 1)))
	require.NoError(t, f.handle(context.Background(), keyedStatement("acme", 2)))
	require.Len(t, f.calls, 2)

	f.poll()
	f.settled(t)
	require.Len(t, f.calls, 2, "an open barrier's statement was handled again")

	f.awaited.Store(true)
	for _, closed := range []*atomic.Bool{&f.foreign, &f.unread} {
		closed.Store(true)
		f.poll()
		f.settled(t)
		require.Len(t, f.calls, 2, "a barrier this node may not serve was handled again")
		closed.Store(false)
	}

	<-f.calls
	<-f.calls
	f.poll()
	f.settled(t)
	require.Equal(t, uint64(2), (<-f.calls).Epoch)
	require.Empty(t, f.calls)
}

// A failed call is the watcher's to deliver again, so it is not kept.
func TestKeyedInits_AFailureIsTheWatchers(t *testing.T) {
	f := newKeyedFixture(t)
	refused := errors.New("refused")
	f.answer = func(context.Context, barrierinit.InitStatement) error { return refused }
	require.ErrorIs(t, f.handle(context.Background(), keyedStatement("acme", 1)), refused)
	require.Empty(t, f.kept)
}

// A provider that does not answer holds up neither the watcher nor another
// barrier, is asked once at a time, and is asked again after it failed.
func TestKeyedInits_AHangingProviderHoldsUpNoOther(t *testing.T) {
	f := newKeyedFixture(t)
	f.patience = time.Millisecond
	release := make(chan error)
	f.answer = func(_ context.Context, s barrierinit.InitStatement) error {
		if s.Barrier == clusterseal.TenantBarrier("slow") {
			return <-release
		}
		return nil
	}
	require.NoError(t, f.handle(context.Background(), keyedStatement("slow", 1)))
	f.patience = 10 * time.Second
	require.NoError(t, f.handle(context.Background(), keyedStatement("acme", 1)))
	require.Len(t, f.calls, 2)
	f.poll()
	require.Len(t, f.calls, 2, "asked again before the first call returned")

	release <- errors.New("unreachable")
	f.settled(t)
	f.start()
	release <- nil
	f.settled(t)
	require.Len(t, f.calls, 3)
}

// Only a tenant's key reference is kept: every other statement goes straight
// through, and one that no longer names a reference drops the kept one.
func TestKeyedInits_KeepsOnlyAKeyReference(t *testing.T) {
	f := newKeyedFixture(t)
	require.NoError(t, f.handle(context.Background(), keyedStatement("acme", 1)))
	require.Len(t, f.kept, 1)
	plain := keyedStatement("acme", 2)
	plain.StrategyID, plain.KeyRef = seal.StrategyNone, ""
	require.NoError(t, f.handle(context.Background(), plain))
	require.Empty(t, f.kept)
	node := keyedStatement("acme", 1)
	node.Barrier = clusterseal.NodeBarrier()
	require.NoError(t, f.handle(context.Background(), node))
	require.Empty(t, f.kept)
	require.Len(t, f.calls, 3)
}

// A caller that leaves gets its context's error and the statement is not
// kept; once the node stopped, no call starts.
func TestKeyedInits_StopsWithItsCallerAndTheNode(t *testing.T) {
	f := newKeyedFixture(t)
	f.answer = func(ctx context.Context, _ barrierinit.InitStatement) error {
		<-ctx.Done()
		return ctx.Err()
	}
	gone, leave := context.WithCancel(context.Background())
	leave()
	require.ErrorIs(t, f.handle(gone, keyedStatement("acme", 1)), context.Canceled)
	require.Empty(t, f.kept)

	f.cancel()
	f.wait()
	asked := len(f.calls)
	require.ErrorIs(t, f.handle(context.Background(), keyedStatement("acme", 1)), context.Canceled)
	require.Len(t, f.calls, asked)
}

// A node that knows none of its barriers' state unseals none.
func TestBarrierInit_AwaitsUnsealWithoutARegistry(t *testing.T) {
	require.False(t, (&BarrierInit{}).awaitsUnseal(clusterseal.TenantBarrier("acme")))
	reg := newHomeRegistry(t)
	b := &BarrierInit{barriers: reg}
	require.False(t, b.awaitsUnseal(clusterseal.TenantBarrier("acme")), "an unregistered barrier")
	require.NoError(t, reg.SystemBarrier().Seal())
	require.False(t, b.awaitsUnseal(clusterseal.TenantBarrier("acme")), "a sealed node barrier")
}
