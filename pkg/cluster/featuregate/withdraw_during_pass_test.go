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

package featuregate

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// stalledKV is a system store that, once armed, holds every read and write
// until released: the system shard has lost its leader, so an activation
// pass that reaches it waits out the election.
type stalledKV struct {
	*memKV
	armed   atomic.Bool
	entered chan struct{}
	once    sync.Once
	release chan struct{}
}

func newStalledKV(kv *memKV) *stalledKV {
	return &stalledKV{memKV: kv, entered: make(chan struct{}), release: make(chan struct{})}
}

func (k *stalledKV) stall(ctx context.Context) error {
	if !k.armed.Load() {
		return nil
	}
	k.once.Do(func() { close(k.entered) })
	select {
	case <-k.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (k *stalledKV) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if err := k.stall(ctx); err != nil {
		return false, err
	}
	return k.memKV.PutIfAbsent(ctx, key, value)
}

func (k *stalledKV) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if err := k.stall(ctx); err != nil {
		return false, err
	}
	return k.memKV.CompareAndSwap(ctx, key, expected, next)
}

func (k *stalledKV) Get(ctx context.Context, key string) ([]byte, error) {
	if err := k.stall(ctx); err != nil {
		return nil, err
	}
	return k.memKV.Get(ctx, key)
}

func (k *stalledKV) ListAll(ctx context.Context, prefix string) ([]string, error) {
	if err := k.stall(ctx); err != nil {
		return nil, err
	}
	return k.memKV.ListAll(ctx, prefix)
}

func (k *stalledKV) ListStale(ctx context.Context, prefix string) ([]string, error) {
	if err := k.stall(ctx); err != nil {
		return nil, err
	}
	return k.memKV.ListStale(ctx, prefix)
}

func (k *stalledKV) Delete(ctx context.Context, key string) error {
	if err := k.stall(ctx); err != nil {
		return err
	}
	return k.memKV.Delete(ctx, key)
}

// A node's withdrawal reaches the gate's view while an activation pass is
// held up by the system store (go-qrdb#2365): the pass a leader change
// stalls for seconds must not hold back the advertisement events that
// arrive meanwhile.
func TestGate_WithdrawalIsSeenWhileAnActivationPassIsStalled(t *testing.T) {
	store := newLeaseStore()
	kv := newStalledKV(peersRecordedKV(t))
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, store))
	t.Cleanup(func() { close(kv.release) })

	// Node 3 advertising starts a pass, and the pass stalls in the store.
	kv.armed.Store(true)
	store.advertise(t, 3, "n3:7000", SupportedNames()...)
	<-kv.entered
	eventually(t, func() bool { return g.Supports("n3:7000", GuardedWrites) }, "node 3's advertisement was never seen")

	store.expire(3)
	eventually(t, func() bool { return !g.Supports("n3:7000", GuardedWrites) },
		"node 3's withdrawal waited behind the stalled activation pass")
}
