// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
