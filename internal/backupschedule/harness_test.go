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

package backupschedule

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clock"
	"github.com/jeremyhahn/go-qrdb/pkg/clock/clocktest"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// OpenSystemStore starts a one-member Raft host with the state machine smType
// and returns its guarded store. system_store_test.go sets it.
var OpenSystemStore func(t *testing.T, smType string) kvstore.KVStore

// onEachStateMachine runs test over the system store of a real one-member Raft
// host, once with each state machine a system shard can run.
func onEachStateMachine(t *testing.T, test func(t *testing.T, kv kvstore.KVStore)) {
	t.Helper()
	// Each host has directories of its own and spends most of its time waiting
	// for its election.
	t.Parallel()
	for _, smType := range []string{"pebble", "mvcc"} {
		t.Run(smType, func(t *testing.T) {
			t.Parallel()
			test(t, OpenSystemStore(t, smType))
		})
	}
}

func mustStore(t *testing.T, kv kvstore.KVStore) *runStore {
	t.Helper()
	s, err := newRunStore(kv)
	if err != nil {
		t.Fatalf("newRunStore: %v", err)
	}
	return s
}

// mustTake takes the claim and fails the test when it is not free.
func mustTake(t *testing.T, c *claimer) *claim {
	t.Helper()
	held, err := c.take(t.Context())
	if err != nil {
		t.Fatalf("%s: take: %v", c.member, err)
	}
	if held == nil {
		t.Fatalf("%s: the claim was not taken", c.member)
	}
	return held
}

// mustNotTake makes one attempt and fails the test when it takes the claim.
func mustNotTake(t *testing.T, c *claimer) {
	t.Helper()
	held, err := c.take(t.Context())
	if err != nil {
		t.Fatalf("%s: take: %v", c.member, err)
	}
	if held != nil {
		t.Fatalf("%s: took a claim that another member holds", c.member)
	}
}

// takeCapture takes the free capture claim for member.
func takeCapture(t *testing.T, s *runStore, member string) *claim {
	t.Helper()
	return mustTake(t, s.claimer(claimCapture, member, clock.Real()))
}

// takeOver makes member replace the capture claim that stands in s.
func takeOver(t *testing.T, s *runStore, member string) *claim {
	t.Helper()
	clk := clocktest.New()
	c := s.claimer(claimCapture, member, clk)
	mustNotTake(t, c)
	clk.Advance(claimStandsFor)
	return mustTake(t, c)
}

// wantLost fails the test unless err says that the claim is lost to holder.
func wantLost(t *testing.T, err error, holder string) {
	t.Helper()
	var lost *claimLostError
	if !errors.As(err, &lost) {
		t.Fatalf("error = %v, want a *claimLostError", err)
	}
	if lost.holder != holder {
		t.Fatalf("the claim is lost to %q, want %q", lost.holder, holder)
	}
}

var errStore = errors.New("the store did not answer")

// faultyStore is a guarded store in memory that can fail one operation.
type faultyStore struct {
	guardedStore
	// before fails an operation that then does nothing; after fails one that
	// was done. The key is the method's name, and one entry fails one call.
	before map[string]bool
	after  map[string]bool
}

func newFaultyStore() *faultyStore {
	return &faultyStore{
		guardedStore: kvstoretest.NewGuardedMemoryStore(),
		before:       map[string]bool{},
		after:        map[string]bool{},
	}
}

func (f *faultyStore) HasGuardedBatch() bool { return true }

// conditional runs one conditional write with the faults asked for.
func (f *faultyStore) conditional(method string, write func() (bool, error)) (bool, error) {
	if f.before[method] {
		delete(f.before, method)
		return false, errStore
	}
	applied, err := write()
	if f.after[method] {
		delete(f.after, method)
		return false, errStore
	}
	return applied, err
}

func (f *faultyStore) Get(ctx context.Context, key string) ([]byte, error) {
	if f.before["Get"] {
		delete(f.before, "Get")
		return nil, errStore
	}
	return f.guardedStore.Get(ctx, key)
}

func (f *faultyStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	return f.conditional("PutIfAbsent", func() (bool, error) { return f.guardedStore.PutIfAbsent(ctx, key, value) })
}

func (f *faultyStore) CompareAndSwap(ctx context.Context, key string, expected, value []byte) (bool, error) {
	return f.conditional("CompareAndSwap", func() (bool, error) {
		return f.guardedStore.CompareAndSwap(ctx, key, expected, value)
	})
}

func (f *faultyStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	return f.conditional("CompareAndDelete", func() (bool, error) {
		return f.guardedStore.CompareAndDelete(ctx, key, expected)
	})
}

func (f *faultyStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return f.conditional("PutAllIfAllUnchanged", func() (bool, error) {
		return f.guardedStore.PutAllIfAllUnchanged(ctx, guards, writes)
	})
}

// slot returns the due time of slot n of a schedule that is due each minute.
func slot(n int) time.Time {
	return time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(n) * time.Minute)
}
