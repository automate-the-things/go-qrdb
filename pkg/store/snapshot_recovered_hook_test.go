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

package store

import (
	"bytes"
	"context"
	"sync"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
)

// TestOnSnapshotRecovered_RunsAfterASuccessfulRecovery checks a recovery
// that replaced the store's records tells every subscriber, after the state
// machine's lock is released; that a failed recovery tells none; and that a
// subscriber that stopped is told nothing more.
func TestOnSnapshotRecovered_RunsAfterASuccessfulRecovery(t *testing.T) {
	mvcc := NewMVCCStateMachine(&pebble.Options{FS: vfs.NewMem()})
	plain := NewPebbleStateMachine(&pebble.Options{FS: vfs.NewMem()})
	t.Run("mvcc", func(t *testing.T) { requireRecoveryTold(t, recoverFamilies[0].open, mvcc, &mvcc.mu) })
	t.Run("pebble", func(t *testing.T) { requireRecoveryTold(t, recoverFamilies[1].open, plain, &plain.mu) })
}

// requireRecoveryTold recovers dst, whose lock is mu, from a snapshot of
// another state machine that open returns.
func requireRecoveryTold(t *testing.T, open func(*pebble.Options) recoverer, dst recoverer, mu *sync.RWMutex) {
	t.Helper()
	src := openRecoverer(t, open, &pebble.Options{FS: vfs.NewMem()}, "a", "b")
	want := snapshotOf(t, src)
	openRecoverer(t, func(*pebble.Options) recoverer { return dst }, nil, "old")

	calls, unlocked := 0, true
	stop := OnSnapshotRecovered(func() {
		calls++
		if !mu.TryLock() {
			unlocked = false
			return
		}
		mu.Unlock()
	})
	defer stop()

	if err := dst.RecoverFromSnapshot(context.Background(), bytes.NewReader(want), nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}
	if calls != 1 {
		t.Fatalf("after a recovery the subscriber ran %d times, want 1", calls)
	}
	if !unlocked {
		t.Fatal("the subscriber ran while the state machine's lock was held")
	}

	if err := dst.RecoverFromSnapshot(context.Background(), bytes.NewReader([]byte("not a snapshot")), nil); err == nil {
		t.Fatal("RecoverFromSnapshot of a malformed stream succeeded")
	}
	if calls != 1 {
		t.Fatalf("after a failed recovery the subscriber ran %d times in all, want 1", calls)
	}

	stop()
	if err := dst.RecoverFromSnapshot(context.Background(), bytes.NewReader(want), nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}
	if calls != 1 {
		t.Fatalf("after stop the subscriber ran %d times in all, want 1", calls)
	}
}
