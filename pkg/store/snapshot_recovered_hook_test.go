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
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
)

// TestOnSnapshotRecovered_RunsAfterASuccessfulRecovery checks a recovery
// that replaced the store's records tells every subscriber, after the state
// machine's lock is released; that a failed recovery tells none; and that a
// subscriber that stopped is told nothing more.
func TestOnSnapshotRecovered_RunsAfterASuccessfulRecovery(t *testing.T) {
	src := openRecoverer(t, recoverFamilies[0].open, &pebble.Options{FS: vfs.NewMem()}, "a", "b")
	want := snapshotOf(t, src)
	dst := NewMVCCStateMachine(&pebble.Options{FS: vfs.NewMem()})
	openRecoverer(t, func(*pebble.Options) recoverer { return dst }, nil, "old")

	calls, unlocked := 0, true
	stop := OnSnapshotRecovered(func() {
		calls++
		if !dst.mu.TryLock() {
			unlocked = false
			return
		}
		dst.mu.Unlock()
	})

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
