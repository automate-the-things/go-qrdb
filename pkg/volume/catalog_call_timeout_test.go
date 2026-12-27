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

package volume

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

// lostReplyKV is a fakeKV whose Get of one key, while armed, never answers
// until its context ends: a forwarded raft read whose reply was lost when
// the leader stopped.
type lostReplyKV struct {
	*fakeKV
	key   string
	armed atomic.Bool
}

func (k *lostReplyKV) Get(ctx context.Context, key string) ([]byte, error) {
	if key == k.key && k.armed.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return k.fakeKV.Get(ctx, key)
}

// TestMoveReconciler_LostJournalReadEndsTheStepPass proves a node pass
// whose journal read gets no reply returns under a context with no
// deadline, and the next pass resumes the move to its end.
func TestMoveReconciler_LostJournalReadEndsTheStepPass(t *testing.T) {
	_, kv, tx := newAdmittedMove(t)
	lost := &lostReplyKV{fakeKV: kv, key: MoveKey("acme")}
	cat, err := NewCatalog(lost, tx, newFakeRegistry("dir"), WithCatalogCallTimeout(50*time.Millisecond))
	if err != nil {
		t.Fatalf("NewCatalog: %v", err)
	}
	recorder := &fakeRecorder{}
	cat.SetMoveCutoverRecorder(recorder)
	runner := &scriptedRunner{}
	r := newTestReconciler(t, cat, runner)
	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}

	lost.armed.Store(true)
	done := make(chan error, 1)
	go func() { done <- r.RunLocalSteps(context.Background(), "n1") }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("RunLocalSteps with a lost reply = %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("RunLocalSteps still blocked on a journal read with no reply: the move can never resume")
	}
	lost.armed.Store(false)

	reconcilePasses(t, r, 6)
	// The lost read came after n1's copy ran, before it was recorded, so
	// the resumed pass runs n1's copy again.
	want := []string{"copy/n1", "copy/n1", "copy/n2", "retire/n1", "retire/n2"}
	var got []string
	for _, s := range runner.steps {
		got = append(got, s.Phase+"/"+s.NodeID)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("steps = %v, want %v", got, want)
	}
	if m := storedMove(t, kv, "acme"); m != nil {
		t.Fatalf("journal = %+v, want deleted after the resumed move", m)
	}
}

// TestCatalogCallTimeout_KeepsAnEarlierCallerDeadline proves the bound
// never lengthens a caller's own deadline, and a zero option keeps the
// default.
func TestCatalogCallTimeout_KeepsAnEarlierCallerDeadline(t *testing.T) {
	_, kv, tx := newAdmittedMove(t)
	lost := &lostReplyKV{fakeKV: kv, key: MoveKey("acme")}
	lost.armed.Store(true)
	cat, err := NewCatalog(lost, tx, newFakeRegistry("dir"), WithCatalogCallTimeout(0))
	if err != nil {
		t.Fatalf("NewCatalog: %v", err)
	}
	if cat.callTimeout != DefaultCatalogCallTimeout {
		t.Fatalf("callTimeout = %v, want the default %v", cat.callTimeout, DefaultCatalogCallTimeout)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := cat.kv.Get(ctx, MoveKey("acme")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Get = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("Get took %v, want the caller's 20ms deadline", elapsed)
	}
}
