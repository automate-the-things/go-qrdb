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

package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// auditInstanceGroup is a replicated group's audit instance as the state
// machine applies it: every OpVerifiableLog proposal goes through
// statemachine.ApplyVerifiableLog onto one vlog.Chain. committed is what r
// reads; staged is the writer of the current Update call, flushed into
// committed only when the call ends (endUpdate), so two proposals applied in
// one call see each other only through the chain's staged records.
type auditInstanceGroup struct {
	mu        sync.Mutex
	committed *memory.MemoryStorage
	pending   *memory.MemoryStorage
	logs      *vlog.Chain
	// batch keeps an Update call open across proposals when set.
	batch bool
}

func newAuditInstanceGroup(t *testing.T) *auditInstanceGroup {
	t.Helper()
	g := &auditInstanceGroup{committed: memory.NewStorage(), pending: memory.NewStorage(), logs: vlog.NewChain()}
	t.Cleanup(func() { _ = g.committed.Close(); _ = g.pending.Close() })
	return g
}

func (g *auditInstanceGroup) host(t *testing.T) *perFeatureHost {
	on := map[feature.Feature]bool{}
	for _, f := range featuregate.Supported() {
		on[f] = true
	}
	return &perFeatureHost{on: on, mockHost: &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			g.mu.Lock()
			defer g.mu.Unlock()
			if len(cmd) == 0 || cmd[0] != protocol.OpVerifiableLog {
				t.Errorf("group got opcode %v, want OpVerifiableLog", cmd)
				return sm.Result{}, errors.New("not a log command")
			}
			if !g.batch {
				g.logs.BeginUpdate()
			}
			res, err := statemachine.ApplyVerifiableLog(g.logs, g.committed, g.pending, cmd[1:])
			if !g.batch {
				g.endUpdateLocked(t)
			}
			return res, err
		},
	}}
}

// endUpdateLocked commits the pending writes of the Update call.
func (g *auditInstanceGroup) endUpdateLocked(t *testing.T) {
	t.Helper()
	keys, err := g.pending.List(nil)
	if err != nil {
		t.Fatalf("scan pending: %v", err)
	}
	for _, k := range keys {
		v, err := g.pending.Get(k)
		if err != nil {
			t.Fatalf("read pending: %v", err)
		}
		if err := g.committed.Set(k, v); err != nil {
			t.Fatalf("commit: %v", err)
		}
		if err := g.pending.Delete(k); err != nil {
			t.Fatalf("clear pending: %v", err)
		}
	}
}

func (g *auditInstanceGroup) deletedEvents(t *testing.T) []audit.AuditEvent {
	t.Helper()
	g.mu.Lock()
	defer g.mu.Unlock()
	page, err := audit.ChainOn(g.logs).Query(g.committed, "acme", audit.Filter{TenantID: "acme", Action: "tenant_deleted"})
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	return page.Events
}

func tenantDeleted(deletionID string) audit.AuditEvent {
	return audit.AuditEvent{
		Timestamp:  time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC),
		TenantID:   "acme",
		Actor:      "system",
		Resource:   "tenant/acme",
		Action:     "tenant_deleted",
		Outcome:    audit.OutcomeSuccess,
		Attributes: map[string]any{"deletion_id": deletionID},
	}
}

// TestReplicatedLogger_EmitOnce_StalledHolderAppendsNothing proves the
// replicated trail records one tenant_deleted per deletion_id: a claim
// holder that stalled past its lease proposes after the pass that took the
// claim over already appended, and the state machine applies it as a no-op
// -- whether the two proposals commit in separate Update calls or in one.
func TestReplicatedLogger_EmitOnce_StalledHolderAppendsNothing(t *testing.T) {
	var _ audit.OnceEmitter = (*ReplicatedLogger)(nil)
	for _, batch := range []bool{false, true} {
		name := "separate updates"
		if batch {
			name = "one update"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			g := newAuditInstanceGroup(t)
			g.batch = batch
			stalled := NewReplicatedLogger(&fixedShardResolver{host: g.host(t), shardID: 1})
			takeover := NewReplicatedLogger(&fixedShardResolver{host: g.host(t), shardID: 1})

			if got, err := takeover.EmitOnce(ctx, tenantDeleted("del-1"), "deletion_id"); err != nil || !got {
				t.Fatalf("takeover EmitOnce = %v, %v; want appended", got, err)
			}
			if got, err := stalled.EmitOnce(ctx, tenantDeleted("del-1"), "deletion_id"); err != nil || got {
				t.Fatalf("stalled EmitOnce = %v, %v; want already recorded", got, err)
			}
			// Another deletion of the same tenant is its own event.
			if got, err := stalled.EmitOnce(ctx, tenantDeleted("del-2"), "deletion_id"); err != nil || !got {
				t.Fatalf("EmitOnce of a second deletion = %v, %v; want appended", got, err)
			}
			if batch {
				g.mu.Lock()
				g.endUpdateLocked(t)
				g.mu.Unlock()
			}
			evs := g.deletedEvents(t)
			if len(evs) != 2 {
				t.Fatalf("trail holds %d tenant_deleted events, want 2 (one per deletion_id): %+v", len(evs), evs)
			}
			for i, want := range []string{"del-1", "del-2"} {
				if got := evs[i].Attributes["deletion_id"]; got != want {
					t.Fatalf("event %d deletion_id = %v, want %s", i, got, want)
				}
			}
		})
	}
}

// TestReplicatedLogger_EmitOnce_NeedsItsGate proves a group on which
// featuregate.VerifiableLogAuditOnce is not active proposes nothing.
func TestReplicatedLogger_EmitOnce_NeedsItsGate(t *testing.T) {
	g := newAuditInstanceGroup(t)
	host := g.host(t)
	host.on[featuregate.VerifiableLogAuditOnce] = false
	logger := NewReplicatedLogger(&fixedShardResolver{host: host, shardID: 1})
	var inactive *AuditFeatureNotActiveError
	if _, err := logger.EmitOnce(context.Background(), tenantDeleted("del-1"), "deletion_id"); !errors.As(err, &inactive) {
		t.Fatalf("EmitOnce before the gate = %v; want *AuditFeatureNotActiveError", err)
	}
	if evs := g.deletedEvents(t); len(evs) != 0 {
		t.Fatalf("trail holds %d events, want 0", len(evs))
	}
}

// TestReplicatedLogger_EmitOnce_RefusesAnEventWithoutItsKey proves an event
// without a value under the key attribute is never appended.
func TestReplicatedLogger_EmitOnce_RefusesAnEventWithoutItsKey(t *testing.T) {
	g := newAuditInstanceGroup(t)
	logger := NewReplicatedLogger(&fixedShardResolver{host: g.host(t), shardID: 1})
	var missing *audit.MissingOnceKeyError
	if _, err := logger.EmitOnce(context.Background(), tenantDeleted(""), "deletion_id"); !errors.As(err, &missing) {
		t.Fatalf("EmitOnce without a deletion_id = %v; want *audit.MissingOnceKeyError", err)
	}
}
