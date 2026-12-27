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

package tenant

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// ledgerStores are the metadata stores a deletion record lives on: the
// standalone KV store and the raft service's seal backend.
func ledgerStores() map[string]func() undoStore {
	return map[string]func() undoStore{
		"standalone": func() undoStore { return kvstore.NewMemoryKVStore() },
		"raft":       func() undoStore { return seal.NewMemoryBackend() },
	}
}

// gateSink is a trail whose first Emit blocks, after signalling entered,
// until release is closed.
type gateSink struct {
	*trailSink
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (g *gateSink) Emit(ctx context.Context, ev audit.AuditEvent) error {
	g.once.Do(func() {
		close(g.entered)
		<-g.release
	})
	return g.trailSink.Emit(ctx, ev)
}

// faultSink is a trail whose Emit fails while fail is set.
type faultSink struct {
	*trailSink
	mu   sync.Mutex
	fail bool
}

func (f *faultSink) setFail(v bool) {
	f.mu.Lock()
	f.fail = v
	f.mu.Unlock()
}

func (f *faultSink) Emit(ctx context.Context, ev audit.AuditEvent) error {
	f.mu.Lock()
	fail := f.fail
	f.mu.Unlock()
	if fail {
		return errAuditFault
	}
	return f.trailSink.Emit(ctx, ev)
}

// TestAuditDeleted_TwoNodesOneSharedStoreAuditOnce drives two nodes, each
// with its own auditor, over one shared metadata store and one shared
// trail. The first node's append is held open while the second delivers
// the same deletion: the second finds the trail claimed and appends
// nothing, and exactly one tenant_deleted results (go-qrdb#1783).
func TestAuditDeleted_TwoNodesOneSharedStoreAuditOnce(t *testing.T) {
	for mode, mk := range ledgerStores() {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			store := mk()
			seedDeletion(t, store, "acme", "d-1")
			sink := &gateSink{trailSink: &trailSink{}, entered: make(chan struct{}), release: make(chan struct{})}
			nodeA := &teardownSeams{deleteAuditor: NewTeardownAuditor(sink)}
			nodeB := &teardownSeams{deleteAuditor: NewTeardownAuditor(sink)}

			errA := make(chan error, 1)
			go func() { errA <- nodeA.auditDeleted(ctx, store, "acme") }()
			<-sink.entered

			if err := nodeB.auditDeleted(ctx, store, "acme"); !errors.Is(err, ErrTenantDeletedAuditPending) {
				t.Fatalf("node B auditDeleted while A delivers = %v, want ErrTenantDeletedAuditPending", err)
			}
			if rec := readRecord(t, store, "acme"); rec.Audited {
				t.Fatal("node B marked the deletion audited while A still held the trail")
			}
			close(sink.release)
			if err := <-errA; err != nil {
				t.Fatalf("node A auditDeleted: %v", err)
			}
			if err := nodeB.auditDeleted(ctx, store, "acme"); err != nil {
				t.Fatalf("node B re-issued: %v", err)
			}
			if got := sink.deleted(); len(got) != 1 {
				t.Fatalf("tenant_deleted events = %d (%+v), want exactly one", len(got), got)
			}
			if rec := readRecord(t, store, "acme"); !rec.Audited {
				t.Fatalf("record = %+v, want audited once the trail holds the event", rec)
			}
		})
	}
}

// TestAuditDeleted_ReplicatedFailureIsRetriedAlone proves a local trail's
// success does not mask a replicated trail's failure behind the production
// aggregate: the record stays unaudited, the retry delivers to the
// replicated trail alone, and only then is the record audited.
func TestAuditDeleted_ReplicatedFailureIsRetriedAlone(t *testing.T) {
	for mode, mk := range ledgerStores() {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			store := mk()
			seedDeletion(t, store, "acme", "d-1")
			local := &trailSink{}
			replicated := &faultSink{trailSink: &trailSink{}, fail: true}
			sink := audit.NewAggregateLogger(audit.NewAggregateLogger(local, audit.NewSlogSink()), replicated)
			seams := &teardownSeams{deleteAuditor: NewTeardownAuditor(sink)}

			err := seams.auditDeleted(ctx, store, "acme")
			var auditErr *TenantDeletedAuditError
			if !errors.As(err, &auditErr) || !errors.Is(err, errAuditFault) {
				t.Fatalf("auditDeleted with the replicated trail failing = %v, want a TenantDeletedAuditError", err)
			}
			if rec := readRecord(t, store, "acme"); rec.Audited {
				t.Fatal("record audited although the replicated trail lacks the event")
			}
			if n, r := len(local.deleted()), len(replicated.deleted()); n != 1 || r != 0 {
				t.Fatalf("after the failure local=%d replicated=%d, want 1 and 0", n, r)
			}

			replicated.setFail(false)
			if err := seams.auditDeleted(ctx, store, "acme"); err != nil {
				t.Fatalf("retry: %v", err)
			}
			if n, r := len(local.deleted()), len(replicated.deleted()); n != 1 || r != 1 {
				t.Fatalf("after the retry local=%d replicated=%d, want one each", n, r)
			}
			if rec := readRecord(t, store, "acme"); !rec.Audited {
				t.Fatalf("record = %+v, want audited once both trails hold the event", rec)
			}
		})
	}
}

// namedSink is a trail with a stable destination id.
type namedSink struct {
	audit.AuditLogger
	id string
}

func (n *namedSink) DestinationID() string { return n.id }

// TestAuditDeleted_RetryDeliversToRecordedDestinationsByID proves delivery
// is keyed by stable destination id, not by position in the sink list: the
// first pass records its four destinations, the local three take the event
// and the replicated one fails; a retry whose sink lists only slog and
// replicated, in other positions, delivers to replicated alone, and the
// record is audited only once replicated holds the event. A retry missing
// a recorded destination is refused, not audited (go-qrdb#1783).
func TestAuditDeleted_RetryDeliversToRecordedDestinationsByID(t *testing.T) {
	for mode, mk := range ledgerStores() {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			store := mk()
			seedDeletion(t, store, "acme", "d-1")
			file := &trailSink{}
			ring := &trailSink{}
			replicated := &faultSink{trailSink: &trailSink{}, fail: true}
			first := audit.NewAggregateLogger(
				&namedSink{AuditLogger: file, id: "file:/var/audit.log"},
				&namedSink{AuditLogger: ring, id: "ring"},
				audit.NewSlogSink(),
				&namedSink{AuditLogger: replicated, id: "replicated"},
			)
			err := (&teardownSeams{deleteAuditor: NewTeardownAuditor(first)}).auditDeleted(ctx, store, "acme")
			if !errors.Is(err, errAuditFault) {
				t.Fatalf("first pass with replicated failing = %v, want the fault", err)
			}
			rec := readRecord(t, store, "acme")
			if rec.Audited || len(rec.Destinations) != 4 {
				t.Fatalf("record after the first pass = %+v, want unaudited with 4 recorded destinations", rec)
			}

			// A node whose sink lacks the replicated trail cannot finish.
			onlySlog := &teardownSeams{deleteAuditor: NewTeardownAuditor(audit.NewSlogSink())}
			if err := onlySlog.auditDeleted(ctx, store, "acme"); !errors.Is(err, ErrAuditTrailNotConfigured) {
				t.Fatalf("retry without the recorded replicated trail = %v, want ErrAuditTrailNotConfigured", err)
			}
			if readRecord(t, store, "acme").Audited {
				t.Fatal("record audited although a recorded destination lacks the event")
			}

			retry := &teardownSeams{deleteAuditor: NewTeardownAuditor(audit.NewAggregateLogger(
				audit.NewSlogSink(),
				&namedSink{AuditLogger: replicated, id: "replicated"},
			))}
			if err := retry.auditDeleted(ctx, store, "acme"); !errors.Is(err, errAuditFault) {
				t.Fatalf("retry with replicated still failing = %v, want the fault", err)
			}
			if readRecord(t, store, "acme").Audited {
				t.Fatal("record audited before replicated holds the event")
			}
			replicated.setFail(false)
			if err := retry.auditDeleted(ctx, store, "acme"); err != nil {
				t.Fatalf("retry: %v", err)
			}
			if f, r, x := len(file.deleted()), len(ring.deleted()), len(replicated.deleted()); f != 1 || r != 1 || x != 1 {
				t.Fatalf("events file=%d ring=%d replicated=%d, want one each", f, r, x)
			}
			if !readRecord(t, store, "acme").Audited {
				t.Fatal("record not audited once every recorded destination holds the event")
			}
		})
	}
}

// TestAuditDeleted_AbandonedClaimIsTakenOver proves a live claim keeps a
// pass off the trail, and a claim older than the lease, left by a pass
// that crashed, is taken over by the re-issued delete.
func TestAuditDeleted_AbandonedClaimIsTakenOver(t *testing.T) {
	for mode, mk := range ledgerStores() {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			store := mk()
			seedDeletion(t, store, "acme", "d-1")
			sink := &trailSink{}
			seams := &teardownSeams{deleteAuditor: NewTeardownAuditor(sink)}

			rewriteRecord(t, store, "acme", func(rec *DeletionRecord) {
				rec.Trails = map[string]TrailDelivery{audit.DestinationID(sink): {Claim: "other-pass", ClaimedAt: time.Now().UTC()}}
			})
			err := seams.auditDeleted(ctx, store, "acme")
			var pending *TenantDeletedAuditPendingError
			if !errors.As(err, &pending) || !errors.Is(err, ErrTenantDeletedAuditPending) || pending.TenantID != "acme" || len(pending.Trails) != 1 {
				t.Fatalf("auditDeleted against a live claim = %v, want a retryable TenantDeletedAuditPendingError naming the trail", err)
			}
			if got := sink.deleted(); len(got) != 0 {
				t.Fatalf("tenant_deleted appended under another pass's live claim: %+v", got)
			}
			if rec := readRecord(t, store, "acme"); rec.Audited {
				t.Fatal("record audited while another pass held the trail")
			}

			rewriteRecord(t, store, "acme", func(rec *DeletionRecord) {
				rec.Trails = map[string]TrailDelivery{audit.DestinationID(sink): {Claim: "crashed-pass", ClaimedAt: time.Now().Add(-2 * trailClaimLease).UTC()}}
			})
			if err := seams.auditDeleted(ctx, store, "acme"); err != nil {
				t.Fatalf("auditDeleted over an abandoned claim: %v", err)
			}
			if got := sink.deleted(); len(got) != 1 {
				t.Fatalf("tenant_deleted events = %d, want one after the takeover", len(got))
			}
			if rec := readRecord(t, store, "acme"); !rec.Audited {
				t.Fatalf("record = %+v, want audited", rec)
			}
		})
	}
}

// TestAuditDeleted_CrashedClaimantRetryIsPending proves a delete re-issued
// while a crashed pass's claim is live is not reported done: it returns the
// retryable pending error, and the retry after the lease delivers the event
// and marks the record audited (go-qrdb#1783).
func TestAuditDeleted_CrashedClaimantRetryIsPending(t *testing.T) {
	for mode, mk := range ledgerStores() {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			store := mk()
			seedDeletion(t, store, "acme", "d-1")
			sink := &trailSink{}
			seams := &teardownSeams{deleteAuditor: NewTeardownAuditor(sink)}

			// The crashed pass claims every trail and never appends.
			crashed, err := newTombstoneLedger(store, "acme")
			if err != nil {
				t.Fatalf("ledger: %v", err)
			}
			if _, err := NewTeardownAuditor(&trailSink{}).AuditTenantDeleted(ctx, TenantDeletion{TenantID: "acme", DeletionID: "d-1"}, &claimOnlyLedger{tombstoneLedger: crashed}); err != nil {
				t.Fatalf("crashed pass claim: %v", err)
			}

			err = seams.auditDeleted(ctx, store, "acme")
			if !errors.Is(err, ErrTenantDeletedAuditPending) {
				t.Fatalf("retry within the lease = %v, want ErrTenantDeletedAuditPending", err)
			}
			if got := sink.deleted(); len(got) != 0 {
				t.Fatalf("tenant_deleted appended under the crashed pass's claim: %+v", got)
			}
			if rec := readRecord(t, store, "acme"); rec.Audited {
				t.Fatal("record audited while the crashed pass held a trail")
			}

			rewriteRecord(t, store, "acme", func(rec *DeletionRecord) {
				for id, d := range rec.Trails {
					d.ClaimedAt = d.ClaimedAt.Add(-2 * trailClaimLease)
					rec.Trails[id] = d
				}
			})
			if err := seams.auditDeleted(ctx, store, "acme"); err != nil {
				t.Fatalf("retry after the lease: %v", err)
			}
			if got := sink.deleted(); len(got) != 1 {
				t.Fatalf("tenant_deleted events = %d, want one after the lease", len(got))
			}
			if rec := readRecord(t, store, "acme"); !rec.Audited {
				t.Fatalf("record = %+v, want audited", rec)
			}
		})
	}
}

// onceGateSink is a trail that dedupes by attribute under its own lock, as
// audit.RingBuffer and audit.ChainFileLogger do, and whose first EmitOnce
// stalls (closing entered) until release is closed -- a claim holder held
// up past its lease before it reaches the trail.
type onceGateSink struct {
	*trailSink
	entered chan struct{}
	release chan struct{}
	gated   atomic.Bool
}

func (g *onceGateSink) EmitOnce(_ context.Context, ev audit.AuditEvent, attr string) (bool, error) {
	// Only the first caller stalls; a sync.Once would stall the takeover
	// pass behind it too.
	if g.gated.CompareAndSwap(false, true) {
		close(g.entered)
		<-g.release
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, have := range g.events {
		if have.Action == ev.Action && have.TenantID == ev.TenantID && have.Attributes[attr] == ev.Attributes[attr] {
			return false, nil
		}
	}
	g.events = append(g.events, ev)
	return true, nil
}

// fenceHookLedger runs before ahead of each FenceTrail: the moment between
// a pass's claim and its append in which another pass can take the claim.
type fenceHookLedger struct {
	*tombstoneLedger
	before func()
}

func (l *fenceHookLedger) FenceTrail(ctx context.Context, trail string) (TrailClaim, error) {
	l.before()
	return l.tombstoneLedger.FenceTrail(ctx, trail)
}

// ageClaims moves every live claim on the record past its lease.
func ageClaims(t *testing.T, store undoStore, tenantID string) {
	t.Helper()
	rewriteRecord(t, store, tenantID, func(rec *DeletionRecord) {
		for id, d := range rec.Trails {
			d.ClaimedAt = d.ClaimedAt.Add(-2 * trailClaimLease)
			rec.Trails[id] = d
		}
	})
}

// A claim holder stalled past its lease inside the append, on a trail that
// dedupes by deletion_id, cannot add a second tenant_deleted after another
// pass took the claim over and delivered (go-qrdb#1783).
func TestAuditDeleted_TakeoverDuringStalledEmitLeavesOneEvent(t *testing.T) {
	for mode, mk := range ledgerStores() {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			store := mk()
			seedDeletion(t, store, "acme", "d-1")
			sink := &onceGateSink{trailSink: &trailSink{}, entered: make(chan struct{}), release: make(chan struct{})}
			auditor := NewTeardownAuditor(sink)

			stalled, err := newTombstoneLedger(store, "acme")
			if err != nil {
				t.Fatalf("ledger: %v", err)
			}
			done := make(chan error, 1)
			go func() {
				_, err := auditor.AuditTenantDeleted(ctx, TenantDeletion{TenantID: "acme", DeletionID: "d-1"}, stalled)
				done <- err
			}()
			<-sink.entered

			ageClaims(t, store, "acme")
			seams := &teardownSeams{deleteAuditor: auditor}
			if err := seams.auditDeleted(ctx, store, "acme"); err != nil {
				t.Fatalf("takeover pass: %v", err)
			}
			close(sink.release)
			if err := <-done; err != nil && !errors.Is(err, ErrTenantDeletedAuditPending) {
				t.Fatalf("stalled pass = %v", err)
			}

			if got := sink.deleted(); len(got) != 1 {
				t.Fatalf("tenant_deleted events = %d, want exactly one: %+v", len(got), got)
			}
			if rec := readRecord(t, store, "acme"); !rec.Audited {
				t.Fatalf("record = %+v, want audited", rec)
			}
		})
	}
}

// On a trail that cannot dedupe, a pass whose claim was taken over between
// its claim and its append is fenced by the ledger and appends nothing; the
// trail stays pending for the new holder.
func TestAuditDeleted_LostClaimIsFencedBeforeEmit(t *testing.T) {
	for mode, mk := range ledgerStores() {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			store := mk()
			seedDeletion(t, store, "acme", "d-1")
			sink := &trailSink{}
			auditor := NewTeardownAuditor(sink)

			taker, err := newTombstoneLedger(store, "acme")
			if err != nil {
				t.Fatalf("ledger: %v", err)
			}
			first, err := newTombstoneLedger(store, "acme")
			if err != nil {
				t.Fatalf("ledger: %v", err)
			}
			fenced := &fenceHookLedger{tombstoneLedger: first, before: func() {
				ageClaims(t, store, "acme")
				if _, err := auditor.AuditTenantDeleted(ctx, TenantDeletion{TenantID: "acme", DeletionID: "d-1"}, &claimOnlyLedger{tombstoneLedger: taker}); err != nil {
					t.Errorf("takeover claim: %v", err)
				}
			}}
			pending, err := auditor.AuditTenantDeleted(ctx, TenantDeletion{TenantID: "acme", DeletionID: "d-1"}, fenced)
			if err != nil {
				t.Fatalf("fenced pass: %v", err)
			}
			if len(pending) != 1 {
				t.Fatalf("pending = %v, want the taken-over trail", pending)
			}
			if got := sink.deleted(); len(got) != 0 {
				t.Fatalf("fenced pass appended after losing its claim: %+v", got)
			}

			ageClaims(t, store, "acme")
			seams := &teardownSeams{deleteAuditor: auditor}
			if err := seams.auditDeleted(ctx, store, "acme"); err != nil {
				t.Fatalf("retry after the lease: %v", err)
			}
			if got := sink.deleted(); len(got) != 1 {
				t.Fatalf("tenant_deleted events = %d, want one", len(got))
			}
		})
	}
}

// claimOnlyLedger is a pass that crashes right after its claim: it claims
// a trail and answers busy, so the auditor never appends nor marks it.
type claimOnlyLedger struct {
	*tombstoneLedger
}

func (c *claimOnlyLedger) ClaimTrail(ctx context.Context, trail string) (TrailClaim, error) {
	if _, err := c.tombstoneLedger.ClaimTrail(ctx, trail); err != nil {
		return 0, err
	}
	return TrailBusy, nil
}

// TestAuditDeleted_RefusesStoreWithoutCAS proves the delivery ledger and
// the audited mark refuse a store without compare-and-swap.
func TestAuditDeleted_RefusesStoreWithoutCAS(t *testing.T) {
	for mode, mk := range ledgerStores() {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			inner := mk()
			seedDeletion(t, inner, "acme", "d-1")
			sink := &trailSink{}
			seams := &teardownSeams{deleteAuditor: NewTeardownAuditor(sink)}
			if err := seams.auditDeleted(ctx, bareUndoStore{inner: inner}, "acme"); !errors.Is(err, ErrTombstoneStoreNotAtomic) {
				t.Fatalf("auditDeleted on a store without CAS = %v, want ErrTombstoneStoreNotAtomic", err)
			}
			if got := sink.deleted(); len(got) != 0 {
				t.Fatalf("tenant_deleted appended through a store without CAS: %+v", got)
			}
			if err := markAudited(ctx, bareUndoStore{inner: inner}, "acme"); !errors.Is(err, ErrTombstoneStoreNotAtomic) {
				t.Fatalf("markAudited on a store without CAS = %v, want ErrTombstoneStoreNotAtomic", err)
			}
		})
	}
}

// TestDeleteTenant_ReplicatedTrailFailureRetried drives the partial
// failure through DeleteTenant in both service modes: the delete reports
// the audit failure, the re-issued delete delivers to the replicated trail
// alone, and a later re-issue appends nothing.
func TestDeleteTenant_ReplicatedTrailFailureRetried(t *testing.T) {
	for mode, build := range identityTeardownModes(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := adminCtx()
			f := newTeardownFixture(t, ctx, build(t), false, true)
			local := &trailSink{}
			replicated := &faultSink{trailSink: &trailSink{}, fail: true}
			f.svc.SetTeardownAuditor(NewTeardownAuditor(
				audit.NewAggregateLogger(audit.NewAggregateLogger(local, audit.NewSlogSink()), replicated)))

			if err := f.svc.DeleteTenant(ctx, "acme"); !errors.Is(err, errAuditFault) {
				t.Fatalf("DeleteTenant with the replicated trail failing = %v, want the audit fault", err)
			}
			replicated.setFail(false)
			_ = f.svc.DeleteTenant(ctx, "acme")
			_ = f.svc.DeleteTenant(ctx, "acme")
			if n, r := len(local.deleted()), len(replicated.deleted()); n != 1 || r != 1 {
				t.Fatalf("tenant_deleted local=%d replicated=%d, want one each", n, r)
			}
		})
	}
}
