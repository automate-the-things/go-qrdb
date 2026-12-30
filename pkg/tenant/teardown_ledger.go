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
	"encoding/json"
	"time"
)

// TrailClaim is the answer to a claim on one trail's delivery.
type TrailClaim int

const (
	// TrailClaimed: this pass holds the trail's claim and delivers to it.
	TrailClaimed TrailClaim = iota
	// TrailHeld: the trail already holds the event, or the deletion is
	// audited; nothing is appended.
	TrailHeld
	// TrailBusy: another pass holds a live claim and is delivering.
	TrailBusy
)

// TrailLedger is a deletion's durable per-trail delivery state. A pass
// appends tenant_deleted to a trail only between a ClaimTrail answering
// TrailClaimed and its TrailDelivered, and releases the claim when the
// append fails so a retry delivers to that trail.
type TrailLedger interface {
	// RecordDestinations records ids as the deletion's destination set when
	// none is recorded yet, and returns the recorded set. It returns nil
	// when the deletion is gone or already audited.
	RecordDestinations(ctx context.Context, ids []string) ([]string, error)
	ClaimTrail(ctx context.Context, trail string) (TrailClaim, error)
	TrailDelivered(ctx context.Context, trail string) error
	ReleaseTrail(ctx context.Context, trail string) error
	// FenceTrail re-checks, right before an append, that this pass still
	// holds trail's claim and refreshes its lease: TrailClaimed when it
	// does, TrailHeld when the trail is delivered or the record audited,
	// TrailBusy when another pass has taken the claim over.
	FenceTrail(ctx context.Context, trail string) (TrailClaim, error)
}

// trailClaimLease is how long a claim keeps other passes off a trail. A
// claim older than this is abandoned by a pass that crashed between its
// claim and its mark, and is taken over by the re-issued delete, which
// checks the trail for the event before it appends.
const trailClaimLease = 2 * time.Minute

// tombstoneLedger is the TrailLedger kept on the deletion record of the
// tenant's tombstone. Every change is a compare-and-swap of the tombstone,
// so a claim is atomic with respect to every other pass, on any node,
// that shares the metadata store.
type tombstoneLedger struct {
	store    undoStore
	cas      compareAndSwapper
	tenantID string
	token    string
	now      func() time.Time
}

// newTombstoneLedger returns the ledger of tenantID's deletion. A store
// without compare-and-swap is refused with ErrTombstoneStoreNotAtomic.
func newTombstoneLedger(store undoStore, tenantID string) (*tombstoneLedger, error) {
	cas, ok := store.(compareAndSwapper)
	if !ok {
		return nil, ErrTombstoneStoreNotAtomic
	}
	token, err := newDeletionID()
	if err != nil {
		return nil, err
	}
	return &tombstoneLedger{store: store, cas: cas, tenantID: tenantID, token: token, now: time.Now}, nil
}

// update applies fn to the live deletion record, nil when the tombstone
// carries none, and swaps the result in when fn reports a change.
func (l *tombstoneLedger) update(ctx context.Context, op string, fn func(rec *DeletionRecord) bool) error {
	key := tombstoneKey(l.tenantID)
	for attempt := 0; attempt < maxTeardownFenceAttempts; attempt++ {
		data, err := l.store.Get(ctx, key)
		if err != nil && !isAbsent(err) {
			return &StoreError{Op: "tombstone-get", Err: err}
		}
		var ts Tombstone
		if err != nil || data == nil || json.Unmarshal(data, &ts) != nil || ts.Undone() {
			ts.Deletion = nil
		}
		if !fn(ts.Deletion) {
			return nil
		}
		next, err := json.Marshal(&ts)
		if err != nil {
			return &StoreError{Op: "marshal-tombstone", Err: err}
		}
		swapped, err := l.cas.CompareAndSwap(ctx, key, data, next)
		if err != nil {
			return &StoreError{Op: op, Err: err}
		}
		if swapped {
			return nil
		}
	}
	return &StoreError{Op: op, Err: errTombstoneContended}
}

func (l *tombstoneLedger) RecordDestinations(ctx context.Context, ids []string) ([]string, error) {
	var recorded []string
	err := l.update(ctx, "tombstone-destinations", func(rec *DeletionRecord) bool {
		if rec == nil || rec.Audited {
			recorded = nil
			return false
		}
		if len(rec.Destinations) > 0 {
			recorded = rec.Destinations
			return false
		}
		rec.Destinations = append([]string(nil), ids...)
		recorded = rec.Destinations
		return true
	})
	if err != nil {
		return nil, err
	}
	return recorded, nil
}

func (l *tombstoneLedger) ClaimTrail(ctx context.Context, trail string) (TrailClaim, error) {
	var claim TrailClaim
	err := l.update(ctx, "tombstone-trail-claim", func(rec *DeletionRecord) bool {
		if rec == nil || rec.Audited {
			claim = TrailHeld
			return false
		}
		d := rec.Trails[trail]
		now := l.now()
		switch {
		case d.Delivered:
			claim = TrailHeld
			return false
		case d.Claim == l.token:
			claim = TrailClaimed
			return false
		case d.Claim != "" && now.Sub(d.ClaimedAt) < trailClaimLease:
			claim = TrailBusy
			return false
		}
		if rec.Trails == nil {
			rec.Trails = map[string]TrailDelivery{}
		}
		rec.Trails[trail] = TrailDelivery{Claim: l.token, ClaimedAt: now.UTC()}
		claim = TrailClaimed
		return true
	})
	if err != nil {
		return 0, err
	}
	return claim, nil
}

func (l *tombstoneLedger) TrailDelivered(ctx context.Context, trail string) error {
	return l.update(ctx, "tombstone-trail-delivered", func(rec *DeletionRecord) bool {
		if rec == nil || rec.Trails[trail].Delivered {
			return false
		}
		if rec.Trails == nil {
			rec.Trails = map[string]TrailDelivery{}
		}
		rec.Trails[trail] = TrailDelivery{Delivered: true}
		return true
	})
}

func (l *tombstoneLedger) ReleaseTrail(ctx context.Context, trail string) error {
	return l.update(ctx, "tombstone-trail-release", func(rec *DeletionRecord) bool {
		if rec == nil {
			return false
		}
		d, ok := rec.Trails[trail]
		if !ok || d.Delivered || d.Claim != l.token {
			return false
		}
		delete(rec.Trails, trail)
		return true
	})
}

// FenceTrail is a CAS on the deletion record: the claim is still this
// ledger's token, so the lease is refreshed and the append may run, or it
// is not, and the caller must not append.
func (l *tombstoneLedger) FenceTrail(ctx context.Context, trail string) (TrailClaim, error) {
	var claim TrailClaim
	err := l.update(ctx, "tombstone-trail-fence", func(rec *DeletionRecord) bool {
		if rec == nil || rec.Audited {
			claim = TrailHeld
			return false
		}
		d := rec.Trails[trail]
		switch {
		case d.Delivered:
			claim = TrailHeld
			return false
		case d.Claim != l.token:
			claim = TrailBusy
			return false
		}
		d.ClaimedAt = l.now().UTC()
		rec.Trails[trail] = d
		claim = TrailClaimed
		return true
	})
	if err != nil {
		return 0, err
	}
	return claim, nil
}
