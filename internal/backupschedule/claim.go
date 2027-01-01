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
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clock"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// claimPrefix is where the claims are kept, one record per claim name.
const claimPrefix = kvstore.ReservedPrefixSystem + "backup_claims/"

const (
	// claimBeatEvery is how often the holder raises the beat of its claim.
	claimBeatEvery = 10 * time.Second

	// claimStandsFor is how long another member must watch one beat stand
	// still, on its own clock, before it replaces the claim. It decides only
	// how soon work goes on after a member stops. Two members that act at once
	// are kept apart by the guard on every record write, not by this time.
	claimStandsFor = 30 * time.Second
)

// claimName names one of the deployment's claims.
type claimName string

const (
	// claimCapture is held for captures, verification and retention.
	claimCapture claimName = "capture"
	// claimRestoreTest is held for a restore test, so that a long one never
	// holds up a capture.
	claimRestoreTest claimName = "restore-test"
)

func (n claimName) key() string { return claimPrefix + string(n) }

// claimRecord is the stored form of a claim.
type claimRecord struct {
	Member string `json:"member"`
	// ID is random and new for every attempt to take the claim, so no two
	// holdings ever store the same bytes.
	ID string `json:"id"`
	// Beat only rises while one holding lasts.
	Beat uint64 `json:"beat"`
}

// claimer takes one claim for one member. It remembers what it saw at the last
// call, so one goroutine uses one claimer for as long as the member runs.
type claimer struct {
	kv     guardedStore
	clk    clock.Clock
	name   claimName
	member string

	// seen is the claim of another holder as last read, and since is when this
	// member's own clock had first read those bytes.
	seen  []byte
	since time.Time

	// offered is what the last attempt wrote. An attempt whose outcome was
	// unknown and that did land is recognised by it.
	offered     []byte
	offeredRec  claimRecord
	offeredFrom string
}

// take makes one attempt at the claim. It returns nil and no error while
// another member holds it.
func (c *claimer) take(ctx context.Context) (*claim, error) {
	key := c.name.key()
	// Read before the store is asked, so that the time between two reads is
	// never taken for longer than the beat was watched.
	asked := c.clk.Now()
	current, err := c.kv.Get(ctx, key)
	if err != nil {
		return nil, &storeError{op: "read claim", key: key, err: err}
	}

	switch {
	case current == nil:
		return c.offer(ctx, nil, func(value []byte) (bool, error) {
			return c.kv.PutIfAbsent(ctx, key, value)
		})
	case c.offered != nil && bytes.Equal(current, c.offered):
		return c.hold(), nil
	case !bytes.Equal(current, c.seen):
		c.seen, c.since = current, c.clk.Now()
		return nil, nil
	case asked.Sub(c.since) < claimStandsFor:
		return nil, nil
	default:
		return c.offer(ctx, current, func(value []byte) (bool, error) {
			return c.kv.CompareAndSwap(ctx, key, current, value)
		})
	}
}

// offer writes a new claim of this member with write. replaces is the claim it
// takes over, or nil.
func (c *claimer) offer(ctx context.Context, replaces []byte, write func(value []byte) (bool, error)) (*claim, error) {
	rec := claimRecord{Member: c.member, ID: rand.Text(), Beat: 1}
	value, err := json.Marshal(rec)
	if err != nil {
		return nil, &storeError{op: "encode claim", key: c.name.key(), err: err}
	}
	c.offered, c.offeredRec, c.offeredFrom = value, rec, ""
	if replaces != nil {
		c.offeredFrom = decodeClaim(replaces).Member
	}

	applied, err := write(value)
	if err != nil {
		return nil, &storeError{op: "take claim", key: c.name.key(), err: err}
	}
	if !applied {
		return nil, nil
	}
	return c.hold(), nil
}

// hold returns the claim last offered, which the store holds.
func (c *claimer) hold() *claim {
	held := &claim{
		kv: c.kv, clk: c.clk, name: c.name,
		tookOverFrom: c.offeredFrom, rec: c.offeredRec, stored: c.offered,
	}
	c.seen, c.since = nil, time.Time{}
	c.offered, c.offeredRec, c.offeredFrom = nil, claimRecord{}, ""
	return held
}

// decodeClaim reads a stored claim. A value that is no claim has no member and
// no ID, so it is nobody's; it is replaced like any claim whose beat stands.
func decodeClaim(value []byte) claimRecord {
	var rec claimRecord
	if err := json.Unmarshal(value, &rec); err != nil {
		return claimRecord{}
	}
	return rec
}

// claim is a claim this member took. Its beats and the record writes made
// under it are ordered by one mutex, so a write never carries a beat that a
// beat of this same member is replacing.
type claim struct {
	kv   guardedStore
	clk  clock.Clock
	name claimName

	// tookOverFrom is the member whose claim was replaced, or empty.
	tookOverFrom string

	mu sync.Mutex
	// rec and stored are the claim as this member last knew it in the store.
	rec    claimRecord
	stored []byte
	// over is set once the claim is lost or released. It never goes back.
	over bool
}

// beat raises the beat once. It returns a *claimLostError when the claim is
// another member's by now.
func (c *claim) beat(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.over {
		return &claimLostError{claim: c.name}
	}

	next := c.rec
	next.Beat++
	value, err := json.Marshal(next)
	if err != nil {
		return &storeError{op: "encode claim", key: c.name.key(), err: err}
	}
	applied, err := c.kv.CompareAndSwap(ctx, c.name.key(), c.stored, value)
	if err != nil {
		// Whether the beat was raised is unknown. The next beat or write
		// that does not apply finds out.
		return &storeError{op: "raise the beat of claim", key: c.name.key(), err: err}
	}
	if applied {
		c.rec, c.stored = next, value
		return nil
	}
	return c.settle(ctx)
}

// write applies writes only while this member holds the claim: the claim
// itself is a guard of the batch. It returns a *claimLostError, and changes
// nothing, when the claim is another member's by now.
func (c *claim) write(ctx context.Context, writes []kvstore.KV) error {
	applied, err := c.writeIf(ctx, nil, writes)
	if err != nil {
		return err
	}
	if !applied {
		return c.refused()
	}
	return nil
}

// writeIf is write with more guards beside the claim. It returns false and no
// error, and changes nothing, when this member still holds the claim and one of
// guards does not hold.
func (c *claim) writeIf(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.over {
		return false, &claimLostError{claim: c.name}
	}
	for {
		all := append([]kvstore.Guard{{Key: c.name.key(), Value: c.stored}}, guards...)
		applied, err := c.kv.PutAllIfAllUnchanged(ctx, all, writes)
		if err != nil {
			return false, &storeError{op: "write under claim", key: c.name.key(), err: err}
		}
		if applied {
			return true, nil
		}
		// Each round needs a higher beat than the one before, and only an
		// earlier beat of this claim, whose outcome was unknown, can give one.
		raised, err := c.reread(ctx)
		if err != nil || !raised {
			return false, err
		}
	}
}

// release gives the claim up, so that the next member does not wait for it. No
// beat and no write goes through afterwards. A caller that stops passes a
// context that is still live; after an error it may call release again.
func (c *claim) release(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.over = true
	for {
		applied, err := c.kv.CompareAndDelete(ctx, c.name.key(), c.stored)
		if err != nil {
			return &storeError{op: "release claim", key: c.name.key(), err: err}
		}
		if applied {
			return nil
		}
		err = c.settle(ctx)
		var lost *claimLostError
		if errors.As(err, &lost) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// settle reads the claim back after a compare on it alone failed, with the
// mutex held. It returns nil when an earlier beat of unknown outcome explains
// the failure; see reread.
func (c *claim) settle(ctx context.Context) error {
	raised, err := c.reread(ctx)
	if err == nil && !raised {
		return c.refused()
	}
	return err
}

// refused reports a compare on the claim that failed although the claim stands
// as this member knows it.
func (c *claim) refused() error {
	return &storeError{op: "compare claim", key: c.name.key(), err: kvstore.ErrNotApplied}
}

// reread reads the claim back, with the mutex held. It returns true when the
// claim is still this holding's with a higher beat, which an earlier beat of
// unknown outcome wrote, and takes that beat over; and false when the claim
// stands unchanged. Any other claim means this one is lost.
func (c *claim) reread(ctx context.Context) (raised bool, err error) {
	current, err := c.kv.Get(ctx, c.name.key())
	if err != nil {
		return false, &storeError{op: "read claim", key: c.name.key(), err: err}
	}
	rec := decodeClaim(current)
	switch {
	case rec.ID != c.rec.ID || rec.Beat < c.rec.Beat:
		c.over = true
		return false, &claimLostError{claim: c.name, holder: rec.Member}
	case rec.Beat == c.rec.Beat:
		return false, nil
	default:
		c.rec, c.stored = rec, current
		return true, nil
	}
}

// keep raises the beat every claimBeatEvery. The context it returns ends when
// ctx does and when the claim is lost, with the *claimLostError as its cause,
// so work done under it stops. A beat that failed for another reason goes to
// report and is tried again at the next one. stop ends the beats and waits for
// the last one; it leaves the claim held.
func (c *claim) keep(ctx context.Context, report func(error)) (held context.Context, stop func()) {
	held, cancel := context.WithCancelCause(ctx)
	ticker := c.clk.NewTicker(claimBeatEvery)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer ticker.Stop()
		for {
			select {
			case <-held.Done():
				return
			case <-ticker.C():
			}
			err := c.beatWithin(held, claimBeatEvery)
			var lost *claimLostError
			switch {
			case err == nil:
			case errors.As(err, &lost):
				cancel(err)
				return
			case held.Err() == nil:
				report(err)
			}
		}
	}()
	return held, func() {
		cancel(nil)
		<-done
	}
}

// beatWithin raises the beat and gives up after limit, so that a store that
// does not answer holds up the record writes no longer than that.
func (c *claim) beatWithin(ctx context.Context, limit time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	return c.beat(ctx)
}
