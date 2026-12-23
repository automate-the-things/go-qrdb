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

package engine

import (
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// mvccHistoryAdapter adapts an mvcc.Store to watch.HistoryReplayer so a watch
// created with a start revision replays historical changes from the store's
// durable revision index before switching to live delivery. It converts the
// store's revision-ordered change log into watch events; because
// service.KeyValue is an alias of kv.KeyValue, the store values need no copy.
type mvccHistoryAdapter struct {
	store *mvcc.Store
}

func newMVCCHistoryAdapter(store *mvcc.Store) *mvccHistoryAdapter {
	return &mvccHistoryAdapter{store: store}
}

// CurrentRevision implements watch.HistoryReplayer with the store's committed
// revision, not its apply counter. The counter names revisions an open apply
// batch has assigned but not committed: a replay bounded by it finds nothing
// at those revisions, and the post-replay progress watermark would still
// claim them, so a cursor resumed from that watermark skips them for good.
func (a *mvccHistoryAdapter) CurrentRevision() int64 { return a.store.CommittedRevision() }

// CompactedRevision implements watch.HistoryReplayer: the floor covering the
// single key key when rangeEnd is nil, otherwise the highest floor
// [key, rangeEnd) overlaps (an empty rangeEnd is unbounded above).
func (a *mvccHistoryAdapter) CompactedRevision(key, rangeEnd []byte) int64 {
	if rangeEnd == nil {
		return a.store.CompactedRevisionForKey(key)
	}
	if len(rangeEnd) == 0 {
		return a.store.CompactedRevisionForRange(key, nil)
	}
	return a.store.CompactedRevisionForRange(key, rangeEnd)
}

// Replay implements watch.HistoryReplayer by streaming the store's revision
// index over [startRev, endRev] and yielding one watch event per matching
// change, in revision order.
func (a *mvccHistoryAdapter) Replay(startRev, endRev int64, keyMatch func([]byte) bool, wantPrev bool, fn func(*watch.Event) bool) error {
	return a.store.ScanChanges(startRev, endRev, keyMatch, func(c mvcc.Change) bool {
		ev := &watch.Event{}
		if c.IsDelete {
			ev.Type = watch.EventDelete
			// A delete event's KV carries only the key and its mod revision,
			// matching the live delete notification shape.
			ev.Kv = &kv.KeyValue{Key: c.Key, ModRevision: c.Revision}
		} else {
			ev.Type = watch.EventPut
			ev.Kv = &kv.KeyValue{
				Key:            c.Key,
				Value:          c.Value,
				CreateRevision: c.CreateRevision,
				ModRevision:    c.Revision,
				Version:        c.Version,
				LeaseID:        c.LeaseID,
			}
		}

		if wantPrev {
			// The previous state is the newest version strictly before this
			// change's revision. A first create (or a revision that has been
			// compacted) leaves PrevKv nil, matching live semantics.
			if prev, err := a.store.GetAtRevision(c.Key, c.Revision-1); err == nil {
				ev.PrevKv = prev
			}
		}

		return fn(ev)
	})
}

// Compile-time assertion that the adapter satisfies the replayer contract.
var _ watch.HistoryReplayer = (*mvccHistoryAdapter)(nil)
