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

// Package watch implements real-time change notifications for the MVCC
// key-value store. It provides a high-performance pub/sub mechanism for
// key change events with minimal overhead on the write path.
//
// Key features:
//   - Sharded watch registry for low lock contention (256 shards)
//   - Support for exact key and prefix watches
//   - Zero-cost overhead when no watches are active (atomic check)
//   - Async event delivery via buffered channels
//   - Revision-ordered event delivery guaranteed by state machine integration
//
// Performance characteristics:
//   - No watches: single atomic load (~1-2ns)
//   - Active watches: O(1) hash lookup + channel send (~150-300ns)
//   - Memory: ~200 bytes per watcher
package watch

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
)

// shardCount is the number of shards in the watch registry. Must be a
// power of two for efficient modular arithmetic.
const shardCount = 256

// Hub coordinates all active watchers and dispatches events from the
// state machine. It uses a sharded registry to minimize lock contention,
// with each shard managing watchers whose keys hash to that shard.
//
// Thread safety: Hub is safe for concurrent use. NotifyPut and
// NotifyDelete are called from the state machine's Update method
// (single writer), while Watch/WatchPrefix/Close may be called from
// any goroutine.
type Hub struct {
	shards     [shardCount]*shard
	idSeq      atomic.Uint64
	watchCount atomic.Uint64
	closed     atomic.Bool

	// bufferSize is every watcher's event buffer, in responses; see
	// WithEventBufferSize.
	bufferSize int
	// limit is the node-wide watcher cap this hub draws from; nil is
	// unlimited. See WithWatcherLimit.
	limit *WatcherLimit

	// history replays committed changes for start-revision catch-up. Attached
	// via SetHistory (nil on a non-MVCC hub, which then serves live-only
	// watches, and while a snapshot recovery has detached it). Each attach
	// stores a fresh binding, so the pointer is also the attachment's
	// identity: a start-revision watch loads it exactly once, prepares,
	// bounds and replays from that one binding, and syncs only if it is still
	// the attached one when the replay ends.
	history atomic.Pointer[historyBinding]

	// dispatched is the highest revision whose notification has finished
	// reaching every watcher (raised at the end of NotifyPut and
	// NotifyDelete): every change at or below it is committed, so history can
	// replay it. It bounds live Progress; until the first notification there
	// is none.
	dispatched atomic.Int64

	// progressInterval is how often a WithProgressNotify watch is offered a
	// live Progress watermark; see WithProgressInterval.
	progressInterval time.Duration

	// afterBoundaryCapture is a test-only synchronization seam, nil in
	// production. A test sets it on its own Hub before opening a watch; the
	// replay goroutine reads it after spawn, so the go statement orders the
	// write before the read. See its use in startReplay for what it fires on.
	afterBoundaryCapture func()

	// beforeStartReplay is a test-only synchronization seam, nil in
	// production. Watch and WatchPrefix call it on the caller's goroutine
	// after the watcher is registered and its boundary captured, just before
	// startReplay, so a test can re-attach history exactly there.
	beforeStartReplay func()
}

// historyBinding is one attachment of a HistoryReplayer to a Hub. SetHistory
// never reuses one, so comparing the hub's current binding with the one a
// watch loaded tells whether history was detached or replaced meanwhile.
type historyBinding struct {
	r HistoryReplayer
}

// SetHistory attaches (or clears, with nil) the replayer that serves
// start-revision catch-up. A snapshot recovery clears it while the store is
// replaced and attaches the replacement's afterwards. A start-revision watch
// asked for while none is attached fails with ErrStartRevisionUnsupported;
// one whose replay began on a binding that is detached or replaced before the
// replay ends fails the same way instead of syncing.
func (h *Hub) SetHistory(r HistoryReplayer) {
	if r == nil {
		h.history.Store(nil)
		return
	}
	h.history.Store(&historyBinding{r: r})
}

// DefaultProgressInterval is how often a WithProgressNotify watch is offered
// a live Progress watermark on a hub built without WithProgressInterval.
const DefaultProgressInterval = 10 * time.Second

// WithProgressInterval sets how often a watch opened WithProgressNotify is
// offered a live Progress watermark while it is synced (after its replay, if
// any). d <= 0 keeps DefaultProgressInterval.
func WithProgressInterval(d time.Duration) HubOption {
	return func(h *Hub) {
		if d > 0 {
			h.progressInterval = d
		}
	}
}

// raiseDispatched raises the dispatched revision to rev.
func (h *Hub) raiseDispatched(rev int64) {
	for {
		cur := h.dispatched.Load()
		if rev <= cur || h.dispatched.CompareAndSwap(cur, rev) {
			return
		}
	}
}

// shard holds a subset of watchers to reduce lock contention. Each
// shard manages watchers whose keys hash to that shard index.
type shard struct {
	exactWatches  map[string][]*watcher // exact key → watchers
	prefixWatches []*watcher            // prefix watchers (requires iteration)
	mu            sync.RWMutex
}

// NewHub creates a new Hub with pre-initialized shards, configured by opts.
func NewHub(opts ...HubOption) *Hub {
	h := &Hub{bufferSize: defaultEventBufferSize, progressInterval: DefaultProgressInterval}
	for _, opt := range opts {
		opt(h)
	}
	for i := range h.shards {
		h.shards[i] = &shard{
			exactWatches:  make(map[string][]*watcher),
			prefixWatches: make([]*watcher, 0),
		}
	}
	return h
}

// Watch creates a watcher that delivers events for the specified key.
// Returns an error if the hub is closed.
func (h *Hub) Watch(ctx context.Context, key string, opts ...WatchOption) (Watcher, error) {
	if h.closed.Load() {
		return nil, &HubClosedError{}
	}

	wo := ApplyWatchOptions(opts)

	// Validate a start revision BEFORE creating any state, so a compacted or
	// unsupported request fails cleanly with nothing registered.
	replay, err := h.prepareReplay(wo.StartRevision, []byte(key), nil)
	if err != nil {
		return nil, err
	}
	// A held slot is released by cleanupOnCancel, which every registered
	// watcher runs exactly once.
	slot, err := h.limit.acquireFor(ctx)
	if err != nil {
		return nil, err
	}

	id := h.idSeq.Add(1)
	w := newWatcher(id, []byte(key), nil, wo, h.bufferSize, ctx)
	w.holdsSlot = slot
	if replay != nil {
		w.beginReplay()
	}
	// Arm the deregistration signal before the watcher is reachable from any
	// other goroutine: from here on this hub owns its teardown, so Close waits
	// for cleanupOnCancel rather than returning while the watcher is still
	// registered.
	w.beginCleanup()
	h.armProgress(w)

	sh := h.getShard([]byte(key))
	sh.mu.Lock()
	keyStr := key
	sh.exactWatches[keyStr] = append(sh.exactWatches[keyStr], w)
	boundary := h.captureReplayBoundary(replay)
	h.setProgressFloor(w)
	sh.mu.Unlock()

	h.watchCount.Add(1)

	// Start cleanup goroutine to remove watcher when cancelled.
	go h.cleanupOnCancel(w)
	h.startProgress(w)

	// Registration is complete: replay historical changes and hand off to live.
	if replay != nil {
		if hook := h.beforeStartReplay; hook != nil {
			hook()
		}
		h.startReplay(w, wo, replay, boundary)
	}

	return w, nil
}

// WatchPrefix creates a watcher that delivers events for all keys
// matching the given prefix. Returns an error if the hub is closed.
func (h *Hub) WatchPrefix(ctx context.Context, prefix string, opts ...WatchOption) (Watcher, error) {
	if h.closed.Load() {
		return nil, &HubClosedError{}
	}

	wo := ApplyWatchOptions(opts)

	start, rangeEnd := watchRange([]byte(prefix), wo)
	replay, err := h.prepareReplay(wo.StartRevision, start, rangeEnd)
	if err != nil {
		return nil, err
	}
	slot, err := h.limit.acquireFor(ctx)
	if err != nil {
		return nil, err
	}

	id := h.idSeq.Add(1)
	w := newWatcher(id, start, rangeEnd, wo, h.bufferSize, ctx)
	w.holdsSlot = slot
	if replay != nil {
		w.beginReplay()
	}
	w.beginCleanup()
	h.armProgress(w)

	// Prefix watchers are stored in the shard for their start key, the
	// shard removeWatcher looks in.
	sh := h.getShard(w.key)
	sh.mu.Lock()
	sh.prefixWatches = append(sh.prefixWatches, w)
	boundary := h.captureReplayBoundary(replay)
	h.setProgressFloor(w)
	sh.mu.Unlock()

	h.watchCount.Add(1)

	go h.cleanupOnCancel(w)
	h.startProgress(w)

	if replay != nil {
		if hook := h.beforeStartReplay; hook != nil {
			hook()
		}
		h.startReplay(w, wo, replay, boundary)
	}

	return w, nil
}

// prepareReplay validates a requested start revision and returns the history
// binding the watch replays from, or nil when no replay is needed. A
// zero/negative start revision is a live-only watch (nil, nil). A positive
// start revision needs an attached history replayer and a revision above the
// compaction floor covering the watched key or range (key, rangeEnd, in the
// watcher's convention), else it fails closed.
//
// This is the watch's only load of the hub's history: the boundary capture
// and the replay use the binding returned here, never a later load, so a
// SetHistory between them cannot split one watch across two replayers (or
// across none, which would sync it at boundary 0 with nothing replayed).
func (h *Hub) prepareReplay(startRev int64, key, rangeEnd []byte) (*historyBinding, error) {
	if startRev <= 0 {
		return nil, nil
	}
	b := h.history.Load()
	if b == nil {
		return nil, ErrStartRevisionUnsupported
	}
	if floor := b.r.CompactedRevision(key, rangeEnd); startRev <= floor {
		return nil, &CompactedError{CompactRevision: floor}
	}
	return b, nil
}

// captureReplayBoundary reads the replay boundary -- the upper bound for a
// historical scan, and the revision below which a live event needs no replay
// to be delivered safely -- and MUST be called by Watch/WatchPrefix while
// still holding the shard write lock that just made the watcher visible to
// notify(), in the same critical section as the registration write. It reads
// the binding prepareReplay loaded, never the hub's current one. Returns 0 for
// a live-only watch (nil binding), which never uses the value.
//
// Reading hr.CurrentRevision() at any LATER point -- after this shard's lock
// has been released -- lets an arbitrary amount of wall-clock time separate
// "the watcher started receiving live events" from "the boundary used to
// decide whether a historical replay is even needed". A write to this
// watcher's own key racing ahead in that window is staged correctly (the
// watcher is already registered and unsynced), but a boundary read AFTER it
// would also count it, flipping a start revision that needed no replay at
// all into one the code believes needs a historical scan -- exposing an
// already-fully-satisfied watch to that scan's own compaction-race check,
// and cancelling it for a compaction race that invalidated nothing it
// actually needed (go-qrdb#514).
//
// Capturing it here cannot observe such a write: that write's own notify()
// call for THIS key needs this same shard lock, so it cannot have completed
// -- and therefore cannot yet be staged -- before this read returns. Every
// live event this watcher can ever see is therefore either already reflected
// in the returned boundary or is still strictly ahead of it, with nothing in
// between the two ever having reached (or bypassed) this watcher unseen.
func (h *Hub) captureReplayBoundary(b *historyBinding) int64 {
	if b == nil {
		return 0
	}
	return b.r.CurrentRevision()
}

// startReplay streams the historical change range to a freshly registered,
// unsynced watcher, then hands off to live delivery. boundary is the replay
// upper bound, the Created cursor origin, and (once replay completes) the
// Progress watermark; the caller captured it atomically with registration
// (captureReplayBoundary), so it is immune to the race that reading
// hr.CurrentRevision() again here, after the fact, would reintroduce
// (go-qrdb#514). Delivery dedup is driven by the watcher's deliver floor --
// the last revision the replay ACTUALLY delivered -- not boundary, so a
// revision the in-memory counter had already advanced to but that was not
// yet durable at scan time is delivered by the staged-live path rather than
// dropped.
//
// b is the binding prepareReplay loaded and boundary was read from; the
// replay uses it and no other. The watch syncs only if b is still attached
// when the replay ends: a SetHistory in between (a snapshot recovery
// detaching history over a store it is about to replace, or attaching the
// replacement's) means the stream may be missing changes, so it fails closed
// with ErrStartRevisionUnsupported, like a watch asked for while detached.
func (h *Hub) startReplay(w *watcher, wo WatchOptions, b *historyBinding, boundary int64) {
	hr := b.r
	go func() {
		defer w.markReplayDone()

		// afterBoundaryCapture, when set, exists solely so a test can pin an
		// interleaving between "boundary is already fixed, atomically, as of
		// registration" and whatever the replay decision below does with it --
		// go-qrdb#514. boundary itself cannot change past this point (it is a
		// local copy of the caller's already-captured value), so this hook can
		// only ever observe or delay the DECISION, never the value it decides
		// from. Nil in production; costs one nil check per replay.
		if hook := h.afterBoundaryCapture; hook != nil {
			hook()
		}

		// Created response first: its Revision is the client's cursor origin.
		w.deliver(WatchResponse{WatchID: int64(w.id), Created: true, Revision: boundary})

		// attemptedReplay is also what gates the fail-closed check below: a
		// start revision beyond the boundary needs no historical scan, so
		// there is nothing for a LATER compaction to have invalidated (see
		// that check's comment).
		attemptedReplay := w.ctx.Err() == nil && wo.StartRevision <= boundary
		var replayErr error
		if attemptedReplay {
			// One revision's events travel in one response, in the order
			// Replay gives them: they are held until an event of a later
			// revision (or the end of the replay) shows the revision whole.
			var (
				pending    []*Event
				pendingRev int64
			)
			flush := func() {
				if len(pending) == 0 {
					return
				}
				resp := WatchResponse{WatchID: int64(w.id), Events: pending, Revision: pendingRev}
				for _, part := range fragment(resp, wo.FragmentBytes) {
					w.deliver(part)
				}
				w.advanceDeliverFloor(pendingRev)
				pending = nil
			}
			replayErr = hr.Replay(wo.StartRevision, boundary, w.matches, w.prevKV, func(ev *Event) bool {
				if w.ctx.Err() != nil {
					return false
				}
				if ev.Type == EventPut && w.hasFilter(WatchFilterNoPut) {
					return true
				}
				if ev.Type == EventDelete && w.hasFilter(WatchFilterNoDelete) {
					return true
				}
				if !w.prevKV {
					ev.PrevKv = nil
				}
				var rev int64
				if ev.Kv != nil {
					rev = ev.Kv.ModRevision
				}
				if len(pending) > 0 && rev != pendingRev {
					flush()
				}
				pending = append(pending, ev)
				pendingRev = rev
				return true
			})
			// A failed replay is cancelled below; a revision it may have cut
			// short is not delivered.
			if replayErr == nil && w.ctx.Err() == nil {
				flush()
			}
		}

		// History detached or replaced since prepareReplay loaded b: what was
		// replayed (or judged not to need replay) came from a replayer that
		// no longer describes the store, so neither its events nor its
		// compaction floor can vouch for the stream. Checked after the
		// replay, so a binding still attached here was attached for all of
		// it.
		if h.history.Load() != b {
			w.setErr(ErrStartRevisionUnsupported)
			w.finishReplay()
			w.cancel()
			return
		}

		// Fail closed rather than hand off a silently incomplete stream when a
		// replay we actually attempted could not be completed intact: either
		// compaction advanced past our start revision WHILE replaying, or the
		// scan hit a value that had been compacted out from under it (Replay
		// returns an error). finishReplay first so no live event is left
		// stranded in staging.
		//
		// Gated on attemptedReplay: a start revision beyond the boundary
		// captured above needed no replay, so compaction advancing past it
		// LATER invalidates nothing there was ever a scan of. Without this
		// guard, a watch registered at a future revision could be spuriously
		// cancelled by unrelated writes and compaction racing past that
		// revision between registration and this check, even though the
		// watcher was registered before every relevant event and is already
		// correctly withholding them via the deliver floor until one arrives
		// at or after wo.StartRevision (go-qrdb#514).
		if attemptedReplay {
			if floor := hr.CompactedRevision(w.key, w.rangeEnd); replayErr != nil || floor >= wo.StartRevision {
				w.setErr(&CompactedError{CompactRevision: floor})
				w.finishReplay()
				w.cancel()
				return
			}
		}

		w.finishReplay()

		// Post-replay watermark (#210): finishReplay has just flushed every
		// staged live event through the deliver floor, so everything through
		// boundary has now actually reached the channel. Created's Revision
		// cannot serve this role — it is sent before replay starts, so a
		// collection window that expires mid-replay would hand a caller a
		// cursor covering events it never got. Opt-in because it is one more
		// response per replay and only a start-revision caller that resumes
		// across bounded collection windows (e.g. pkg/api/mcp/tools_watch.go)
		// needs it.
		//
		// Only for a replay and handoff that delivered everything: an overflow
		// (or a cancel) during either drops what followed it, and a watermark
		// after that gap would vouch for events the caller never got.
		if wo.ProgressNotify && w.ctx.Err() == nil && w.Err() == nil {
			w.deliver(WatchResponse{WatchID: int64(w.id), Revision: boundary, Progress: true})
		}
	}()
}

// NotifyPut dispatches a put event to all watchers matching the key.
// Called from the state machine after a successful put operation. The
// kv parameter is the new key-value state; prevKv is the previous
// state (nil for new keys).
func (h *Hub) NotifyPut(key []byte, kvVal, prevKv *kv.KeyValue) {
	if h.watchCount.Load() != 0 {
		h.notify(key, EventPut, kvVal, prevKv)
	}
	if kvVal != nil {
		h.raiseDispatched(kvVal.ModRevision)
	}
}

// NotifyDelete dispatches a delete event to all watchers matching the
// key. Called from the state machine after a successful delete
// operation. The kv parameter contains the tombstone entry; prevKv is
// the value that was deleted.
func (h *Hub) NotifyDelete(key []byte, kvVal, prevKv *kv.KeyValue) {
	if h.watchCount.Load() != 0 {
		h.notify(key, EventDelete, kvVal, prevKv)
	}
	if kvVal != nil {
		h.raiseDispatched(kvVal.ModRevision)
	}
}

// WatchCount returns the number of active watchers.
func (h *Hub) WatchCount() uint64 {
	return h.watchCount.Load()
}

// Close cancels all active watchers and prevents new watchers from
// being created. After Close returns, all watcher event channels will
// be closed.
func (h *Hub) Close() {
	if !h.closed.CompareAndSwap(false, true) {
		return
	}

	for i := range h.shards {
		sh := h.shards[i]
		sh.mu.Lock()

		for _, watchers := range sh.exactWatches {
			for _, w := range watchers {
				w.cancel()
			}
		}
		sh.exactWatches = make(map[string][]*watcher)

		for _, w := range sh.prefixWatches {
			w.cancel()
		}
		sh.prefixWatches = sh.prefixWatches[:0]

		sh.mu.Unlock()
	}

	h.watchCount.Store(0)
}

// ---------------------------------------------------------------------------
// Internal methods
// ---------------------------------------------------------------------------

// notify dispatches an event to all matching watchers (exact + prefix).
func (h *Hub) notify(key []byte, eventType EventType, kvVal, prevKv *kv.KeyValue) {
	// Check exact watchers in the shard for this key.
	sh := h.getShard(key)
	sh.mu.RLock()
	if watchers, ok := sh.exactWatches[string(key)]; ok {
		for _, w := range watchers {
			h.sendEvent(w, eventType, kvVal, prevKv)
		}
	}
	sh.mu.RUnlock()

	// Check prefix watchers across all shards, since a prefix watcher
	// may be in a different shard than the event key.
	for i := range h.shards {
		s := h.shards[i]
		s.mu.RLock()
		for _, w := range s.prefixWatches {
			if matchesRange(key, w.key, w.rangeEnd) {
				h.sendEvent(w, eventType, kvVal, prevKv)
			}
		}
		s.mu.RUnlock()
	}
}

// sendEvent constructs an event and sends it to the watcher, applying
// any configured filters.
func (h *Hub) sendEvent(w *watcher, eventType EventType, kvVal, prevKv *kv.KeyValue) {
	// Apply filters: skip events matching a filter.
	if eventType == EventPut && w.hasFilter(WatchFilterNoPut) {
		return
	}
	if eventType == EventDelete && w.hasFilter(WatchFilterNoDelete) {
		return
	}

	event := &Event{
		Type: eventType,
		Kv:   kvVal,
	}

	if w.prevKV {
		event.PrevKv = prevKv
	}

	var rev int64
	if kvVal != nil {
		rev = kvVal.ModRevision
	}

	w.send(WatchResponse{
		WatchID:  int64(w.id),
		Events:   []*Event{event},
		Revision: rev,
	})
}

// cleanupOnCancel waits for a watcher's context to be cancelled, then
// removes it from the shard registry and closes its event channel.
func (h *Hub) cleanupOnCancel(w *watcher) {
	<-w.ctx.Done()

	// Deregister FIRST, then release Close. removeWatcher takes the shard write
	// lock, so once it returns no new notify can reach this watcher and every
	// live send already in flight has completed under the read lock it waited
	// on — which is exactly the state Close publishes to its caller.
	h.removeWatcher(w)
	// Free the watcher's slot before Close returns, so a caller that closes
	// one watch and opens another at the cap is not refused.
	if w.holdsSlot {
		h.limit.release()
	}
	w.markDeregistered()

	// Closing the event channel additionally requires the replay goroutine to
	// have stopped touching it, so a replay in flight can never send on a closed
	// channel. For a live-only watcher replayDone is pre-closed and this is a
	// no-op. It sits AFTER markDeregistered on purpose: a replay observes
	// cancellation only between the events it matches, so a Close that waited
	// here would inherit the duration of a history scan it has no reason to
	// care about.
	<-w.replayDone
	<-w.progressDone
	close(w.events)
}

// armProgress re-arms progressDone for a WithProgressNotify watcher the hub
// will run a progress goroutine for. Called before the watcher is published.
func (h *Hub) armProgress(w *watcher) {
	if w.progress {
		w.progressDone = make(chan struct{})
	}
}

// setProgressFloor sets a progress watcher's floor: the revision below which
// no event is this watch's. A replaying watch's floor is the revision before
// its start; a live watch's is the dispatched revision, read with the shard
// write lock that registered it held. A notification in flight has not
// raised it yet, so its revision is above the floor and counted as this
// watch's until delivered: a floor too low only delays progress, never lets
// it run ahead.
func (h *Hub) setProgressFloor(w *watcher) {
	if !w.progress {
		return
	}
	floor := h.dispatched.Load()
	if w.didReplay {
		floor = w.startRevision - 1
	}
	w.progMu.Lock()
	w.lastRev, w.lastCount = floor, -1
	w.progMu.Unlock()
}

// startProgress runs a progress watcher's live progress goroutine.
func (h *Hub) startProgress(w *watcher) {
	if w.progress {
		go h.progressLoop(w)
	}
}

// progressLoop offers w a live Progress watermark every progressInterval once
// its replay, if any, has handed off, until the watch ends.
func (h *Hub) progressLoop(w *watcher) {
	defer close(w.progressDone)
	select {
	case <-w.replayDone:
	case <-w.ctx.Done():
		return
	}
	t := time.NewTicker(h.progressInterval)
	defer t.Stop()
	for {
		select {
		case <-w.ctx.Done():
			return
		case <-t.C:
			h.liveProgress(w)
		}
	}
}

// liveProgress delivers a Progress watermark to w at the highest revision it
// can vouch for, if that is past the last one it sent. The candidate is the
// dispatched revision: every change through it is committed and replayable.
// History from just after what w is known to have (its last progress or its
// last delivered event) through the candidate is scanned with w's range and
// filters; a matching event not yet delivered -- a notification still on its
// way, or the rest of a revision delivered one event per response -- lowers
// the watermark to the revision before it. So no Progress is ever ahead of
// an event the watch has still to deliver (docs/SPEC.md, etcd-watch). A
// watch without history attached gets no live progress.
func (h *Hub) liveProgress(w *watcher) {
	b := h.history.Load()
	if b == nil {
		return
	}
	candidate := h.dispatched.Load()
	lastRev, lastCount, sent := w.progressState()
	if candidate <= sent || candidate < lastRev {
		return
	}
	from := lastRev + 1
	if lastCount >= 0 {
		from = lastRev // the delivered revision may not be whole yet
	}
	if sent >= from {
		from = sent + 1 // everything through a sent watermark was delivered
	}
	if from < 1 {
		from = 1
	}
	safe := candidate
	if from <= candidate {
		if floor := b.r.CompactedRevision(w.key, w.rangeEnd); from <= floor {
			return
		}
		seenAtLast := 0
		err := b.r.Replay(from, candidate, w.matches, false, func(ev *Event) bool {
			if ev == nil || ev.Kv == nil || w.filteredOut(ev.Type) {
				return true
			}
			rev := ev.Kv.ModRevision
			if rev == lastRev && lastCount >= 0 {
				seenAtLast++
				if seenAtLast <= lastCount {
					return true
				}
			}
			if rev <= sent {
				return true
			}
			safe = rev - 1
			return false
		})
		if err != nil || w.ctx.Err() != nil {
			return
		}
	}
	if safe <= sent || safe < lastRev {
		return
	}
	w.deliver(WatchResponse{WatchID: int64(w.id), Revision: safe, Progress: true})
}

// matches reports whether key falls within this watcher's scope: exact-key
// equality for a key watch, range containment for a prefix watch.
func (w *watcher) matches(key []byte) bool {
	if w.rangeEnd == nil {
		return bytes.Equal(key, w.key)
	}
	return matchesRange(key, w.key, w.rangeEnd)
}

// removeWatcher removes a watcher from the shard registry and decrements the
// watch count if — and only if — it was still registered.
//
// The decrement is conditional because Hub.Close empties the registry and
// zeroes the count itself, and each cancelled watcher's cleanup goroutine then
// arrives here with nothing left to remove. Decrementing unconditionally wrapped
// the unsigned counter: measured on this tree before the fix, WatchCount()
// returned 18446744073709551615 after a Hub.Close whose cleanup goroutines had
// run. That was survivable only while Close was asynchronous, because the
// goroutines usually landed after the caller had already read the count; making
// Close wait for them (#309) puts the wrap on the path of every Hub.Close.
func (h *Hub) removeWatcher(w *watcher) {
	removed := false
	sh := h.getShard(w.key)

	if w.rangeEnd == nil {
		// Exact watcher.
		sh.mu.Lock()
		keyStr := string(w.key)
		watchers := sh.exactWatches[keyStr]
		for j, cw := range watchers {
			if cw.id == w.id {
				sh.exactWatches[keyStr] = append(watchers[:j], watchers[j+1:]...)
				if len(sh.exactWatches[keyStr]) == 0 {
					delete(sh.exactWatches, keyStr)
				}
				removed = true
				break
			}
		}
		sh.mu.Unlock()
	} else {
		// Prefix watcher.
		sh.mu.Lock()
		for j, cw := range sh.prefixWatches {
			if cw.id == w.id {
				sh.prefixWatches = append(sh.prefixWatches[:j], sh.prefixWatches[j+1:]...)
				removed = true
				break
			}
		}
		sh.mu.Unlock()
	}

	if !removed {
		return
	}
	h.watchCount.Add(^uint64(0)) // atomic decrement
}

// getShard returns the shard for a given key using FNV-1a hash.
func (h *Hub) getShard(key []byte) *shard {
	return h.shards[fnv1a(key)]
}

// fnv1a implements the FNV-1a hash function for shard selection.
// Returns a shard index in the range [0, 255].
func fnv1a(key []byte) uint8 {
	const (
		offset32 = uint32(2166136261)
		prime32  = uint32(16777619)
	)
	hash := offset32
	for _, b := range key {
		hash ^= uint32(b)
		hash *= prime32
	}
	return uint8(hash % shardCount)
}

// matchesRange checks if a key falls within a watch's range [start, end).
// An empty but non-nil end means "match all keys at or after start".
func matchesRange(key, start, end []byte) bool {
	if bytes.Compare(key, start) < 0 {
		return false
	}
	if len(end) > 0 && bytes.Compare(key, end) >= 0 {
		return false
	}
	return true
}

// prefixEnd returns the range end for a prefix watch. For example,
// "foo/" becomes "foo0" to match all keys starting with "foo/".
// An empty prefix returns an empty non-nil slice (match all keys).
func prefixEnd(prefix []byte) []byte {
	if len(prefix) == 0 {
		return []byte{}
	}

	end := make([]byte, len(prefix))
	copy(end, prefix)

	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return end[:i+1]
		}
	}

	// All bytes are 0xff: match everything.
	return []byte{}
}

// watchRange returns the [start, end) a prefix watch on prefix covers: the
// whole prefix, or the WithRange range under it. An empty relative end runs
// to the end of the prefix. end is never nil, the watcher's mark of a range.
func watchRange(prefix []byte, wo WatchOptions) (start, end []byte) {
	if !wo.HasRange {
		return append([]byte(nil), prefix...), prefixEnd(prefix)
	}
	start = append(append([]byte(nil), prefix...), wo.RangeStart...)
	if len(wo.RangeEnd) == 0 {
		return start, prefixEnd(prefix)
	}
	return start, append(append([]byte{}, prefix...), wo.RangeEnd...)
}

// fragmentResponseOverhead bounds what an etcd watch response encodes to
// besides its events: the header's four integers, the watch ID, the compact
// revision and the created, canceled and fragment flags, each with its tag.
// They need at most 74 bytes.
const fragmentResponseOverhead = 128

// eventSize is the size WithFragment counts for ev: what ev encodes to as an
// event of an etcd watch response (protobuf), with the field's tag and
// length -- the type, and the Kv and PrevKv with their keys, values,
// revisions, version and lease. A revision of many short keys encodes to
// several times its keys' length, so the keys alone do not bound it.
func eventSize(ev *Event) int {
	n := 0
	if ev.Type == EventDelete {
		n += pbIntField(int64(ev.Type))
	}
	n += pbLenField(pbKeyValueSize(ev.Kv)) // a nil Kv is sent empty
	if ev.PrevKv != nil {
		n += pbLenField(pbKeyValueSize(ev.PrevKv))
	}
	return pbLenField(n)
}

// pbKeyValueSize is the protobuf size of v as etcd's mvccpb.KeyValue.
func pbKeyValueSize(v *kv.KeyValue) int {
	if v == nil {
		return 0
	}
	return pbBytesField(len(v.Key)) + pbIntField(v.CreateRevision) + pbIntField(v.ModRevision) +
		pbIntField(v.Version) + pbBytesField(len(v.Value)) + pbIntField(v.LeaseID)
}

// pbIntField is the protobuf size of an int64 field below field 16 holding
// x: nothing for zero, else a one-byte tag and the varint.
func pbIntField(x int64) int {
	if x == 0 {
		return 0
	}
	return 1 + pbVarintLen(x)
}

// pbBytesField is the protobuf size of a bytes field below field 16 of n
// bytes: nothing when empty.
func pbBytesField(n int) int {
	if n == 0 {
		return 0
	}
	return pbLenField(n)
}

// pbLenField is the protobuf size of a length-delimited field below field
// 16 whose content is n bytes.
func pbLenField(n int) int {
	return 1 + pbVarintLen(int64(n)) + n
}

// pbVarintLen is the length of x as a protobuf varint: a negative int64 is
// encoded as its 64 bits, ten bytes.
func pbVarintLen(x int64) int {
	if x < 0 {
		return 10
	}
	n := 1
	for x >= 0x80 {
		x >>= 7
		n++
	}
	return n
}

// fragment splits resp into responses whose encoded size -- the response
// overhead and each event's eventSize -- stays within maxBytes, each but the
// last marked Fragment. A response within maxBytes, or with a
// single event, or with maxBytes not positive, is returned whole. A single
// event larger than maxBytes travels alone, never split.
func fragment(resp WatchResponse, maxBytes int) []WatchResponse {
	if maxBytes <= 0 || len(resp.Events) < 2 {
		return []WatchResponse{resp}
	}
	var (
		out  []WatchResponse
		cur  []*Event
		size = fragmentResponseOverhead
	)
	for _, ev := range resp.Events {
		n := eventSize(ev)
		if len(cur) > 0 && size+n > maxBytes {
			part := resp
			part.Events = cur
			part.Fragment = true
			out = append(out, part)
			cur, size = nil, fragmentResponseOverhead
		}
		cur = append(cur, ev)
		size += n
	}
	last := resp
	last.Events = cur
	return append(out, last)
}
