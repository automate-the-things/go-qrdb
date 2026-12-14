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

package watch

import (
	"github.com/jeremyhahn/go-qrdb/internal/watchhook"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
)

func init() { watchhook.EtcdSemantics = withEtcdSemantics }

// ---------------------------------------------------------------------------
// Event types
// ---------------------------------------------------------------------------

// EventType identifies the type of a watch event.
type EventType uint8

const (
	// EventPut indicates a key was created or updated.
	EventPut EventType = iota

	// EventDelete indicates a key was deleted.
	EventDelete
)

// Event represents a single change to a key observed by a watcher.
type Event struct {
	// Type is the kind of event (put or delete).
	Type EventType

	// Kv holds the current key-value state after the event.
	Kv *kv.KeyValue

	// PrevKv holds the key-value state before the event. Only populated
	// when the watcher is created with WithPrevKV.
	PrevKv *kv.KeyValue
}

// ---------------------------------------------------------------------------
// Watch filter
// ---------------------------------------------------------------------------

// WatchFilter specifies which event types a watcher should skip.
type WatchFilter uint8

const (
	// WatchFilterNoPut filters out put events so the watcher only
	// receives delete events.
	WatchFilterNoPut WatchFilter = iota + 1

	// WatchFilterNoDelete filters out delete events so the watcher
	// only receives put events.
	WatchFilterNoDelete
)

// ---------------------------------------------------------------------------
// Watch response
// ---------------------------------------------------------------------------

// WatchResponse is the envelope delivered to watchers for each event batch.
// It mirrors the etcd WatchResponse structure for protocol compatibility.
type WatchResponse struct {
	// WatchID is the identifier of the watcher that generated this response.
	WatchID int64

	// Events contains the change events in this response.
	Events []*Event

	// Revision is the MVCC store revision at the time of the events.
	Revision int64

	// CompactRevision is set when the watcher falls behind a compaction.
	// A non-zero value indicates the watcher needs to be recreated.
	CompactRevision int64

	// Canceled is true when the watcher has been canceled by the server.
	Canceled bool

	// CancelReason describes why the watcher was canceled, if applicable.
	CancelReason string

	// Created is true for the single synthetic response emitted when a watch
	// with a start revision is established, before any change events. Its
	// Revision is the replay's intended upper bound, captured before a single
	// historical event has been delivered — NOT a delivery watermark. A
	// consumer that resumes from Created.Revision on a collection window that
	// expires mid-replay skips every event the replay never got to (#210).
	// Use Progress for a value that is actually safe to resume from.
	Created bool

	// Progress is true for the synthetic response startReplay emits after a
	// start-revision replay has FULLY delivered every matching event through
	// Revision (opt-in via WithProgressNotify), including the flush of any
	// live event staged during the replay. Unlike Created, a consumer that
	// advances its cursor to Progress.Revision has not skipped anything: every
	// revision at or below it was either replayed or handed off to live
	// delivery before this response was sent. Never emitted when the replay
	// fails or is truncated (finishReplay is only reached on success), so its
	// absence during a bounded collection window is itself the truncation
	// signal a caller acts on.
	Progress bool

	// Fragment is true on every response of a split revision but the last
	// (WithFragment): the consumer joins the events of consecutive Fragment
	// responses with the next response that is not one.
	Fragment bool
}

// ---------------------------------------------------------------------------
// History replay
// ---------------------------------------------------------------------------

// HistoryReplayer replays historical key changes so a watch created with a
// start revision receives every change since that revision before it switches
// to live delivery. It is implemented by an adapter over the MVCC store and
// attached to a Hub with SetHistory; a Hub without one serves live-only watches
// and rejects a start revision with ErrCompacted semantics via the hub.
type HistoryReplayer interface {
	// CurrentRevision returns the store's latest committed revision.
	//
	// The hub calls it with a shard write lock held (Watch and WatchPrefix
	// read the replay boundary in the same critical section that registers
	// the watcher), so an implementation must not block and must not call
	// back into the hub: either would stall or deadlock every notify() on
	// that shard.
	CurrentRevision() int64

	// CompactedRevision returns the highest revision compacted away from the
	// watched keys: a start revision at or below it can no longer be
	// replayed. rangeEnd follows the watcher's convention -- nil for the
	// single key key, an empty non-nil slice for every key at or after key,
	// otherwise [key, rangeEnd).
	//
	// Compaction floors are per keyspace prefix (one per database), so this
	// is the highest floor covering the watched range, never a store-wide
	// one: another database's compaction does not refuse or cancel this
	// watch. Like CurrentRevision it must not block.
	CompactedRevision(key, rangeEnd []byte) int64

	// Replay invokes fn for each change with startRev <= revision <= endRev, in
	// ascending revision order (and ascending key order within a revision),
	// whose key satisfies keyMatch. When wantPrev is true, delete/update events
	// carry the previous key-value state. fn returns false to stop early.
	Replay(startRev, endRev int64, keyMatch func(key []byte) bool, wantPrev bool, fn func(*Event) bool) error
}

// ---------------------------------------------------------------------------
// Watcher interface
// ---------------------------------------------------------------------------

// Watcher delivers a stream of events for watched keys. Implementations
// must be safe for concurrent use.
type Watcher interface {
	// Events returns the channel on which watch responses are delivered.
	// The channel is closed when the watcher is canceled or an error
	// occurs.
	Events() <-chan WatchResponse

	// WatchID returns the unique identifier for this watcher.
	WatchID() int64

	// Close cancels the watcher and releases its resources. After Close
	// returns, the Events channel will be drained and closed.
	Close() error

	// Err returns the first non-nil error encountered by the watcher.
	// Returns nil if the watcher was closed normally via Close.
	Err() error
}

// ProgressRequester is a Watcher that answers a progress request: it queues
// a response with Progress set and no events behind every event it has
// already been handed, whose Revision runs ahead of none it has yet to
// deliver. A hub's watchers are ProgressRequesters, and a wrapping watcher
// forwards the request to the watcher it wraps.
type ProgressRequester interface {
	RequestProgress()
}

// RequestProgress asks w for a progress response and reports whether w
// answers one (it is a ProgressRequester).
func RequestProgress(w Watcher) bool {
	p, ok := w.(ProgressRequester)
	if ok {
		p.RequestProgress()
	}
	return ok
}

// ProgressAnswerer is a Watcher that says whether it answers a progress
// request. A wrapping watcher is one: it is a ProgressRequester whatever it
// wraps, and answers only when the watcher it wraps does.
type ProgressAnswerer interface {
	AnswersProgress() bool
}

// AnswersProgress reports whether w answers a progress request: what a
// ProgressAnswerer says, else whether w is a ProgressRequester.
func AnswersProgress(w Watcher) bool {
	if a, ok := w.(ProgressAnswerer); ok {
		return a.AnswersProgress()
	}
	_, ok := w.(ProgressRequester)
	return ok
}

// CreatedRevisionReporter is a Watcher that knows the revision it was
// created at: the hub's notified revision when it registered, so every change
// at or below it reached the watchers before this one existed and every later
// change reaches it. A hub's watchers report it, and a wrapping watcher
// forwards the question to the watcher it wraps, availability included: a
// wrapper around a watcher that cannot say reports false, never a zero
// revision as if it were known.
type CreatedRevisionReporter interface {
	CreatedRevision() (int64, bool)
}

// CreatedRevision returns the revision w was created at and reports whether
// w knows it (it is a CreatedRevisionReporter that knows it).
func CreatedRevision(w Watcher) (int64, bool) {
	r, ok := w.(CreatedRevisionReporter)
	if !ok {
		return 0, false
	}
	return r.CreatedRevision()
}

// ---------------------------------------------------------------------------
// Watch options
// ---------------------------------------------------------------------------

// WatchOptions holds the resolved configuration for a watch request.
type WatchOptions struct {
	StartRevision  int64
	PrevKV         bool
	ProgressNotify bool
	Filters        []WatchFilter

	// RangeStart and RangeEnd narrow a prefix watch to a key range (see
	// WithRange). Both are relative to the watch's prefix. HasRange marks
	// the option as given, since an empty RangeStart is a valid range start.
	RangeStart []byte
	RangeEnd   []byte
	HasRange   bool

	// FragmentBytes, when positive, splits a multi-event response whose
	// encoded size exceeds it into several responses (see WithFragment).
	FragmentBytes int

	// etcdSemantics gives the watch the etcd listener's semantics (see
	// withEtcdSemantics). It is not public API: only the in-module listeners
	// reach it, through internal/watchhook.
	etcdSemantics bool
}

// WatchOption configures a watch request.
type WatchOption func(*WatchOptions)

// WithStartRevision begins watching from the given revision, delivering
// all events since that revision.
func WithStartRevision(rev int64) WatchOption {
	return func(o *WatchOptions) {
		o.StartRevision = rev
	}
}

// WithPrevKV requests that events include the previous key-value state
// before the modification.
func WithPrevKV() WatchOption {
	return func(o *WatchOptions) {
		o.PrevKV = true
	}
}

// WithProgressNotify enables periodic progress notification events
// even when no changes occur.
func WithProgressNotify() WatchOption {
	return func(o *WatchOptions) {
		o.ProgressNotify = true
	}
}

// WithFilters adds event type filters to the watch request. Filtered
// event types are silently dropped before delivery.
func WithFilters(filters ...WatchFilter) WatchOption {
	return func(o *WatchOptions) {
		o.Filters = append(o.Filters, filters...)
	}
}

// WithRange narrows a prefix watch (WatchPrefix) to the keys k with
// prefix+start <= k < prefix+end. start and end are relative to the watch's
// prefix, so a wrapper that rewrites the prefix (a database namespace) keeps
// the range, and every key the range covers stays under the prefix, so a
// wrapper confining a prefix watch confines the range too. An empty end
// means up to the end of the prefix. Watch (a single key) ignores it.
func WithRange(start, end []byte) WatchOption {
	return func(o *WatchOptions) {
		o.RangeStart = append([]byte(nil), start...)
		o.RangeEnd = append([]byte(nil), end...)
		o.HasRange = true
	}
}

// withEtcdSemantics gives the watch the etcd listener's semantics. A live
// revision's events reach it in one response (split only by its fragment
// limit), as the historical replay sends them. And a snapshot recovery that
// replaces the store under it ends it, as Hub.AttachHistory describes: with
// the compaction floor of its keys as a CompactedError, or errWatchRecovered
// when none of them was compacted, since an etcd watch's progress responses
// vouch for every revision below them and it may have missed changes across
// the recovery. Every other watch keeps one response per event and lives on
// across a recovery. Reached by the etcd listener through internal/watchhook.
func withEtcdSemantics() WatchOption {
	return func(o *WatchOptions) {
		o.etcdSemantics = true
	}
}

// WithFragment splits a response carrying several events (a replayed
// revision) whose events exceed maxBytes into consecutive responses, each
// marked Fragment except the last; a single event is never split. The size
// is what the response encodes to as an etcd watch response: every field of
// each event (type, keys, values, revisions, version, lease, framing) and a
// fixed bound for the header and flags.
func WithFragment(maxBytes int) WatchOption {
	return func(o *WatchOptions) {
		o.FragmentBytes = maxBytes
	}
}

// ApplyWatchOptions resolves variadic WatchOption values into a
// WatchOptions struct.
func ApplyWatchOptions(opts []WatchOption) WatchOptions {
	var wo WatchOptions
	for _, opt := range opts {
		opt(&wo)
	}
	return wo
}
