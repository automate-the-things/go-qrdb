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

package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion.
var _ transport.WatchClient = (*Transport)(nil)

// MCP is request/response, not streaming, so Watch/WatchPrefix are built on
// top of the qrdb_watch tool by polling it in a loop (watchPoll). Each poll
// is a bounded (watchPollTimeoutSeconds) qrdb_watch call that creates a
// fresh server-side watcher, collects for the bound, and returns.
//
// An earlier version of this loop polled with no cursor: every call either
// omitted start_revision entirely, or only carried one forward once an event
// had already been observed. Any mutation landing in the gap between one
// poll's watcher closing and the next poll's watcher being created — which,
// with a ~500ms pollInterval plus the MCP round trip, is a real,
// non-negligible window — was silently and permanently lost, because a
// plain live-only watch (no start_revision) never replays anything that
// happened before its own creation.
//
// This version is cursor-based: it tracks the highest DELIVERED revision
// (nextRevision, primed to a real anchor before the very first poll — see
// below) and requests start_revision = nextRevision on every poll. The server-side qrdb_watch tool takes the hub's
// replay-then-live-handoff path (pkg/watch.Hub.startReplay) and reports back
// only what it actually delivered within its bounded collection window
// (tools_watch.go) — including, once a replay fully drains, an empty
// progress watermark that arrives even when nothing changed, which is what
// lets the cursor advance (and the gap stay closed) during idle periods. A
// replay that does not finish inside the window is reported honestly as
// under-delivered rather than padded out to the window's target revision,
// so this poll's next start_revision request picks up exactly where the
// truncation left off instead of skipping past it (#210). This makes the
// polling loop as a whole gap-free for as long as it runs, independent of
// how often it actually observes an event or how long a single replay takes.
//
// Bootstrap: nextRevision must be a real revision before the first poll, not
// merely "the next revision the caller happens to see" — otherwise the very
// first poll (and every poll before the first event) would still omit
// start_revision and reopen the same gap. If the caller supplied an
// explicit opts.StartRevision, that is used as-is (inclusive, matching
// pkg/watch.WithStartRevision semantics). Otherwise Watch/WatchPrefix makes
// one short qrdb_watch call before it returns, and the next_revision of its
// result primes nextRevision: everything committed after Watch returns is
// covered by the first poll's replay. The anchor comes from the watch itself,
// not from the MVCC service, which a node can refuse while it serves watches
// (mvcc.enabled). A backend that keeps no history reports no next_revision;
// the loop is then live-only until its first event.
var (
	// watchPollInterval is the delay between successive watch tool calls.
	// A package variable (not a const) so tests can shrink it.
	watchPollInterval = 500 * time.Millisecond

	// watchPollTimeoutSeconds is the collection window (timeout_seconds)
	// requested on each qrdb_watch tool call. A package variable (not a
	// const) so tests can shrink it.
	watchPollTimeoutSeconds = 1.0

	// watchAnchorTimeoutSeconds is the collection window of the call that
	// anchors the cursor. The call is made for its next_revision, so it
	// collects for as short a time as the tool accepts.
	watchAnchorTimeoutSeconds = 0.001

	// watchPollClock supplies every delay the poll loop waits on. Production
	// uses realWatchClock, a direct time.After. Tests substitute a clock whose
	// After returns a channel they fire by hand, which turns "when does the
	// next poll happen" from a wall-clock race into a schedule the test owns:
	// a polling test can then push a change while the loop is provably parked
	// between polls and assert no-loss against that schedule rather than
	// against elapsed time. See issue #171 — the previous wall-clock-timed
	// test could not distinguish a genuinely lost update from a busy host, and
	// failed three times on unrelated changes because of it.
	//
	// A package variable, matching the two above, and deliberately a single
	// After method rather than a bespoke ticker abstraction: issue #172's
	// repo-wide clock seam can supply this package's clock by satisfying the
	// same method, so absorbing this costs an assignment rather than an undo.
	watchPollClock watchClock = realWatchClock{}
)

// watchClock is the minimal time seam the poll loop needs: a channel that
// fires after a delay. Kept to one method so any general-purpose clock
// satisfies it without adaptation.
type watchClock interface {
	After(d time.Duration) <-chan time.Time
}

// realWatchClock is the production clock, delegating to the runtime timer.
type realWatchClock struct{}

// After returns a channel that receives after d has elapsed.
func (realWatchClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

// ---------------------------------------------------------------------------
// Server-side JSON decode types for watch responses
// ---------------------------------------------------------------------------

// serverWatchResult mirrors the watchResult envelope returned by the
// qrdb_watch tool.
type serverWatchResult struct {
	Events       []serverWatchEvent `json:"events"`
	Revision     int64              `json:"revision"`
	NextRevision int64              `json:"next_revision"`
	WatchID      int64              `json:"watch_id"`
}

// serverWatchEvent mirrors the watchEventJSON returned by the
// qrdb_watch tool.
type serverWatchEvent struct {
	Type   string          `json:"type"`
	Kv     json.RawMessage `json:"kv,omitempty"`
	PrevKv json.RawMessage `json:"prev_kv,omitempty"`
}

// watchEventTypeFromString maps server event type strings to SDK
// EventType constants for O(1) dispatch.
var watchEventTypeFromString = map[string]transport.EventType{
	"PUT":    transport.EventPut,
	"DELETE": transport.EventDelete,
}

// ---------------------------------------------------------------------------
// WatchClient implementation
// ---------------------------------------------------------------------------

// Watch creates a watcher that delivers events for the specified key.
// Since MCP is a request/response protocol without native streaming, the
// transport polls the qrdb_watch tool in a cursor-based loop (see the
// package-level doc comment above) and delivers results to the returned
// channel. The caller must cancel the context to stop watching.
func (t *Transport) Watch(ctx context.Context, key string, opts transport.WatchOptions) (<-chan transport.WatchResponse, error) {
	return t.watchPoll(ctx, key, false, opts)
}

// WatchPrefix creates a watcher that delivers events for all keys
// matching the given prefix. See Watch for details on the polling
// mechanism.
func (t *Transport) WatchPrefix(ctx context.Context, prefix string, opts transport.WatchOptions) (<-chan transport.WatchResponse, error) {
	return t.watchPoll(ctx, prefix, true, opts)
}

// watchPoll starts a background goroutine that polls the qrdb_watch MCP
// tool in a cursor-based loop, delivering results to the returned channel.
// The goroutine terminates and closes the channel when the context is
// canceled or the watch is terminally canceled by the server (a compacted
// or unsupported start revision — see transport.ClassifyWatchError).
func (t *Transport) watchPoll(ctx context.Context, key string, prefix bool, opts transport.WatchOptions) (<-chan transport.WatchResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	ch := make(chan transport.WatchResponse, 16)

	// Read the clock here, on the caller's goroutine, so the poll goroutine
	// never races a test restoring watchPollClock during teardown.
	clock := watchPollClock

	p := &watchPoller{t: t, ch: ch, key: key, prefix: prefix, prevKV: opts.PrevKV, nextRevision: opts.StartRevision}
	if p.nextRevision <= 0 {
		// The loop's first poll meets the same error again and classifies it.
		_ = p.poll(ctx, watchAnchorTimeoutSeconds)
	}

	go func() {
		defer close(ch)

		for ctx.Err() == nil {
			if err := p.poll(ctx, watchPollTimeoutSeconds); err != nil {
				// If the context is canceled, exit gracefully.
				if ctx.Err() != nil {
					return
				}
				// A terminal, server-reported watch condition (compacted or
				// unsupported start revision, or an explicit watch-canceled
				// failure) ends the watch rather than retrying forever
				// against the same unrecoverable error. Any other error is
				// transient and retried after the pause.
				if reason, terminal := classifyWatchPollError(err); terminal {
					select {
					case ch <- transport.WatchResponse{Canceled: true, CancelReason: reason}:
					case <-ctx.Done():
					}
					return
				}
			}

			// Brief pause between polls to avoid busy-looping when
			// no events are available.
			select {
			case <-ctx.Done():
				return
			case <-clock.After(watchPollInterval):
			}
		}
	}()

	return ch, nil
}

// watchPoller is one watch's polling state. Its calls are made one at a time.
type watchPoller struct {
	t            *Transport
	ch           chan<- transport.WatchResponse
	key          string
	prefix       bool
	prevKV       bool
	nextRevision int64 // start_revision of the next poll; 0 or less while unknown
}

// poll makes one qrdb_watch call that collects for timeoutSeconds, delivers
// its events and advances the cursor.
func (p *watchPoller) poll(ctx context.Context, timeoutSeconds float64) error {
	args := map[string]any{
		"key":             p.key,
		"timeout_seconds": timeoutSeconds,
	}
	if p.prefix {
		args["prefix"] = true
	}
	sentStartRevision := p.nextRevision > 0
	if sentStartRevision {
		args["start_revision"] = p.nextRevision
	}
	if p.prevKV {
		args["prev_kv"] = true
	}

	text, err := p.t.callTool(ctx, "qrdb_watch", args)
	if err != nil {
		return err
	}
	var result serverWatchResult
	if jsonErr := json.Unmarshal([]byte(text), &result); jsonErr != nil {
		return jsonErr
	}

	// Advance the cursor to the server's next_revision, which never passes an
	// event the call did not deliver (#210). A server that reports none keeps
	// no history or is older than the field. Then result.Revision counts, but
	// only from a poll that requested a replay or carried events: the zero
	// Revision of an empty live-only poll carries no information and must not
	// be mistaken for "confirmed revision 0". The cursor never goes back.
	next := result.NextRevision
	if next == 0 && (sentStartRevision || len(result.Events) > 0) {
		next = result.Revision + 1
	}
	p.nextRevision = max(p.nextRevision, next)

	if len(result.Events) == 0 {
		return nil
	}
	resp := transport.WatchResponse{
		WatchID:  result.WatchID,
		Events:   serverWatchEventsToTransport(result.Events),
		Revision: result.Revision,
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case p.ch <- resp:
		return nil
	}
}

// serverWatchEventsToTransport converts the events of a qrdb_watch result.
func serverWatchEventsToTransport(in []serverWatchEvent) []*transport.WatchEvent {
	events := make([]*transport.WatchEvent, 0, len(in))
	for _, sev := range in {
		we := &transport.WatchEvent{
			Type: watchEventTypeFromString[strings.ToUpper(sev.Type)],
		}
		if len(sev.Kv) > 0 {
			var kv serverKeyValue
			if jsonErr := json.Unmarshal(sev.Kv, &kv); jsonErr == nil {
				we.Kv = serverKeyValueToTransport(&kv)
			}
		}
		if len(sev.PrevKv) > 0 {
			var pkv serverKeyValue
			if jsonErr := json.Unmarshal(sev.PrevKv, &pkv); jsonErr == nil {
				we.PrevKv = serverKeyValueToTransport(&pkv)
			}
		}
		events = append(events, we)
	}
	return events
}

// retryablePollCodes are the codes of a refusal that a later poll can outlive:
// the node drains or has no leader, or the server is busy.
var retryablePollCodes = map[wire.Code]bool{
	wire.CodeUnavailable:       true,
	wire.CodeResourceExhausted: true,
	wire.CodeDeadlineExceeded:  true,
	wire.CodeAborted:           true,
}

// classifyWatchPollError reports whether err represents a terminal,
// server-reported watch condition that should end the polling loop (rather
// than being retried as transient), and the reason text to surface on the
// resulting Canceled WatchResponse. Recognizes the watch-history conditions
// pkg/watch surfaces (compacted / unsupported start revision, via
// transport.ClassifyWatchError) plus the legacy "watch canceled" text some
// server-side paths still use, and every refusal by the tool itself: an
// uncoded one (an argument refusal, such as a missing key) and one whose code
// is not in retryablePollCodes. A call that got no answer from the tool stays
// transient.
func classifyWatchPollError(err error) (reason string, terminal bool) {
	if err == nil {
		return "", false
	}
	// Identity comparison, NOT error matching: ClassifyWatchError returns a new
	// typed error when it recognises the reason and the SAME err when it does
	// not, so "typed != err" asks whether it classified anything. errors.Is
	// would answer a different question and be true in both cases.
	//nolint:errorlint // deliberate identity comparison; see above
	if typed := transport.ClassifyWatchError(err); typed != err {
		return typed.Error(), true
	}
	if isWatchCanceledError(err) {
		return err.Error(), true
	}
	// A node that serves no watch (standalone mode) refuses every poll the
	// same way; retrying would poll forever. End the watch with the typed
	// refusal, which WatchResponse.Err rebuilds.
	var unsupported *transport.CapabilityUnsupportedError
	if errors.As(err, &unsupported) {
		return unsupported.Error(), true
	}
	var coded *transport.RequestError
	if errors.As(err, &coded) && retryablePollCodes[wire.Code(coded.StatusCode)] {
		return "", false
	}
	var refused *toolResultError
	if errors.As(err, &refused) {
		return err.Error(), true
	}
	return "", false
}

// isWatchCanceledError checks whether an error indicates that a watch
// was canceled by the server.
func isWatchCanceledError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "watch canceled") || strings.Contains(msg, "watch cancelled")
}
