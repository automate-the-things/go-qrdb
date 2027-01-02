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
	"time"

	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// defaultWatchTimeout is the maximum duration to collect watch events
// before returning a response. MCP is request/response, so watches are
// bounded to this collection period.
//
// The qrdb_watch tool itself is stateless request/response: each call
// creates a fresh watcher, collects for up to timeout_seconds, closes the
// watcher, and returns a snapshot carrying the highest revision actually
// DELIVERED (Revision in watchResult). The SDK client (sdk/go/transport/mcp)
// is what makes repeated calls to this tool loss-free: it requests
// start_revision = the last call's next_revision, so pkg/watch's
// replay-then-live-handoff redelivers anything committed in the gap between
// one call ending and the next beginning. A call that omits start_revision
// starts at the store's current revision, and its next_revision continues from
// there even when it collected nothing. Only a hub that keeps no history gives
// a live-only snapshot, with no next_revision and no such guarantee.
//
// Revision is computed only from responses that carry proof of delivery: an
// event batch's own Revision, or the post-replay Progress watermark (see
// pkg/watch.Hub.startReplay, requested here via WithProgressNotify). The
// zero-event "Created" response a start-revision watch gets on creation is
// NOT used — its Revision is the replay's intended upper bound, captured
// before a single historical event has been delivered, so a collection
// window that expires mid-replay would otherwise hand the caller a cursor
// covering events the replay never got to: silent, permanent loss on the
// caller's next poll (#210).
const defaultWatchTimeout = 5 * time.Second

// watchTools returns the MCP tool registrations for watch operations.
func watchTools(watchSvc service.WatchServicer) []serverTool {
	return []serverTool{
		{
			Tool:    toolWatch(),
			Perm:    permission.WatchWatch,
			Handler: handleWatch(watchSvc),
		},
	}
}

// toolWatch defines the qrdb_watch tool schema.
func toolWatch() mcp.Tool {
	return mcp.NewTool("qrdb_watch",
		mcp.WithDescription("Watch for changes to a key or key prefix. Since MCP is request/response, collects events for a bounded duration and returns them as a snapshot."),
		mcp.WithString("key",
			mcp.Required(),
			mcp.Description("The key to watch. When prefix is true, watches all keys with this prefix."),
		),
		mcp.WithBoolean("prefix",
			mcp.Description("When true, watch all keys matching the key as a prefix. Defaults to false."),
		),
		mcp.WithNumber("start_revision",
			mcp.Description("Begin watching from this revision, replaying all events since. 0 for current. Pass the next_revision of the last result to continue without a gap."),
		),
		mcp.WithBoolean("prev_kv",
			mcp.Description("Include the previous key-value state before modification in events."),
		),
		mcp.WithNumber("timeout_seconds",
			mcp.Description("Maximum seconds to collect events before returning. Defaults to 5."),
		),
	)
}

// watchResult is the JSON envelope for watch tool results.
type watchResult struct {
	Events   []watchEventJSON `json:"events"`
	Revision int64            `json:"revision"`
	// NextRevision is the start_revision of the call that continues this one
	// without a gap. It is absent when the store replays no history.
	NextRevision int64 `json:"next_revision,omitempty"`
	WatchID      int64 `json:"watch_id"`
}

// watchEventJSON is the JSON representation of a single watch event.
type watchEventJSON struct {
	Type   string          `json:"type"`
	Kv     json.RawMessage `json:"kv,omitempty"`
	PrevKv json.RawMessage `json:"prev_kv,omitempty"`
}

// openWatchAtCurrent opens a watch that starts now, and returns the start
// revision it was opened at. The watch service itself says what "now" is: the
// caller may be refused the MVCC service, which reports the store's revision.
// The start is 0 for a live-only watch, when the watcher does not know its
// revision or the hub keeps no history to continue from.
func openWatchAtCurrent(open func(startRevision int64) (watch.Watcher, error)) (watch.Watcher, int64, error) {
	live, err := open(0)
	if err != nil {
		return nil, 0, err
	}
	created, ok := watch.CreatedRevision(live)
	if !ok {
		return live, 0, nil
	}
	// The replay redelivers what the live watch received meanwhile.
	_ = live.Close()
	w, err := open(created + 1)
	if errors.Is(err, watch.ErrStartRevisionUnsupported) {
		w, err = open(0)
		return w, 0, err
	}
	return w, created + 1, err
}

// handleWatch returns a tool handler that creates a bounded watcher,
// collects events for up to the configured timeout, then returns them.
func handleWatch(watchSvc service.WatchServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		watchSvc, rerr := resolveWatch(ctx, watchSvc)
		if rerr != nil {
			return nil, rerr
		}
		key := mcp.ParseString(req, "key", "")
		if key == "" {
			return mcp.NewToolResultError("key is required"), nil
		}

		isPrefix := mcp.ParseBoolean(req, "prefix", false)
		startRevision := mcp.ParseInt64(req, "start_revision", 0)
		prevKV := mcp.ParseBoolean(req, "prev_kv", false)
		timeoutSec := mcp.ParseFloat64(req, "timeout_seconds", 0)

		timeout := defaultWatchTimeout
		if timeoutSec > 0 {
			timeout = time.Duration(timeoutSec * float64(time.Second))
		}

		// open creates the watcher. WithProgressNotify only matters alongside a
		// start revision — it is what lets startReplay report a Revision this
		// handler can trust even when the replay delivered zero events (see
		// the package doc comment above and pkg/watch.Hub.startReplay).
		open := func(startRevision int64) (watch.Watcher, error) {
			var opts []watch.WatchOption
			if startRevision > 0 {
				opts = append(opts, watch.WithStartRevision(startRevision), watch.WithProgressNotify())
			}
			if prevKV {
				opts = append(opts, watch.WithPrevKV())
			}
			if isPrefix {
				return watchSvc.WatchPrefix(ctx, key, opts...)
			}
			return watchSvc.Watch(ctx, key, opts...)
		}

		var w watch.Watcher
		var err error
		if startRevision > 0 {
			w, err = open(startRevision)
		} else {
			w, startRevision, err = openWatchAtCurrent(open)
		}
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_watch", Err: err}
		}
		defer func() {
			_ = w.Close()
		}()

		// Collect events for the bounded duration.
		collectCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()

		var events []watchEventJSON
		var lastRevision int64

	collectLoop:
		for {
			select {
			case <-collectCtx.Done():
				break collectLoop
			case resp, ok := <-w.Events():
				if !ok {
					// The hub closes Events() without a final response when it
					// evicts a watcher mid-collection (e.g. compaction races
					// past an in-progress start-revision replay — see
					// hub.startReplay). Surface that as a tool failure rather
					// than silently returning a truncated snapshot as if
					// nothing happened; the SDK client (transport_watch.go)
					// classifies this the same way it classifies the
					// synchronous watchSvc.Watch/WatchPrefix failure below.
					if wErr := w.Err(); wErr != nil {
						return nil, &ToolError{Tool: "qrdb_watch", Err: wErr}
					}
					break collectLoop
				}
				// Only credit Revision from a response that proves delivery: an
				// event batch's own Revision, or the post-replay Progress
				// watermark. Created's Revision is the replay's intended upper
				// bound, not a delivery watermark (#210) — crediting it here is
				// exactly the defect this handler exists to not have.
				if resp.Progress || len(resp.Events) > 0 {
					if resp.Revision > lastRevision {
						lastRevision = resp.Revision
					}
				}
				for _, evt := range resp.Events {
					if evt == nil {
						continue
					}
					we := watchEventJSON{
						Type: watchEventTypeName(evt.Type),
					}
					if evt.Kv != nil {
						kvData, _ := json.Marshal(evt.Kv)
						we.Kv = kvData
					}
					if evt.PrevKv != nil {
						prevData, _ := json.Marshal(evt.PrevKv)
						we.PrevKv = prevData
					}
					events = append(events, we)
				}
			}
		}

		if events == nil {
			events = []watchEventJSON{}
		}

		result := watchResult{
			Events:   events,
			Revision: lastRevision,
			WatchID:  w.WatchID(),
		}
		if startRevision > 0 {
			result.NextRevision = max(startRevision, lastRevision+1)
		}

		data, jsonErr := json.Marshal(result)
		if jsonErr != nil {
			return nil, &ToolError{Tool: "qrdb_watch", Err: jsonErr}
		}

		return mcp.NewToolResultText(string(data)), nil
	}
}

// watchEventTypeNames maps EventType to string names for O(1) dispatch.
var watchEventTypeNames = map[watch.EventType]string{
	watch.EventPut:    "PUT",
	watch.EventDelete: "DELETE",
}

// watchEventTypeName returns the string name for a watch event type.
func watchEventTypeName(t watch.EventType) string {
	if name, ok := watchEventTypeNames[t]; ok {
		return name
	}
	return "UNKNOWN"
}
