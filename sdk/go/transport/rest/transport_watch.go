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

package rest

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion.
var _ transport.WatchClient = (*Transport)(nil)

// ---------------------------------------------------------------------------
// Wire types for watch SSE communication
// ---------------------------------------------------------------------------

// watchWireEvent matches the JSON shape of a single event within an SSE
// data frame from the REST server's watch handler.
type watchWireEvent struct {
	Type   string              `json:"type"`
	Kv     *mvccKVWireResponse `json:"kv,omitempty"`
	PrevKv *mvccKVWireResponse `json:"prev_kv,omitempty"`
}

// watchWireResponse matches the JSON shape of an SSE data frame from the
// REST server's watch handler.
type watchWireResponse struct {
	WatchID         int64             `json:"watch_id"`
	Events          []*watchWireEvent `json:"events"`
	Revision        int64             `json:"revision"`
	CompactRevision int64             `json:"compact_revision,omitempty"`
	Canceled        bool              `json:"canceled,omitempty"`
	CancelReason    string            `json:"cancel_reason,omitempty"`
}

// watchEventTypeStringMap converts the REST server's string event types
// to transport EventType values.
var watchEventTypeStringMap = map[string]transport.EventType{
	"PUT":    transport.EventPut,
	"DELETE": transport.EventDelete,
}

// ---------------------------------------------------------------------------
// WatchClient implementation
// ---------------------------------------------------------------------------

// Watch creates a watcher that delivers events for the specified key.
// Maps to GET /watch?key=X with SSE streaming. Returns a channel of
// WatchResponse that is closed when the watch ends. The caller must
// cancel the context to stop watching.
func (t *Transport) Watch(ctx context.Context, key string, opts transport.WatchOptions) (<-chan transport.WatchResponse, error) {
	return t.watchSSE(ctx, key, false, opts)
}

// WatchPrefix creates a watcher that delivers events for all keys
// matching the given prefix. Maps to GET /watch?key=X&prefix=true
// with SSE streaming.
func (t *Transport) WatchPrefix(ctx context.Context, prefix string, opts transport.WatchOptions) (<-chan transport.WatchResponse, error) {
	return t.watchSSE(ctx, prefix, true, opts)
}

// watchSSE opens an HTTP GET connection to the watch endpoint and spawns
// a goroutine that reads SSE data frames, decodes them, and sends
// transport.WatchResponse values to the returned channel. The channel
// is closed when the context is canceled, the server closes the
// connection, or the watcher is canceled.
func (t *Transport) watchSSE(ctx context.Context, key string, isPrefix bool, opts transport.WatchOptions) (<-chan transport.WatchResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	params := url.Values{}
	params.Set("key", key)
	if isPrefix {
		params.Set("prefix", "true")
	}
	if opts.StartRevision > 0 {
		params.Set("start-revision", strconv.FormatInt(opts.StartRevision, 10))
	}
	if opts.PrevKV {
		params.Set("prev-kv", "true")
	}

	reqURL := t.baseURL + "/watch?" + params.Encode()

	// A watch is a stream that only the caller's context ends. The client's
	// Timeout bounds a request through to the end of its body, so on the
	// stream it would cut a live watch off mid-stream as a read error. When
	// the caller's deadline equals that Timeout (the CLI sets both from
	// --timeout), the two timers race. If the client's ran first, the
	// reader saw a read error while ctx still looked live, and a replay
	// that had delivered every event ended as "watch canceled: watch stream
	// read". The stream therefore goes through a client with no Timeout,
	// and the Timeout bounds only the wait for the response headers.
	streamCtx, cancelStream := context.WithCancel(ctx)

	httpReq, err := http.NewRequestWithContext(streamCtx, http.MethodGet, reqURL, nil)
	if err != nil {
		cancelStream()
		return nil, &transport.RequestError{Method: "Watch", Err: err}
	}
	httpReq.Header.Set("Accept", "text/event-stream")

	resp, err := t.doWatchStream(httpReq, cancelStream)
	if err != nil {
		cancelStream()
		return nil, &transport.RequestError{Method: "Watch", Err: err}
	}

	if resp.StatusCode != http.StatusOK {
		defer cancelStream()
		defer func() { _ = resp.Body.Close() }()
		return nil, transport.ClassifyWatchError(t.decodeErrorResponse("Watch", resp))
	}

	ch := make(chan transport.WatchResponse, 16)
	go func() {
		defer cancelStream()
		readSSEWatchResponses(streamCtx, resp, ch)
	}()

	return ch, nil
}

// doWatchStream sends a watch request through a copy of the client with no
// Timeout, so the response body (the stream) lives until the request's
// context ends. The client's Timeout, when set, still bounds the wait for
// the response headers: past it, cancelStream ends the request and the
// watch fails to open with a *WatchHeaderTimeoutError.
func (t *Transport) doWatchStream(req *http.Request, cancelStream context.CancelFunc) (*http.Response, error) {
	streamClient := *t.client
	timeout := streamClient.Timeout
	streamClient.Timeout = 0
	if timeout <= 0 {
		return streamClient.Do(req)
	}

	headerTimer := time.AfterFunc(timeout, cancelStream)
	resp, err := streamClient.Do(req)
	if headerTimer.Stop() {
		return resp, err
	}
	// The timer fired: the request's context is canceled, so even a
	// response that arrived just before it has a body that can no longer be
	// read.
	if err == nil {
		_ = resp.Body.Close()
	}
	return nil, &WatchHeaderTimeoutError{After: timeout}
}

// WatchHeaderTimeoutError reports that a watch request got no response
// headers within the client's Timeout.
type WatchHeaderTimeoutError struct {
	// After is the client Timeout that elapsed.
	After time.Duration
}

func (e *WatchHeaderTimeoutError) Error() string {
	return "no watch response headers within " + e.After.String()
}

// Timeout reports true, so a caller testing net.Error-style Timeout() sees
// this as a timeout.
func (e *WatchHeaderTimeoutError) Timeout() bool { return true }

// maxSSEWatchLine bounds one SSE line of a watch stream: one revision's
// events, which a transaction of many keys can make megabytes long.
const maxSSEWatchLine = 256 << 20

// readSSEWatchResponses reads SSE data frames from the HTTP response
// body in a loop, decodes them as JSON watchWireResponse, and sends
// the converted transport.WatchResponse to the channel. The loop
// terminates when the context is canceled, the response body is
// closed, or a read error occurs. The channel is always closed on exit.
func readSSEWatchResponses(ctx context.Context, resp *http.Response, ch chan<- transport.WatchResponse) {
	defer close(ch)
	defer func() { _ = resp.Body.Close() }()

	scanner := bufio.NewScanner(resp.Body)
	// One SSE line is one server response: every event of one revision, a
	// transaction's included, so a line may be far past bufio's 64 KiB.
	scanner.Buffer(make([]byte, 0, 64*1024), maxSSEWatchLine)

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		if !scanner.Scan() {
			if err := scanner.Err(); err != nil && ctx.Err() == nil {
				// A line past the limit, or a broken read: the watch ends
				// with the reason, never silently mid-revision.
				select {
				case ch <- transport.WatchResponse{Canceled: true, CancelReason: "watch stream read: " + err.Error()}:
				case <-ctx.Done():
				}
			}
			return
		}

		line := scanner.Text()

		// SSE format: "data: {json}\n"
		if !strings.HasPrefix(line, "data: ") {
			continue
		}

		jsonData := strings.TrimPrefix(line, "data: ")

		var wireResp watchWireResponse
		if err := json.Unmarshal([]byte(jsonData), &wireResp); err != nil {
			select {
			case ch <- transport.WatchResponse{
				Canceled:     true,
				CancelReason: (&jsonDecodeError{Err: err}).Error(),
			}:
			case <-ctx.Done():
			}
			return
		}

		events := make([]*transport.WatchEvent, len(wireResp.Events))
		for i, we := range wireResp.Events {
			events[i] = &transport.WatchEvent{
				Type:   watchEventTypeStringMap[we.Type],
				Kv:     wireKVToTransport(we.Kv),
				PrevKv: wireKVToTransport(we.PrevKv),
			}
		}

		watchResp := transport.WatchResponse{
			WatchID:      wireResp.WatchID,
			Events:       events,
			Canceled:     wireResp.Canceled,
			CancelReason: wireResp.CancelReason,
			Revision:     wireResp.Revision,
		}

		select {
		case <-ctx.Done():
			return
		case ch <- watchResp:
		}

		if wireResp.Canceled {
			return
		}
	}
}
