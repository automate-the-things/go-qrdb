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
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ---------------------------------------------------------------------------
// start-revision threading
// ---------------------------------------------------------------------------

// TestTransport_Watch_StartRevisionQueryParam verifies WatchOptions.StartRevision
// is threaded onto the ?start-revision= query parameter of the /watch request.
func TestTransport_Watch_StartRevisionQueryParam(t *testing.T) {
	var gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Fatal("recorder must support flushing")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher.Flush()
		// No frames: the client reads until the connection closes.
	}))
	defer srv.Close()

	rt := newWiredTransport(srv)
	defer func() { _ = rt.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ch, err := rt.Watch(ctx, "mykey", transport.WatchOptions{StartRevision: 42})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	// Drain until the goroutine notices the closed body and exits.
	for range ch {
	}

	if gotQuery == "" {
		t.Fatal("server never received a request")
	}
	values, err := url.ParseQuery(gotQuery)
	if err != nil {
		t.Fatalf("ParseQuery(%q): %v", gotQuery, err)
	}
	if got := values.Get("start-revision"); got != "42" {
		t.Fatalf("start-revision = %q, want %q (query: %s)", got, "42", gotQuery)
	}
	if got := values.Get("key"); got != "mykey" {
		t.Fatalf("key = %q, want %q", got, "mykey")
	}
}

// ---------------------------------------------------------------------------
// watch.ErrCompacted classification
// ---------------------------------------------------------------------------

// TestTransport_Watch_ErrCompactedClassified verifies a synchronous 416
// response (mapHTTPError's mapping for watch.ErrCompacted) whose JSON body
// carries the server-side sentinel text is classified into a typed
// transport.WatchCompactedError, not left as an opaque RequestError.
func TestTransport_Watch_ErrCompactedClassified(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		_, _ = w.Write([]byte(`{"error":"qrdb/watch: required start revision has been compacted"}`))
	}))
	defer srv.Close()

	rt := newWiredTransport(srv)
	defer func() { _ = rt.Close() }()

	_, err := rt.Watch(context.Background(), "mykey", transport.WatchOptions{StartRevision: 1})
	if err == nil {
		t.Fatal("expected an error")
	}

	var wce *transport.WatchCompactedError
	if !errors.As(err, &wce) {
		t.Fatalf("Watch() error = %T (%v), want *transport.WatchCompactedError", err, err)
	}
}

// TestTransport_Watch_ErrStartRevisionUnsupportedClassified mirrors the
// above for the 501 / ErrStartRevisionUnsupported condition.
func TestTransport_Watch_ErrStartRevisionUnsupportedClassified(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotImplemented)
		_, _ = w.Write([]byte(`{"error":"qrdb/watch: start revision replay is not supported by this store"}`))
	}))
	defer srv.Close()

	rt := newWiredTransport(srv)
	defer func() { _ = rt.Close() }()

	_, err := rt.WatchPrefix(context.Background(), "prefix/", transport.WatchOptions{StartRevision: 1})
	if err == nil {
		t.Fatal("expected an error")
	}

	var wsue *transport.WatchStartRevisionUnsupportedError
	if !errors.As(err, &wsue) {
		t.Fatalf("WatchPrefix() error = %T (%v), want *transport.WatchStartRevisionUnsupportedError", err, err)
	}
}

// ---------------------------------------------------------------------------
// Mid-stream cancellation propagation (server already emits a Canceled frame
// — see handlers_watch.go's mid-stream fix; the client only needs to relay
// Canceled/CancelReason verbatim, which readSSEWatchResponses already does).
// ---------------------------------------------------------------------------

// TestTransport_Watch_MidStreamCancelPropagated verifies a terminal SSE
// frame with canceled:true/cancel_reason set (as the server now emits when
// the hub evicts a watcher mid-replay) reaches the channel with Err()
// classifying to the typed compacted error.
func TestTransport_Watch_MidStreamCancelPropagated(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher := w.(http.Flusher)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`data: {"watch_id":1,"events":[],"revision":0,"canceled":true,"cancel_reason":"qrdb/watch: required start revision has been compacted"}` + "\n"))
		flusher.Flush()
	}))
	defer srv.Close()

	rt := newWiredTransport(srv)
	defer func() { _ = rt.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ch, err := rt.Watch(ctx, "mykey", transport.WatchOptions{StartRevision: 1})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	resp, ok := <-ch
	if !ok {
		t.Fatal("channel closed without a response")
	}
	if !resp.Canceled {
		t.Fatalf("resp.Canceled = false, want true: %+v", resp)
	}

	var wce *transport.WatchCompactedError
	if !errors.As(resp.Err(), &wce) {
		t.Fatalf("resp.Err() = %T (%v), want *transport.WatchCompactedError", resp.Err(), resp.Err())
	}
}

// TestTransport_Watch_StreamOutlivesClientTimeout holds a watch stream open
// past the client's Timeout. The client's Timeout must not end the stream:
// only the caller's context does, and then the channel closes with no
// Canceled response. Before the fix, the Timeout cut the stream off as a read
// error. A replay whose caller deadline equalled that Timeout (the CLI's
// --timeout) then sometimes ended with "watch canceled: watch stream read"
// after its last event.
func TestTransport_Watch_StreamOutlivesClientTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher := w.(http.Flusher)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`data: {"watch_id":1,"events":[{"type":"PUT","kv":{"key":"bXlrZXk=","value":"djE="}}],"revision":2}` + "\n"))
		flusher.Flush()
		<-r.Context().Done()
	}))
	defer srv.Close()

	rt := newWiredTransport(srv)
	rt.client.Timeout = 100 * time.Millisecond
	defer func() { _ = rt.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch, err := rt.Watch(ctx, "mykey", transport.WatchOptions{StartRevision: 1})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	resp, ok := <-ch
	if !ok || resp.Canceled || len(resp.Events) != 1 {
		t.Fatalf("first response = %+v (ok=%v), want one event", resp, ok)
	}

	select {
	case resp, ok := <-ch:
		t.Fatalf("stream ended at the client Timeout: %+v (ok=%v), want it open until the caller cancels", resp, ok)
	case <-time.After(5 * rt.client.Timeout):
	}

	cancel()
	select {
	case resp, ok := <-ch:
		if ok {
			t.Fatalf("after the caller canceled: got %+v, want the channel closed with no response", resp)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("channel not closed after the caller canceled")
	}
}

// TestTransport_Watch_HeaderWaitBoundedByClientTimeout shows that the client's
// Timeout still bounds the wait for a watch's response headers. A server that
// never answers fails the watch with a *watchHeaderTimeoutError, even though
// the caller's context has no deadline.
func TestTransport_Watch_HeaderWaitBoundedByClientTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()

	rt := newWiredTransport(srv)
	rt.client.Timeout = 100 * time.Millisecond
	defer func() { _ = rt.Close() }()

	// The context has no deadline, so only the client's Timeout bounds the
	// watch; its cancel, deferred after srv.Close, runs first, so a watch
	// the Timeout failed to bound releases the stalled handler and the
	// server's teardown does not wait on it.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		_, err := rt.Watch(ctx, "mykey", transport.WatchOptions{})
		done <- err
	}()

	select {
	case err := <-done:
		var hte *watchHeaderTimeoutError
		if !errors.As(err, &hte) {
			t.Fatalf("Watch error = %T (%v), want *watchHeaderTimeoutError", err, err)
		}
		if hte.After != rt.client.Timeout {
			t.Fatalf("watchHeaderTimeoutError.After = %v, want %v", hte.After, rt.client.Timeout)
		}
		assertWatchTimeoutClassified(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Watch still waiting for headers well past the client Timeout")
	}
}

// assertWatchTimeoutClassified fails unless err, as Watch returns it, is a
// *transport.RequestError that the standard checks see as a timeout: a
// net.Error whose Timeout() reports true, and context.DeadlineExceeded.
func assertWatchTimeoutClassified(t *testing.T, err error) {
	t.Helper()
	var re *transport.RequestError
	if !errors.As(err, &re) {
		t.Fatalf("Watch error = %T (%v), want a *transport.RequestError", err, err)
	}
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("Watch error = %T (%v), want a net.Error whose Timeout() reports true", err, err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Watch error = %T (%v), want errors.Is context.DeadlineExceeded", err, err)
	}
}

// TestTransport_Watch_ErrorBodyBoundedByClientTimeout answers a watch with
// the headers of a 503 and then stalls its body: the client's Timeout
// still bounds the read of the error body, so the watch fails to open with
// a timeout rather than blocking a caller whose context has no deadline.
func TestTransport_Watch_ErrorBodyBoundedByClientTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":`))
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer srv.Close()

	rt := newWiredTransport(srv)
	rt.client.Timeout = 100 * time.Millisecond
	defer func() { _ = rt.Close() }()

	// The context has no deadline, so only the client's Timeout bounds the
	// watch; its cancel, deferred after srv.Close, runs first, so a watch
	// the Timeout failed to bound releases the stalled handler and the
	// server's teardown does not wait on it.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		_, err := rt.Watch(ctx, "mykey", transport.WatchOptions{})
		done <- err
	}()

	select {
	case err := <-done:
		var hte *watchHeaderTimeoutError
		if !errors.As(err, &hte) {
			t.Fatalf("Watch error = %T (%v), want *watchHeaderTimeoutError", err, err)
		}
		assertWatchTimeoutClassified(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Watch still reading a stalled error body well past the client Timeout")
	}
}
