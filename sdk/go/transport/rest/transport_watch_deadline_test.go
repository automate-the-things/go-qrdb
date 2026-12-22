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
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// stallingWatchServer answers /watch with the given frames, then holds the
// stream open (as an idle watch does) until the request or the server ends.
func stallingWatchServer(t *testing.T, frames []string, headerDelay time.Duration) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if headerDelay > 0 {
			select {
			case <-time.After(headerDelay):
			case <-r.Context().Done():
				return
			}
		}
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Error("response writer must support flushing")
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		for _, f := range frames {
			_, _ = fmt.Fprintf(w, "data: %s\n\n", f)
		}
		flusher.Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestTransport_Watch_CallerDeadlineEndsCleanly: a watch bounded by the
// caller's deadline ends with the channel closed and no Canceled response,
// even when the client's own Timeout is shorter than that deadline (the
// race behind go-qrdb#2822, where the client's timer won and the watch
// ended "watch canceled: ... Client.Timeout ... while reading body").
func TestTransport_Watch_CallerDeadlineEndsCleanly(t *testing.T) {
	srv := stallingWatchServer(t, []string{
		`{"watch_id":1,"revision":30,"events":[{"type":"PUT","kv":{"key":"YQ==","value":"cGE="}}]}`,
		`{"watch_id":1,"revision":31,"events":[{"type":"PUT","kv":{"key":"Yg==","value":"cGI="}}]}`,
	}, 0)

	rt := newWiredTransport(srv)
	rt.client.Timeout = 100 * time.Millisecond
	defer func() { _ = rt.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()

	ch, err := rt.WatchPrefix(ctx, "", transport.WatchOptions{})
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}

	events := 0
	for resp := range ch {
		if resp.Canceled {
			t.Fatalf("watch ended Canceled (%q), want a clean end at the caller's deadline", resp.CancelReason)
		}
		events += len(resp.Events)
	}
	if events != 2 {
		t.Fatalf("events = %d, want 2", events)
	}
	if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatalf("channel closed before the caller's deadline (ctx.Err = %v): the stream was ended by something else", ctx.Err())
	}
}

// TestTransport_Watch_HeaderWaitBoundedByClientTimeout: the client's
// Timeout still bounds the wait for the watch's response headers, so a
// server that never answers fails Watch with an error instead of hanging.
func TestTransport_Watch_HeaderWaitBoundedByClientTimeout(t *testing.T) {
	srv := stallingWatchServer(t, nil, 5*time.Second)

	rt := newWiredTransport(srv)
	rt.client.Timeout = 100 * time.Millisecond
	defer func() { _ = rt.Close() }()

	start := time.Now()
	ch, err := rt.Watch(context.Background(), "k", transport.WatchOptions{})
	if err == nil {
		for range ch {
		}
		t.Fatal("Watch succeeded against a server that never sent headers, want a timeout error")
	}
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("Watch error = %T (%v), want *transport.RequestError", err, err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Watch error = %v, want it to wrap context.Canceled from the header timeout", err)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("Watch took %s, want it bounded by the client's 100ms Timeout", elapsed)
	}
}
