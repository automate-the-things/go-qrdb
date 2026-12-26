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

package quic

import (
	"context"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestE2E_Watch_HappyPath exercises the single-shot watch round-trip path.
// The harness server returns one StatusOK WatchResponse and then closes the
// stream — the SDK's reader goroutine receives the event, propagates it on
// the channel, then exits when the read EOF arrives.
func TestE2E_Watch_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("watch.Watch", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.WatchResponse{
			WatchId:  1,
			Revision: 5,
			Events: []*pb.Event{
				{
					Type: pb.EventType_EVENT_PUT,
					Kv:   &pb.KeyValue{Key: []byte("k"), Value: []byte("v"), Version: 1},
				},
			},
		})
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ch, err := tr.Watch(ctx, "k", transport.WatchOptions{})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	select {
	case resp, ok := <-ch:
		if !ok {
			t.Fatalf("channel closed without event")
		}
		if len(resp.Events) != 1 || resp.Revision != 5 {
			t.Fatalf("resp = %+v", resp)
		}
	case <-ctx.Done():
		t.Fatalf("timeout waiting for watch event")
	}
}

// TestE2E_Watch_Canceled exercises the canceled-response branch in
// readWatchResponses where the server reports cancel=true and the reader
// exits the loop.
func TestE2E_Watch_Canceled(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("watch.Watch", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.WatchResponse{
			WatchId: 1, Canceled: true, CancelReason: "shutdown",
		})
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ch, err := tr.Watch(ctx, "k", transport.WatchOptions{})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	resp, ok := <-ch
	if !ok {
		t.Fatalf("channel closed without event")
	}
	if !resp.Canceled || resp.CancelReason != "shutdown" {
		t.Fatalf("resp = %+v", resp)
	}
}

// TestE2E_Watch_NonOKStatus exercises the non-OK status branch in
// readWatchResponses where the server returns an error status and the
// reader emits a single Canceled response.
func TestE2E_Watch_NonOKStatus(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("watch.Watch", func(_ []byte) (uint16, []byte) {
		return wire.StatusError, []byte("watch failed")
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ch, err := tr.Watch(ctx, "k", transport.WatchOptions{})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	resp, ok := <-ch
	if !ok {
		t.Fatalf("channel closed without event")
	}
	if !resp.Canceled || resp.CancelReason != "watch failed" {
		t.Fatalf("resp = %+v", resp)
	}
}

// ---------------------------------------------------------------------------
// start_revision threading
// ---------------------------------------------------------------------------

// TestE2E_Watch_StartRevisionThreaded verifies WatchOptions.StartRevision is
// encoded onto the wire pb.WatchRequest.start_revision field.
func TestE2E_Watch_StartRevisionThreaded(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("watch.Watch", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.WatchResponse{WatchId: 1, Revision: 1})
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ch, err := tr.Watch(ctx, "k", transport.WatchOptions{StartRevision: 42})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	if _, ok := <-ch; !ok {
		t.Fatal("channel closed without event")
	}

	rec := srv.LastRequest("watch.Watch")
	if rec == nil {
		t.Fatal("server never received a watch.Watch request")
	}
	var req pb.WatchRequest
	if err := proto.Unmarshal(rec.Payload, &req); err != nil {
		t.Fatalf("unmarshal request: %v", err)
	}
	if req.GetStartRevision() != 42 {
		t.Fatalf("StartRevision = %d, want 42", req.GetStartRevision())
	}
}

// ---------------------------------------------------------------------------
// Context cancellation must unblock a pending read promptly
// ---------------------------------------------------------------------------

// TestE2E_Watch_ContextCancel_ClosesChannelPromptly exercises the fix in
// watchStream that ties the QUIC stream's read side to ctx via
// stream.CancelRead: without it, a caller cancellation while
// readWatchResponses is blocked in wire.ReadResponse (the server holding the
// stream open with no response yet — the ordinary state while waiting for
// the next watch event) would leave the reader goroutine, and the returned
// channel, hanging until the server independently closed the connection.
func TestE2E_Watch_ContextCancel_ClosesChannelPromptly(t *testing.T) {
	srv, tr := startE2EServer(t)

	block := make(chan struct{})
	t.Cleanup(func() { close(block) })
	srv.SetResponder("watch.Watch", func(_ []byte) (uint16, []byte) {
		<-block // never respond during the test; simulates an idle watch stream.
		return wire.StatusOK, nil
	})

	// Cancel only once the client reader has passed its ctx.Done() check
	// and is committed to the blocking wire.ReadResponse, so this exercises
	// unblocking an in-flight read (stream.CancelRead) rather than the
	// pre-read ctx.Done() check at the top of the loop.
	reading := make(chan struct{})
	var readingOnce sync.Once
	ctx, cancel := context.WithCancel(context.Background())
	// Only this watch's reader trips the barrier: a reader left over from
	// an earlier watch passes its own context and is ignored.
	hook := func(readerCtx context.Context) {
		if readerCtx != ctx {
			return
		}
		readingOnce.Do(func() { close(reading) })
	}
	beforeWatchRead.Store(&hook)
	t.Cleanup(func() { beforeWatchRead.Store(nil) })

	ch, err := tr.Watch(ctx, "k", transport.WatchOptions{})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	select {
	case <-reading:
	case <-time.After(3 * time.Second):
		t.Fatal("client reader never reached the blocking read")
	}
	cancel()

	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("expected the channel to close, not deliver a response")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("channel did not close promptly after context cancellation")
	}
}
