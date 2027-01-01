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

package grpc

import (
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	googlegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	grpcpkg "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ---------------------------------------------------------------------------
// fakeWatchServicer
// ---------------------------------------------------------------------------

// fakeWatchServicer implements service.WatchServicer, capturing the
// resolved watch.WatchOptions of the last Watch/WatchPrefix call and
// returning a caller-supplied watcher (or error).
type fakeWatchServicer struct {
	watcher    watch.Watcher
	err        error
	lastOpts   watch.WatchOptions
	lastPrefix bool
}

func (f *fakeWatchServicer) Watch(_ context.Context, _ string, opts ...watch.WatchOption) (watch.Watcher, error) {
	f.lastOpts = watch.ApplyWatchOptions(opts)
	f.lastPrefix = false
	if f.err != nil {
		return nil, f.err
	}
	return f.watcher, nil
}

func (f *fakeWatchServicer) WatchPrefix(_ context.Context, _ string, opts ...watch.WatchOption) (watch.Watcher, error) {
	f.lastOpts = watch.ApplyWatchOptions(opts)
	f.lastPrefix = true
	if f.err != nil {
		return nil, f.err
	}
	return f.watcher, nil
}

func (f *fakeWatchServicer) WatchEntity(_ context.Context, _ *service.WatchEntityRequest) (<-chan service.WatchEntityEvent, error) {
	return nil, nil
}

func (f *fakeWatchServicer) WatchEntityType(_ context.Context, _ *service.WatchEntityTypeRequest) (<-chan service.WatchEntityEvent, error) {
	return nil, nil
}

// fakeWatcher implements watch.Watcher over a caller-supplied channel plus a
// terminal error observable after the channel closes (mirroring pkg/watch's
// contract: Events() closes, then Err() reports why).
type fakeWatcher struct {
	ch  chan watch.WatchResponse
	id  int64
	err error
}

func (w *fakeWatcher) Events() <-chan watch.WatchResponse { return w.ch }
func (w *fakeWatcher) WatchID() int64                     { return w.id }
func (w *fakeWatcher) Close() error                       { return nil }
func (w *fakeWatcher) Err() error                         { return w.err }

// ---------------------------------------------------------------------------
// Server / transport harness
// ---------------------------------------------------------------------------

func startWatchTestServer(t *testing.T, watchSvc service.WatchServicer) (string, func()) {
	t.Helper()
	srv := googlegrpc.NewServer()
	grpcpkg.RegisterService(srv, nil, nil, grpcpkg.WithRegisterWatch(watchSvc))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	return lis.Addr().String(), func() { srv.Stop() }
}

func connectWatchTransport(t *testing.T, addr string) (*Transport, func()) {
	t.Helper()
	conn, err := googlegrpc.NewClient(addr, googlegrpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	tr := &Transport{
		config: &transport.Config{Address: addr},
		conn:   conn,
		client: pb.NewQRDBServiceClient(conn),
	}
	return tr, func() { _ = conn.Close() }
}

// ---------------------------------------------------------------------------
// start-revision threading
// ---------------------------------------------------------------------------

// TestTransport_Watch_StartRevisionThreaded verifies WatchOptions.StartRevision
// reaches the service layer as watch.WithStartRevision over the wire.
func TestTransport_Watch_StartRevisionThreaded(t *testing.T) {
	ch := make(chan watch.WatchResponse)
	close(ch)
	svc := &fakeWatchServicer{watcher: &fakeWatcher{ch: ch, id: 1}}

	addr, stop := startWatchTestServer(t, svc)
	defer stop()
	tr, cleanup := connectWatchTransport(t, addr)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	out, err := tr.Watch(ctx, "mykey", transport.WatchOptions{StartRevision: 42})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	for range out {
	}

	if svc.lastOpts.StartRevision != 42 {
		t.Fatalf("StartRevision = %d, want 42", svc.lastOpts.StartRevision)
	}
	if svc.lastPrefix {
		t.Fatal("expected the exact-key path, not prefix")
	}
}

// TestTransport_WatchPrefix_StartRevisionThreaded mirrors the above for
// WatchPrefix.
func TestTransport_WatchPrefix_StartRevisionThreaded(t *testing.T) {
	ch := make(chan watch.WatchResponse)
	close(ch)
	svc := &fakeWatchServicer{watcher: &fakeWatcher{ch: ch, id: 1}}

	addr, stop := startWatchTestServer(t, svc)
	defer stop()
	tr, cleanup := connectWatchTransport(t, addr)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	out, err := tr.WatchPrefix(ctx, "prefix/", transport.WatchOptions{StartRevision: 7})
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	for range out {
	}

	if svc.lastOpts.StartRevision != 7 {
		t.Fatalf("StartRevision = %d, want 7", svc.lastOpts.StartRevision)
	}
	if !svc.lastPrefix {
		t.Fatal("expected the prefix path")
	}
}

// TestTransport_WatchPrefix_WholeKeyspace pins that an empty prefix, and one of
// only 0xff bytes, open a prefix watch: a request without a range end is an
// exact-key watch.
func TestTransport_WatchPrefix_WholeKeyspace(t *testing.T) {
	for _, prefix := range []string{"", "\xff\xff"} {
		t.Run(strconv.Quote(prefix), func(t *testing.T) {
			ch := make(chan watch.WatchResponse)
			close(ch)
			svc := &fakeWatchServicer{watcher: &fakeWatcher{ch: ch, id: 1}}

			addr, stop := startWatchTestServer(t, svc)
			defer stop()
			tr, cleanup := connectWatchTransport(t, addr)
			defer cleanup()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			out, err := tr.WatchPrefix(ctx, prefix, transport.WatchOptions{})
			if err != nil {
				t.Fatalf("WatchPrefix: %v", err)
			}
			for range out {
			}

			if !svc.lastPrefix {
				t.Fatal("the server ran an exact-key watch, want a prefix watch")
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Mid-stream cancellation: watch.ErrCompacted surfaced as a status error by
// the server (see errors.go's mapServiceError) must be captured by
// readGRPCWatchResponses and synthesized into a terminal Canceled response,
// not silently dropped.
// ---------------------------------------------------------------------------

func TestTransport_Watch_MidStreamCompacted(t *testing.T) {
	ch := make(chan watch.WatchResponse)
	close(ch) // Events() already closed, as the hub leaves it post-eviction.
	svc := &fakeWatchServicer{watcher: &fakeWatcher{ch: ch, id: 5, err: watch.ErrCompacted}}

	addr, stop := startWatchTestServer(t, svc)
	defer stop()
	tr, cleanup := connectWatchTransport(t, addr)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	out, err := tr.Watch(ctx, "mykey", transport.WatchOptions{StartRevision: 1})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	resp, ok := <-out
	if !ok {
		t.Fatal("channel closed without a terminal response")
	}
	if !resp.Canceled {
		t.Fatalf("resp.Canceled = false, want true: %+v", resp)
	}

	var wce *transport.WatchCompactedError
	if !errors.As(resp.Err(), &wce) {
		t.Fatalf("resp.Err() = %T (%v), want *transport.WatchCompactedError", resp.Err(), resp.Err())
	}
}

// A watch the server ends because its consumer fell behind delivers a
// terminal response carrying that reason, although the RPC's status is
// CANCELLED, the status a caller's own cancellation also ends it with.
func TestTransport_Watch_FellBehind(t *testing.T) {
	ch := make(chan watch.WatchResponse)
	close(ch)
	const reason = "watch consumer fell behind"
	svc := &fakeWatchServicer{watcher: &fakeWatcher{ch: ch, id: 5, err: &service.WatchCanceledError{Reason: reason}}}

	addr, stop := startWatchTestServer(t, svc)
	defer stop()
	tr, cleanup := connectWatchTransport(t, addr)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	out, err := tr.Watch(ctx, "mykey", transport.WatchOptions{})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	resp, ok := <-out
	if !ok {
		t.Fatal("channel closed without a terminal response")
	}
	var canceled *transport.WatchCanceledError
	if !errors.As(resp.Err(), &canceled) || !strings.Contains(canceled.Reason, reason) {
		t.Fatalf("resp.Err() = %T (%v), want *transport.WatchCanceledError with %q", resp.Err(), resp.Err(), reason)
	}
	if resp, ok = <-out; ok {
		t.Fatalf("a response followed the terminal one: %+v", resp)
	}
}

// A watch the caller's own context ends closes without a terminal response.
func TestTransport_Watch_CallerCancels(t *testing.T) {
	ch := make(chan watch.WatchResponse, 1)
	ch <- watch.WatchResponse{WatchID: 5, Revision: 1}
	svc := &fakeWatchServicer{watcher: &fakeWatcher{ch: ch, id: 5}}

	addr, stop := startWatchTestServer(t, svc)
	defer stop()
	tr, cleanup := connectWatchTransport(t, addr)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	out, err := tr.Watch(ctx, "mykey", transport.WatchOptions{})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	if resp, ok := <-out; !ok || resp.Canceled {
		t.Fatalf("first response = %+v (open %v), want the live one", resp, ok)
	}
	cancel()
	if resp, ok := <-out; ok {
		t.Fatalf("a canceled watch delivered %+v, want only its channel closed", resp)
	}
}
