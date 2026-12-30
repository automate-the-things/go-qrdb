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

// module_stream_test.go covers SPEC row module-quic-streaming (#2359): a
// capability module's server-streaming gRPC method, registered once through
// RegisterQUIC, delivers its messages over QUIC in the order it sends them,
// authorized by the same (qrdb.v1.permission) option gRPC and unix read.

package quic

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
)

// moduleWatchMethod reuses the full gRPC identity of the real
// qrdb.v1.QRDBService/Watch server-streaming RPC so its (qrdb.v1.permission)
// option ("watch:watch") resolves through the global proto registry, as a
// module's own compiled proto would; the Handler is hand-built and has
// nothing to do with the built-in watch.Watch frame method.
const moduleWatchMethod = "/qrdb.v1.QRDBService/Watch"

// streamingDesc builds a ServiceDesc whose one server-streaming method reads
// its WatchRequest, sends count WatchResponses numbered 1..count in
// Revision, then returns endErr. called flips when the Handler runs.
func streamingDesc(count int, endErr error, called *atomic.Bool) *grpc.ServiceDesc {
	return &grpc.ServiceDesc{
		ServiceName: "qrdb.v1.QRDBService",
		HandlerType: (*any)(nil),
		Streams: []grpc.StreamDesc{
			{
				StreamName:    "Watch",
				ServerStreams: true,
				Handler: func(_ any, stream grpc.ServerStream) error {
					called.Store(true)
					var req pb.WatchRequest
					if err := stream.RecvMsg(&req); err != nil {
						return err
					}
					if err := stream.RecvMsg(&pb.WatchRequest{}); !errors.Is(err, io.EOF) {
						return errors.New("a second RecvMsg must report io.EOF")
					}
					for i := 1; i <= count; i++ {
						resp := &pb.WatchResponse{Revision: int64(i), WatchId: int64(len(req.GetKey()))}
						if err := stream.SendMsg(resp); err != nil {
							return err
						}
					}
					return endErr
				},
			},
		},
	}
}

// handlerDesc builds a ServiceDesc whose one server-streaming method, under
// moduleWatchMethod's identity, runs handler.
func handlerDesc(handler func(any, grpc.ServerStream) error) *grpc.ServiceDesc {
	return &grpc.ServiceDesc{
		ServiceName: "qrdb.v1.QRDBService",
		HandlerType: (*any)(nil),
		Streams: []grpc.StreamDesc{
			{StreamName: "Watch", ServerStreams: true, Handler: handler},
		},
	}
}

// startModuleStreamServer starts a server carrying one streaming module
// whose method runs handler, and returns it with a client connection.
func startModuleStreamServer(t *testing.T, handler func(any, grpc.ServerStream) error) (*integrationEnv, *quicgo.Conn) {
	t.Helper()
	module := &grpcModule{desc: handlerDesc(handler), impl: struct{}{}}
	env := startIntegrationServer(t, &mockKVService{}, &mockAdminService{},
		WithServiceModules([]apimodule.ServiceModule{module}),
	)
	return env, env.dialServer(t)
}

// streamFrame is one frame a client read off a module stream.
type streamFrame struct {
	id      uint64
	status  uint16
	payload []byte
}

// readStream sends one request on a fresh stream and reads every frame until
// the server ends the stream, returning the frames in arrival order.
func readStream(t *testing.T, conn *quicgo.Conn, method string, requestID uint64, payload []byte) []streamFrame {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer func() { _ = stream.Close() }()
	if err := stream.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	if err := wire.WriteRequest(stream, method, "", requestID, payload); err != nil {
		t.Fatalf("write request: %v", err)
	}
	var frames []streamFrame
	for {
		id, st, body, err := wire.ReadResponse(stream)
		if errors.Is(err, io.EOF) {
			return frames
		}
		if err != nil {
			t.Fatalf("read frame %d: %v", len(frames), err)
		}
		frames = append(frames, streamFrame{id: id, status: st, payload: body})
	}
}

// TestModuleServerStreamDeliversOrderedMessages is the row's acceptance: a
// module's server-streaming method delivers its messages over QUIC, every
// one as a StatusOK frame carrying the request's ID, in the order the
// method sent them, and the stream then ends. Before the projection the
// method was skipped and the call answered StatusUnimplemented.
func TestModuleServerStreamDeliversOrderedMessages(t *testing.T) {
	const count = 50
	var called atomic.Bool
	module := &grpcModule{desc: streamingDesc(count, nil, &called), impl: struct{}{}}
	env := startIntegrationServer(t, &mockKVService{}, &mockAdminService{},
		WithServiceModules([]apimodule.ServiceModule{module}),
	)
	conn := env.dialServer(t)

	payload, err := proto.Marshal(&pb.WatchRequest{Key: []byte("widget")})
	if err != nil {
		t.Fatalf("marshal WatchRequest: %v", err)
	}
	frames := readStream(t, conn, moduleWatchMethod, 7, payload)

	if !called.Load() {
		t.Fatal("the module's streaming Handler was never invoked")
	}
	if len(frames) != count {
		t.Fatalf("got %d frames, want %d (first status %v)", len(frames), count, firstStatus(frames))
	}
	for i, f := range frames {
		if f.id != 7 || f.status != wire.StatusOK {
			t.Fatalf("frame %d = (id %d, %s), want (id 7, OK)", i, f.id, wire.StatusName(f.status))
		}
		var resp pb.WatchResponse
		if err := proto.Unmarshal(f.payload, &resp); err != nil {
			t.Fatalf("unmarshal frame %d: %v", i, err)
		}
		if resp.GetRevision() != int64(i+1) {
			t.Fatalf("frame %d carries message %d: messages arrived out of order", i, resp.GetRevision())
		}
		if resp.GetWatchId() != int64(len("widget")) {
			t.Fatalf("frame %d WatchId = %d: the request message did not reach the method", i, resp.GetWatchId())
		}
	}
}

// TestModuleServerStreamErrorEndsWithErrorFrame drives the error path: a
// method that fails after sending delivers what it sent, then one error
// frame, and the stream ends.
func TestModuleServerStreamErrorEndsWithErrorFrame(t *testing.T) {
	var called atomic.Bool
	module := &grpcModule{desc: streamingDesc(2, errors.New("widget feed broke"), &called), impl: struct{}{}}
	env := startIntegrationServer(t, &mockKVService{}, &mockAdminService{},
		WithServiceModules([]apimodule.ServiceModule{module}),
	)
	conn := env.dialServer(t)

	frames := readStream(t, conn, moduleWatchMethod, 3, nil)
	if len(frames) != 3 {
		t.Fatalf("got %d frames, want 2 messages and 1 error frame", len(frames))
	}
	for i, f := range frames[:2] {
		if f.status != wire.StatusOK {
			t.Fatalf("frame %d status = %s, want OK", i, wire.StatusName(f.status))
		}
	}
	if last := frames[2]; last.status == wire.StatusOK || last.id != 3 {
		t.Fatalf("last frame = (id %d, %s), want a non-OK frame for request 3", last.id, wire.StatusName(last.status))
	}
}

// TestModuleServerStreamRefusesCallerWithoutCredential: on an authenticating
// server a caller with no client certificate is refused StatusUnauthenticated
// before the streaming method runs, as for a module's unary method.
func TestModuleServerStreamRefusesCallerWithoutCredential(t *testing.T) {
	var called atomic.Bool
	module := &grpcModule{desc: streamingDesc(3, nil, &called), impl: struct{}{}}
	_, env := certlessMatrixEnv(t, WithServiceModules([]apimodule.ServiceModule{module}))
	conn := env.dialServer(t)

	frames := readStream(t, conn, moduleWatchMethod, 1, nil)
	if len(frames) != 1 || frames[0].status != wire.StatusUnauthenticated {
		t.Fatalf("frames = %d (first %v), want one StatusUnauthenticated frame", len(frames), firstStatus(frames))
	}
	if called.Load() {
		t.Fatal("a caller without a credential reached the module's streaming method")
	}
}

// TestNewServerPanicsWhenModuleStreamHasNoPermission: a server-streaming
// method whose descriptor carries no (qrdb.v1.permission) option fails
// construction, the same default-deny assertion unary methods get.
func TestNewServerPanicsWhenModuleStreamHasNoPermission(t *testing.T) {
	module := &grpcModule{
		impl: struct{}{},
		desc: &grpc.ServiceDesc{
			ServiceName: "testmodule.v1.WidgetService",
			HandlerType: (*any)(nil),
			Streams: []grpc.StreamDesc{
				{StreamName: "WatchWidgets", ServerStreams: true, Handler: func(any, grpc.ServerStream) error { return nil }},
			},
		},
	}
	bundle := generateIntegrationTLS(t)
	defer func() {
		msg, _ := recover().(string)
		if !strings.Contains(msg, "/testmodule.v1.WidgetService/WatchWidgets") || !strings.Contains(msg, "without a permission") {
			t.Fatalf("panic = %q, want the default-deny panic naming the method", msg)
		}
	}()
	_ = NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0",
		WithTLS(bundle.serverCfg),
		WithServiceModules([]apimodule.ServiceModule{module}),
	)
}

// TestModuleServerStreamDeclaredPublic: a server-streaming method the module
// declares through GRPCPublicMethodLister is registered public, like a
// unary one, even with no permission option.
func TestModuleServerStreamDeclaredPublic(t *testing.T) {
	const method = "/testmodule.v1.WidgetService/WatchWidgets"
	module := &grpcModule{
		impl:          struct{}{},
		publicMethods: []string{method},
		desc: &grpc.ServiceDesc{
			ServiceName: "testmodule.v1.WidgetService",
			HandlerType: (*any)(nil),
			Streams: []grpc.StreamDesc{
				{StreamName: "WatchWidgets", ServerStreams: true, Handler: func(any, grpc.ServerStream) error { return nil }},
			},
		},
	}
	bundle := generateIntegrationTLS(t)
	srv := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0",
		WithTLS(bundle.serverCfg),
		WithServiceModules([]apimodule.ServiceModule{module}),
	)
	t.Cleanup(srv.Stop)
	if !srv.methodPerms.IsPublic(method) {
		t.Fatal("a declared-public streaming method must be registered public")
	}
	if _, ok := srv.streamHandlers[method]; !ok {
		t.Fatal("a declared-public streaming method must be in the stream dispatch map")
	}
}

// firstStatus names the first frame's status, for failure messages.
func firstStatus(frames []streamFrame) string {
	if len(frames) == 0 {
		return "none"
	}
	return wire.StatusName(frames[0].status)
}

// TestModuleServerStreamPanicEndsUnderRequestID (#2505): a method that sends
// one message and then panics ends the call with an error frame carrying
// the request's own ID, the ID its OK frame carried, not zero.
func TestModuleServerStreamPanicEndsUnderRequestID(t *testing.T) {
	_, conn := startModuleStreamServer(t, func(_ any, stream grpc.ServerStream) error {
		if err := stream.SendMsg(&pb.WatchResponse{Revision: 1}); err != nil {
			return err
		}
		panic("widget feed exploded")
	})

	frames := readStream(t, conn, moduleWatchMethod, 9, nil)
	if len(frames) != 2 {
		t.Fatalf("got %d frames, want 1 message and 1 error frame", len(frames))
	}
	if f := frames[0]; f.id != 9 || f.status != wire.StatusOK {
		t.Fatalf("first frame = (id %d, %s), want (id 9, OK)", f.id, wire.StatusName(f.status))
	}
	if f := frames[1]; f.id != 9 || f.status != wire.StatusError {
		t.Fatalf("terminal frame = (id %d, %s), want (id 9, Error)", f.id, wire.StatusName(f.status))
	}
}

// TestModuleServerStreamOversizedErrorStillEndsWithErrorFrame (#2505): a
// method that sends a message and then fails with an error too large for a
// frame still ends the call with an error frame -- a bounded one under the
// same status -- rather than a clean end of stream the client would take
// for a complete result.
func TestModuleServerStreamOversizedErrorStillEndsWithErrorFrame(t *testing.T) {
	_, conn := startModuleStreamServer(t, func(_ any, stream grpc.ServerStream) error {
		if err := stream.SendMsg(&pb.WatchResponse{Revision: 1}); err != nil {
			return err
		}
		return errors.New(strings.Repeat("x", wire.MaxPayloadSize))
	})

	frames := readStream(t, conn, moduleWatchMethod, 4, nil)
	if len(frames) != 2 {
		t.Fatalf("got %d frames, want 1 message and 1 error frame", len(frames))
	}
	last := frames[1]
	if last.id != 4 || last.status == wire.StatusOK {
		t.Fatalf("terminal frame = (id %d, %s), want a non-OK frame for request 4", last.id, wire.StatusName(last.status))
	}
	if len(last.payload) > 1024 {
		t.Fatalf("terminal frame body is %d bytes, want the bounded fallback", len(last.payload))
	}
}

// openUndrainedStream sends one request for moduleWatchMethod on a fresh
// stream and returns the stream without reading it: a client that keeps its
// connection open but has stopped draining the call.
func openUndrainedStream(t *testing.T, conn *quicgo.Conn, requestID uint64) *quicgo.Stream {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	if err := wire.WriteRequest(stream, moduleWatchMethod, "", requestID, nil); err != nil {
		t.Fatalf("write request: %v", err)
	}
	return stream
}

// stopPromptly is how long Stop may take once an open module stream is the
// only thing in flight: well under quicStopGracePeriod, which a stream that
// held the drain would run out.
const stopPromptly = quicStopGracePeriod / 2

// stopAndTime runs Stop and fails the test if it ran out the grace period
// rather than returning promptly.
func stopAndTime(t *testing.T, srv *Server) {
	t.Helper()
	start := time.Now()
	srv.Stop()
	if elapsed := time.Since(start); elapsed >= stopPromptly {
		t.Fatalf("Stop took %v, want under %v: the open module stream held the drain", elapsed, stopPromptly)
	}
}

// TestModuleServerStreamStopInterruptsBlockedSend (#2505): a method whose
// SendMsg is blocked on flow control, because the client keeps the
// connection open but stopped reading, is woken when Stop begins; Stop does
// not wait out its grace period behind it.
func TestModuleServerStreamStopInterruptsBlockedSend(t *testing.T) {
	filler := strings.Repeat("x", 256<<10)
	var sent atomic.Int64
	returned := make(chan error, 1)
	env, conn := startModuleStreamServer(t, func(_ any, stream grpc.ServerStream) error {
		for {
			if err := stream.SendMsg(&pb.WatchResponse{CancelReason: filler}); err != nil {
				returned <- err
				return err
			}
			sent.Add(1)
		}
	})
	_ = openUndrainedStream(t, conn, 5)

	// Wait until the sends stall: flow control now blocks SendMsg.
	// SendMsg gives no signal when it blocks, so the stall is a count of
	// sent messages that stays the same over three intervals.
	last, stable := int64(-1), 0
	require.Eventually(t, func() bool {
		if n := sent.Load(); n > 0 && n == last {
			stable++
		} else {
			last, stable = n, 0
		}
		return stable >= 3
	}, 10*time.Second, 100*time.Millisecond, "SendMsg never blocked")

	stopAndTime(t, env.srv)
	select {
	case err := <-returned:
		if err == nil {
			t.Fatal("the blocked SendMsg returned no error")
		}
	default:
		t.Fatal("the blocked SendMsg had not returned when Stop did")
	}
}

// idleHandler is a streaming method that sends nothing: it signals entered,
// waits for its context to end, signals exited and returns the context's
// error. It ends only if the server cancels the call.
func idleHandler(entered, exited chan<- struct{}) func(any, grpc.ServerStream) error {
	return func(_ any, stream grpc.ServerStream) error {
		close(entered)
		<-stream.Context().Done()
		close(exited)
		return stream.Context().Err()
	}
}

// waitSignal fails the test unless ch closes within d.
func waitSignal(t *testing.T, ch <-chan struct{}, d time.Duration, what string) {
	t.Helper()
	select {
	case <-ch:
		return
	default:
	}
	select {
	case <-ch:
	case <-time.After(d):
		t.Fatalf("%s did not happen within %v", what, d)
	}
}

// TestModuleServerStreamClientCancelEndsIdleHandler (#2505): a method idle
// on its context, sending nothing, has that context cancelled when the
// client abandons the stream, and returns.
func TestModuleServerStreamClientCancelEndsIdleHandler(t *testing.T) {
	entered, exited := make(chan struct{}), make(chan struct{})
	_, conn := startModuleStreamServer(t, idleHandler(entered, exited))
	stream := openUndrainedStream(t, conn, 6)
	waitSignal(t, entered, 10*time.Second, "the handler's entry")

	stream.CancelRead(0)
	stream.CancelWrite(0)
	waitSignal(t, exited, 2*time.Second, "the idle handler's exit after the client cancelled")
}

// TestModuleServerStreamStopEndsIdleHandler (#2505): a method idle on its
// context has that context cancelled when Stop begins, with the client still
// connected and the stream open, so Stop returns promptly and the method
// has returned by then.
func TestModuleServerStreamStopEndsIdleHandler(t *testing.T) {
	entered, exited := make(chan struct{}), make(chan struct{})
	env, conn := startModuleStreamServer(t, idleHandler(entered, exited))
	_ = openUndrainedStream(t, conn, 8)
	waitSignal(t, entered, 10*time.Second, "the handler's entry")

	stopAndTime(t, env.srv)
	waitSignal(t, exited, 0, "the idle handler's exit by the time Stop returned")
}

// slowError is an error whose message takes longer than
// moduleStreamEndWriteTimeout to produce, the first time it is asked for:
// classifying and encoding it outlasts the terminal frame's write bound.
type slowError struct{ asked atomic.Bool }

func (e *slowError) Error() string {
	if !e.asked.Swap(true) {
		// The delay is what the test measures: an error that takes longer
		// to encode than the terminal frame's write bound.
		time.Sleep(moduleStreamEndWriteTimeout + 300*time.Millisecond)
	}
	return "widget feed broke slowly"
}

// TestModuleServerStreamErrorEncodingDoesNotSpendWriteBound (#2530): the
// terminal frame's write bound starts once its body is ready, so an error
// that is slow to classify and encode still reaches a client that is
// draining the stream as an error frame, not as a reset.
func TestModuleServerStreamErrorEncodingDoesNotSpendWriteBound(t *testing.T) {
	_, conn := startModuleStreamServer(t, func(_ any, stream grpc.ServerStream) error {
		if err := stream.SendMsg(&pb.WatchResponse{Revision: 1}); err != nil {
			return err
		}
		return &slowError{}
	})

	frames := readStream(t, conn, moduleWatchMethod, 11, nil)
	if len(frames) != 2 {
		t.Fatalf("got %d frames, want 1 message and 1 error frame", len(frames))
	}
	if last := frames[1]; last.id != 11 || last.status == wire.StatusOK {
		t.Fatalf("terminal frame = (id %d, %s), want a non-OK frame for request 11", last.id, wire.StatusName(last.status))
	}
}

// stalledFrameSize is larger than the stream flow-control window a client
// that never reads grants, so a frame of this size stalls part-way.
const stalledFrameSize = 8 << 20

// expectModuleStreamReset reads stream, which the client has not drained,
// until it fails, and fails the test unless the failure is the server's
// reset with moduleStreamAbortCode: a clean end of stream would read as
// "every message arrived". It then checks the server cancelled its read
// side as well, so the aborted call frees its stream slot: a write by the
// client must fail with the same code.
func expectModuleStreamReset(t *testing.T, stream *quicgo.Stream) {
	t.Helper()
	if err := stream.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	for {
		_, st, _, err := wire.ReadResponse(stream)
		if err == nil {
			if st != wire.StatusOK {
				t.Fatalf("read a %s frame, want the stream reset", wire.StatusName(st))
			}
			continue
		}
		var se *quicgo.StreamError
		if !errors.As(err, &se) || !se.Remote || se.ErrorCode != moduleStreamAbortCode {
			t.Fatalf("stream ended with %v, want a remote reset with code %d", err, moduleStreamAbortCode)
		}
		break
	}

	// The stream's context ends when the server's STOP_SENDING arrives.
	waitSignal(t, stream.Context().Done(), 6*time.Second, "the server's cancel of the request side")
	_ = stream.SetWriteDeadline(time.Now().Add(time.Second))
	_, err := stream.Write([]byte("x"))
	var se *quicgo.StreamError
	if !errors.As(err, &se) || !se.Remote || se.ErrorCode != moduleStreamAbortCode {
		t.Fatalf("request side ended with %v, want STOP_SENDING with code %d", err, moduleStreamAbortCode)
	}
}

// TestModuleServerStreamStalledErrorFrameResets (#2530): a terminal error
// frame that cannot be written within its bound -- the client keeps the
// connection and its request side open but has stopped reading -- ends the
// call with a reset carrying moduleStreamAbortCode on both halves of the
// stream, not with a clean FIN after the messages already sent.
func TestModuleServerStreamStalledErrorFrameResets(t *testing.T) {
	returned := make(chan struct{})
	_, conn := startModuleStreamServer(t, func(_ any, stream grpc.ServerStream) error {
		defer close(returned)
		if err := stream.SendMsg(&pb.WatchResponse{Revision: 1}); err != nil {
			return err
		}
		return errors.New(strings.Repeat("x", stalledFrameSize))
	})
	stream := openUndrainedStream(t, conn, 12)
	waitSignal(t, returned, 10*time.Second, "the handler's return")
	// Drain only once the terminal frame's write bound has run out: the
	// server then cancels the request side, which ends the stream's context.
	waitSignal(t, stream.Context().Done(), 10*time.Second, "the server's abort of the stalled call")

	expectModuleStreamReset(t, stream)
}

// TestModuleServerStreamTornMessageResets (#2530): a message frame whose
// write fails part-way leaves a torn frame on the stream, so even a method
// that then returns no error ends the call with a reset carrying
// moduleStreamAbortCode on both halves, never a clean FIN.
func TestModuleServerStreamTornMessageResets(t *testing.T) {
	sendErr := make(chan error, 1)
	_, conn := startModuleStreamServer(t, func(_ any, stream grpc.ServerStream) error {
		// Stall the message write past a short bound while the connection
		// stays up: the frame is torn part-way through.
		_ = stream.(*moduleServerStream).stream.SetWriteDeadline(time.Now().Add(300 * time.Millisecond))
		sendErr <- stream.SendMsg(&pb.WatchResponse{CancelReason: strings.Repeat("x", stalledFrameSize)})
		return nil
	})
	stream := openUndrainedStream(t, conn, 13)
	select {
	case err := <-sendErr:
		var we *wire.WriteError
		if !errors.As(err, &we) {
			t.Fatalf("SendMsg = %v, want a failed frame write", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the stalled SendMsg never returned")
	}

	expectModuleStreamReset(t, stream)
}

// TestModuleServerStreamPanicAfterExpiredDeadlineEndsWithErrorFrame (#2530):
// a method that panics after the call's write deadline has expired -- as
// the watcher leaves it once Stop or the client cancels -- still ends the
// call with an error frame under the request's ID: the panic takes the same
// bounded terminal path as a returned error, which gives the frame its own
// fresh bound, rather than an unbounded write whose failure left a clean
// FIN after the OK frame.
func TestModuleServerStreamPanicAfterExpiredDeadlineEndsWithErrorFrame(t *testing.T) {
	_, conn := startModuleStreamServer(t, func(_ any, stream grpc.ServerStream) error {
		if err := stream.SendMsg(&pb.WatchResponse{Revision: 1}); err != nil {
			return err
		}
		_ = stream.(*moduleServerStream).stream.SetWriteDeadline(time.Now())
		panic("widget feed exploded after the deadline")
	})

	frames := readStream(t, conn, moduleWatchMethod, 14, nil)
	if len(frames) != 2 {
		t.Fatalf("got %d frames, want 1 message and 1 error frame", len(frames))
	}
	if f := frames[1]; f.id != 14 || f.status != wire.StatusError {
		t.Fatalf("terminal frame = (id %d, %s), want (id 14, Error)", f.id, wire.StatusName(f.status))
	}
}
