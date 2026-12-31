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

package unsentcall

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const testMethod = "/qrdb.test.Service/Call"

// serve starts a gRPC server that answers every method with handler, and
// returns the server and its address.
func serve(t *testing.T, handler func() error) (*grpc.Server, string) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	srv := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		if err := stream.RecvMsg(&emptypb.Empty{}); err != nil {
			return err
		}
		if err := handler(); err != nil {
			return err
		}
		return stream.SendMsg(&emptypb.Empty{})
	}))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return srv, lis.Addr().String()
}

// dial connects to addr with the interceptor under test.
func dial(t *testing.T, addr string, opts ...grpc.DialOption) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(addr, append(opts,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(UnaryClientInterceptor(addr)))...)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func call(ctx context.Context, conn *grpc.ClientConn) error {
	return conn.Invoke(ctx, testMethod, &emptypb.Empty{}, &emptypb.Empty{})
}

// assertUnsent checks that err names the address and still carries code.
func assertUnsent(t *testing.T, err error, addr string, code codes.Code) {
	t.Helper()
	unsent, ok := errors.AsType[*transport.ConnectionError](err)
	if !ok {
		t.Fatalf("err = %T %v, want *transport.ConnectionError", err, err)
	}
	if unsent.Address != addr {
		t.Errorf("Address = %q, want %q", unsent.Address, addr)
	}
	if got := status.Code(err); got != code {
		t.Errorf("status.Code = %v, want %v", got, code)
	}
}

// assertPassed checks that err carries code and is not marked as unsent.
func assertPassed(t *testing.T, err error, code codes.Code) {
	t.Helper()
	if unsent, ok := errors.AsType[*transport.ConnectionError](err); ok {
		t.Errorf("a call the server received is marked as unsent: %v", unsent)
	}
	if got := status.Code(err); got != code {
		t.Errorf("status.Code(%v) = %v, want %v", err, got, code)
	}
}

func TestUnaryClientInterceptor_NoServer(t *testing.T) {
	srv, addr := serve(t, func() error { return nil })
	srv.Stop()
	assertUnsent(t, call(t.Context(), dial(t, addr)), addr, codes.Unavailable)
}

// TestUnaryClientInterceptor_DeadlineBeforeAConnection uses a dialer that never
// answers, so the call ends while it still waits for a connection.
func TestUnaryClientInterceptor_DeadlineBeforeAConnection(t *testing.T) {
	const addr = "passthrough:///never"
	conn := dial(t, addr, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	assertUnsent(t, call(ctx, conn), addr, codes.DeadlineExceeded)
}

func TestUnaryClientInterceptor_CanceledBeforeAConnection(t *testing.T) {
	_, addr := serve(t, func() error { return nil })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assertPassed(t, call(ctx, dial(t, addr)), codes.Canceled)
}

func TestUnaryClientInterceptor_Answered(t *testing.T) {
	_, addr := serve(t, func() error { return nil })
	if err := call(t.Context(), dial(t, addr)); err != nil {
		t.Fatalf("call: %v", err)
	}
}

// TestUnaryClientInterceptor_RefusalOfTheServer has the server itself answer
// Unavailable: the call was received.
func TestUnaryClientInterceptor_RefusalOfTheServer(t *testing.T) {
	_, addr := serve(t, func() error { return status.Error(codes.Unavailable, "draining") })
	assertPassed(t, call(t.Context(), dial(t, addr)), codes.Unavailable)
}

// TestUnaryClientInterceptor_LostAnswer stops the server while it works on the
// call, so the connection ends with the outcome unknown.
func TestUnaryClientInterceptor_LostAnswer(t *testing.T) {
	received, release := make(chan struct{}), make(chan struct{})
	srv, addr := serve(t, func() error {
		close(received)
		<-release
		return nil
	})
	conn := dial(t, addr)
	failed := make(chan error, 1)
	go func() { failed <- call(t.Context(), conn) }()
	<-received
	stopped := make(chan struct{})
	go func() { srv.Stop(); close(stopped) }()
	err := <-failed
	close(release)
	<-stopped
	assertPassed(t, err, codes.Unavailable)
}

// TestUnaryClientInterceptor_DeadlineAfterSending lets the deadline pass while
// the server holds the call.
func TestUnaryClientInterceptor_DeadlineAfterSending(t *testing.T) {
	release := make(chan struct{})
	_, addr := serve(t, func() error { <-release; return nil })
	defer close(release)
	conn := dial(t, addr)
	conn.Connect()
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	assertPassed(t, call(ctx, conn), codes.DeadlineExceeded)
}
