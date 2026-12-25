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

// This file imports nothing under pkg/clusterseal: it reads the refusal as an
// SDK consumer does, through the SDK's own retry and code helpers.
package transport_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	mcpgo "github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	mcpwire "github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	quicwire "github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	dberrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
	grpctransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/grpc"
	mcptransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/mcp"
	quictransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/quic"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/rest"
	unixtransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/unix"
)

// unconfirmedMessage is the refusal's message as docs/barrier-seal/api.md
// gives it for every transport.
const unconfirmedMessage = "clusterseal: this node cannot confirm the cluster seal state; retry"

// assertUnconfirmedRetryable checks that err, a node's refusal while it cannot
// confirm the cluster seal state, reads as retryable and unavailable.
func assertUnconfirmedRetryable(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("the call succeeded, want the unconfirmed refusal")
	}
	if !sdk.IsRetryable(err) {
		t.Errorf("IsRetryable(%T %v) = false, want true", err, err)
	}
	if !sdk.IsErrorCode(err, sdk.ErrUnavailable) {
		t.Errorf("Code(%T %v) = %v, want the unavailable code", err, err, dberrors.Code(err))
	}
	if transport.IsBarrierSealed(err) {
		t.Errorf("IsBarrierSealed(%v) = true: an unconfirmed node is not sealed", err)
	}
}

// getter is the call every transport is refused on.
type getter interface {
	Get(ctx context.Context, key string, opts ...transport.ReadOption) ([]byte, error)
}

func assertGetUnconfirmed(t *testing.T, tr getter) {
	t.Helper()
	_, err := tr.Get(testContext(t), "k")
	assertUnconfirmedRetryable(t, err)
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// unconfirmedProbe is a node that is up but cannot confirm the seal records.
type unconfirmedProbe struct{}

func (unconfirmedProbe) IsSealed() bool                        { return true }
func (unconfirmedProbe) SealState() (sealed, unconfirmed bool) { return true, true }

func TestSealStateUnconfirmed_retryableEmbedded(t *testing.T) {
	tr, err := embedded.New(struct{ service.KVServicer }{}, struct{ service.AdminServicer }{},
		embedded.WithSealProbe(unconfirmedProbe{}))
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	assertGetUnconfirmed(t, tr)
}

func TestSealStateUnconfirmed_retryableREST(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"` + unconfirmedMessage + `","code":"` + replicaforward.ReasonSealStateUnconfirmed + `"}`))
	}))
	t.Cleanup(srv.Close)
	tr, err := rest.New(transport.WithAddress(srv.URL))
	if err != nil {
		t.Fatalf("rest.New: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	if err := tr.Connect(testContext(t)); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	assertGetUnconfirmed(t, tr)
}

// serveUnconfirmedGRPC serves a node on ln that refuses every call as
// unconfirmed; with healthy set it still answers Health.
func serveUnconfirmedGRPC(t *testing.T, ln net.Listener, healthy bool) {
	t.Helper()
	refusal, err := status.New(codes.Unavailable, unconfirmedMessage).WithDetails(&errdetails.ErrorInfo{
		Domain: transport.RefusalDomain, Reason: replicaforward.ReasonSealStateUnconfirmed,
	})
	if err != nil {
		t.Fatalf("WithDetails: %v", err)
	}
	srv := grpc.NewServer(grpc.UnaryInterceptor(func(_ context.Context, _ any, info *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		if healthy && info.FullMethod == pb.QRDBService_Health_FullMethodName {
			return &pb.HealthResponse{Status: "ok"}, nil
		}
		return nil, refusal.Err()
	}))
	pb.RegisterQRDBServiceServer(srv, pb.UnimplementedQRDBServiceServer{})
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)
}

// grpcFamily is the two transports that speak gRPC, over TCP and over a Unix
// socket.
var grpcFamily = []struct {
	name string
	dial func(t *testing.T, healthy bool) transport.Transport
}{
	{"grpc", func(t *testing.T, healthy bool) transport.Transport {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		serveUnconfirmedGRPC(t, ln, healthy)
		tr, err := grpctransport.New(transport.WithAddress(ln.Addr().String()))
		if err != nil {
			t.Fatalf("grpc.New: %v", err)
		}
		return tr
	}},
	{"unix", func(t *testing.T, healthy bool) transport.Transport {
		// Not t.TempDir: its path can exceed the socket path limit.
		dir, err := os.MkdirTemp("", "qrdb")
		if err != nil {
			t.Fatalf("MkdirTemp: %v", err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(dir) })
		path := filepath.Join(dir, "s")
		ln, err := net.Listen("unix", path)
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		serveUnconfirmedGRPC(t, ln, healthy)
		tr, err := unixtransport.New(transport.WithAddress(path))
		if err != nil {
			t.Fatalf("unix.New: %v", err)
		}
		return tr
	}},
}

func TestSealStateUnconfirmed_retryableGRPCAndUnix(t *testing.T) {
	for _, tc := range grpcFamily {
		t.Run(tc.name, func(t *testing.T) {
			tr := tc.dial(t, true)
			t.Cleanup(func() { _ = tr.Close() })
			if err := tr.Connect(testContext(t)); err != nil {
				t.Fatalf("Connect: %v", err)
			}
			kv, ok := tr.(getter)
			if !ok {
				t.Fatalf("%T serves no Get", tr)
			}
			assertGetUnconfirmed(t, kv)
		})
	}
}

// An unconfirmed node refuses the health check Connect makes, so the refusal
// reaches a new client as a failed Connect.
func TestSealStateUnconfirmed_retryableAtConnectGRPCAndUnix(t *testing.T) {
	for _, tc := range grpcFamily {
		t.Run(tc.name, func(t *testing.T) {
			tr := tc.dial(t, false)
			t.Cleanup(func() { _ = tr.Close() })
			assertUnconfirmedRetryable(t, tr.Connect(testContext(t)))
		})
	}
}

func TestSealStateUnconfirmed_retryableQUIC(t *testing.T) {
	body, err := quicwire.EncodeErrorPayload(quicwire.StatusUnavailable, quicwire.ErrorPayload{
		Message: unconfirmedMessage,
		Info:    &quicwire.ErrorInfo{Domain: transport.RefusalDomain, Reason: replicaforward.ReasonSealStateUnconfirmed},
	})
	if err != nil {
		t.Fatalf("EncodeErrorPayload: %v", err)
	}
	tr := quictransport.NewFrameTransport("", func(context.Context, string, string, []byte) (uint16, []byte, error) {
		return quicwire.StatusUnavailable, body, nil
	})
	assertGetUnconfirmed(t, tr)
}

func TestSealStateUnconfirmed_retryableMCP(t *testing.T) {
	const tool = "qrdb_get"
	srv := mcpserver.NewMCPServer("qrdb", "test", mcpserver.WithToolCapabilities(false))
	srv.AddTool(mcpgo.NewTool(tool), func(context.Context, mcpgo.CallToolRequest) (*mcpgo.CallToolResult, error) {
		envelope := mcpwire.NewErrorEnvelope(tool, mcpwire.CodeUnavailable, unconfirmedMessage)
		envelope.Error.Reason = replicaforward.ReasonSealStateUnconfirmed
		res := mcpgo.NewToolResultError(unconfirmedMessage)
		res.StructuredContent = envelope
		return res, nil
	})
	tr, err := mcptransport.NewInProcess(srv)
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	if err := tr.Connect(testContext(t)); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	assertGetUnconfirmed(t, tr)
}
