// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package grpc

import (
	"bytes"
	"context"
	"net/http"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// dpopWatcher hands the DPoP metadata it read from the call's context to the
// test and accepts no caller, so the call ends at authentication.
type dpopWatcher struct {
	seen chan auth.DPoPRequest
}

func (a dpopWatcher) Authenticate(ctx context.Context) (*auth.Identity, error) {
	if req, ok := auth.DPoPRequestFromContext(ctx); ok {
		a.seen <- req
	}
	return nil, auth.ErrUnauthenticated
}

func (dpopWatcher) Name() string { return "test-dpop" }

// next returns the metadata of the last call.
func (a dpopWatcher) next(t *testing.T) auth.DPoPRequest {
	t.Helper()
	select {
	case req := <-a.seen:
		return req
	case <-time.After(10 * time.Second):
		t.Fatal("no authenticator saw a DPoP request")
		return auth.DPoPRequest{}
	}
}

// forgedPathMetadata names a gRPC-Web path in every header a client might
// hope the server reads it from.
var forgedPathMetadata = map[string]string{
	"x-original-path":       "/grpc-web/forged",
	"x-original-uri":        "/grpc-web/forged",
	"x-forwarded-path":      "/grpc-web/forged",
	"x-forwarded-prefix":    "/grpc-web",
	"x-envoy-original-path": "/grpc-web/forged",
}

// TestDPoPURI_GRPCWebKeepsItsPrefix: the URI of a gRPC-Web call is the one
// the browser sent, prefix included, for a unary and a streaming method. The
// URI of the same method over native gRPC has no prefix, whatever metadata
// the client adds.
func TestDPoPURI_GRPCWebKeepsItsPrefix(t *testing.T) {
	watcher := dpopWatcher{seen: make(chan auth.DPoPRequest, 1)}
	p := startParityServer(t, newParityCA(t), enroll(t, nil), watcher)

	web := &http.Transport{TLSClientConfig: p.clientTLS(parityCaller{})}
	t.Cleanup(web.CloseIdleConnections)
	conn, err := grpc.NewClient(p.srv.Addr(), grpc.WithTransportCredentials(credentials.NewTLS(p.clientTLS(parityCaller{}))))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	native := pb.NewQRDBServiceClient(conn)

	for _, tc := range []struct {
		name, method string
		call         func(ctx context.Context) error
	}{
		{name: "unary", method: pb.QRDBService_ListUsers_FullMethodName, call: func(ctx context.Context) error {
			_, err := native.ListUsers(ctx, &pb.ListUsersRequest{})
			return err
		}},
		{name: "streaming", method: pb.QRDBService_Watch_FullMethodName, call: func(ctx context.Context) error {
			stream, err := native.Watch(ctx, &pb.WatchRequest{})
			if err != nil {
				return err
			}
			_, err = stream.Recv()
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			target := p.web.URL + "/grpc-web" + tc.method
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, target+"?q=1", bytes.NewReader(make([]byte, 5)))
			if err != nil {
				t.Fatalf("NewRequest: %v", err)
			}
			req.Header.Set("Content-Type", "application/grpc-web+proto")
			req.Header.Set("DPoP", "proof")
			for k, v := range forgedPathMetadata {
				req.Header.Set(k, v)
			}
			resp, err := web.RoundTrip(req)
			if err != nil {
				t.Fatalf("gRPC-Web call: %v", err)
			}
			_ = resp.Body.Close()
			if got, want := watcher.next(t), (auth.DPoPRequest{Proof: "proof", Method: http.MethodPost, URI: target}); got != want {
				t.Errorf("gRPC-Web DPoP request = %+v, want %+v", got, want)
			}

			ctx = metadata.NewOutgoingContext(ctx, metadata.New(forgedPathMetadata))
			ctx = metadata.AppendToOutgoingContext(ctx, "dpop", "proof")
			if err := tc.call(ctx); err == nil {
				t.Error("native call admitted, want it refused by the authenticator")
			}
			if got, want := watcher.next(t), (auth.DPoPRequest{Proof: "proof", Method: http.MethodPost, URI: "https://localhost" + tc.method}); got != want {
				t.Errorf("native gRPC DPoP request = %+v, want %+v", got, want)
			}
		})
	}
}
