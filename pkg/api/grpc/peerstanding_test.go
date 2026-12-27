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
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/jeremyhahn/go-qrdb/internal/peerstanding"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

var errPeerLost = errors.New("peer lost its standing")

// startPeerStandingServer starts a server that tracks its connections in reg
// and returns a dialer for peers, each with its own certificate. The dialer
// also returns the peer's thumbprint.
func startPeerStandingServer(t *testing.T, reg *peerstanding.Registry, opts ...ServerOption) (dial func() (*grpc.ClientConn, string)) {
	t.Helper()
	serverCfg := testServerTLSConfig(t)
	serverCfg.ClientAuth = tls.RequireAnyClientCert
	srv := NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0",
		append([]ServerOption{WithTLS(serverCfg), WithPeerStanding(reg)}, opts...)...)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)

	return func() (*grpc.ClientConn, string) {
		t.Helper()
		cert := testServerTLSConfig(t).Certificates[0]
		leaf, err := x509.ParseCertificate(cert.Certificate[0])
		if err != nil {
			t.Fatalf("parse certificate: %v", err)
		}
		conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			Certificates: []tls.Certificate{cert},
			RootCAs:      serverCfg.RootCAs,
			ServerName:   "localhost",
			MinVersion:   tls.VersionTLS13,
		})))
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		t.Cleanup(func() {
			if err := conn.Close(); err != nil {
				t.Errorf("close client: %v", err)
			}
		})
		return conn, user.ComputeSPKIThumbprint(leaf)
	}
}

func TestServer_PeerConnectionTrackedAndClosed(t *testing.T) {
	reg := peerstanding.NewRegistry()
	dial := startPeerStandingServer(t, reg)
	lost, lostThumbprint := dial()
	kept, _ := dial()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for _, conn := range []*grpc.ClientConn{lost, kept} {
		if _, err := pb.NewQRDBServiceClient(conn).Health(ctx, &emptypb.Empty{}); err != nil {
			t.Fatalf("Health: %v", err)
		}
		// gRPC gives a call the ready connection before it publishes the
		// READY state, so the call can return while GetState still reports
		// CONNECTING.
		for state := conn.GetState(); state != connectivity.Ready; state = conn.GetState() {
			if !conn.WaitForStateChange(ctx, state) {
				t.Fatalf("the connection never became ready (%v)", state)
			}
		}
	}

	if err := reg.Close(lostThumbprint, errPeerLost); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !lost.WaitForStateChange(ctx, connectivity.Ready) {
		t.Fatal("the closed peer's connection is still open")
	}
	if got := kept.GetState(); got != connectivity.Ready {
		t.Fatalf("the other peer's connection is %v, want it still ready", got)
	}
	if _, err := pb.NewQRDBServiceClient(kept).Health(ctx, &emptypb.Empty{}); err != nil {
		t.Fatalf("Health of the other peer: %v", err)
	}
}

// endingWatcher reports when the stream handler lets go of it.
type endingWatcher struct {
	*mockWatcher
	ended chan struct{}
}

func (w *endingWatcher) Close() error {
	close(w.ended)
	return w.mockWatcher.Close()
}

func TestServer_OpenStreamEndsWhenPeerClosed(t *testing.T) {
	watcher := &endingWatcher{mockWatcher: newMockWatcher(1, 1), ended: make(chan struct{})}
	reg := peerstanding.NewRegistry()
	dial := startPeerStandingServer(t, reg, WithWatch(&mockWatchServiceImpl{watcher: watcher}))
	conn, thumbprint := dial()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	stream, err := pb.NewQRDBServiceClient(conn).Watch(ctx, &pb.WatchRequest{Key: []byte("k")})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	watcher.events <- watch.WatchResponse{WatchID: 1, Revision: 1}
	if _, err := stream.Recv(); err != nil {
		t.Fatalf("Recv before Close: %v", err)
	}

	if err := reg.Close(thumbprint, errPeerLost); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := stream.Recv(); err == nil || ctx.Err() != nil {
		t.Fatalf("Recv after Close = %v (context: %v), want the stream ended", err, ctx.Err())
	}
	select {
	case <-watcher.ended:
	case <-ctx.Done():
		t.Fatal("the stream handler still runs after Close")
	}
}
