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

package unix

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/jeremyhahn/go-qrdb/internal/peerstanding"
	"github.com/jeremyhahn/go-qrdb/internal/tlstest"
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
	serverCfg := selfSignedTLSConfig(t)
	serverCfg.ClientAuth = tls.RequireAnyClientCert
	serverCfg = tlstest.Rebuild(t, serverCfg)
	srv := NewServer(newMockKVService(), &mockAdminService{}, filepath.Join(t.TempDir(), "qrdb.sock"),
		append([]ServerOption{WithTLS(serverCfg), WithPeerStanding(reg)}, opts...)...)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)

	return func() (*grpc.ClientConn, string) {
		t.Helper()
		cert := selfSignedTLSConfig(t).Certificates[0]
		leaf, err := x509.ParseCertificate(cert.Certificate[0])
		if err != nil {
			t.Fatalf("parse certificate: %v", err)
		}
		conn, err := grpc.NewClient("unix://"+srv.Addr(), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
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

// endingWatcher serves one watch and reports when the stream handler lets go
// of it.
type endingWatcher struct {
	stubWatchSvc
	events chan watch.WatchResponse
	ended  chan struct{}
}

func (w *endingWatcher) Watch(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
	return w, nil
}
func (w *endingWatcher) Events() <-chan watch.WatchResponse { return w.events }
func (w *endingWatcher) WatchID() int64                     { return 1 }
func (w *endingWatcher) Err() error                         { return nil }
func (w *endingWatcher) Close() error {
	close(w.ended)
	return nil
}

func TestServer_OpenStreamEndsWhenPeerClosed(t *testing.T) {
	watcher := &endingWatcher{events: make(chan watch.WatchResponse, 1), ended: make(chan struct{})}
	reg := peerstanding.NewRegistry()
	dial := startPeerStandingServer(t, reg, WithWatch(watcher))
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
