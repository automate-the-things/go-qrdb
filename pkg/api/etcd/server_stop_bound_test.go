//go:build qrdb_etcd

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

package etcd

import (
	"context"
	"net"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// TestStop_EndsAnOpenWatchStream: a client's Watch stream never finishes on
// its own, so a graceful stop alone waits on it forever and hangs the release
// or disable of the database's etcd listener. Stop ends it once stopGrace
// has passed.
func TestStop_EndsAnOpenWatchStream(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	pb.RegisterWatchServer(gs, &watchServer{watchSvc: servingWatchServicer(newMockWatcher(1, 0)), mvccSvc: revisionMVCC(0), clusterID: 1, memberID: 2})
	go func() { _ = gs.Serve(lis) }()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	w := clientv3.NewWatchFromWatchClient(pb.NewWatchClient(conn), clientv3.NewCtxClient(context.Background()))
	t.Cleanup(func() { _ = w.Close() })
	ch := openWatch(t, w, "k", clientv3.WithCreatedNotify())
	if created, ok := nextResponse(t, ch); !ok || !created.Created {
		t.Fatalf("first response = %+v, want the created notification", created)
	}

	s := NewServer("db", "127.0.0.1:0")
	if s.stopGrace != defaultStopGrace {
		t.Errorf("NewServer stop grace = %v, want %v", s.stopGrace, defaultStopGrace)
	}
	s.stopGrace = 50 * time.Millisecond
	s.grpcServer = gs
	stopped := make(chan struct{})
	go func() {
		s.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		gs.Stop()
		t.Fatal("Stop did not return while a client held a Watch stream open")
	}
}
