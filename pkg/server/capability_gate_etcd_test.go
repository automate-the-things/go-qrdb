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

//go:build qrdb_etcd

package server

import (
	"context"
	"crypto/tls"
	"errors"
	"strings"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/internal/capabilitygate"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// gatedEtcdFixture is the etcd scope fixture over real engines, on a node with
// keys turned off.
func gatedEtcdFixture(t *testing.T, keys ...string) *etcdScopeFixture {
	t.Helper()
	_, svcs := newLockDataPlane(t, "default")
	reg := NewDatabaseServiceRegistry("default")
	reg.Register("default", svcs)
	f := newEtcdScopeFixture(t, true, WithDatabaseServiceRegistry(reg))
	f.srv.gate = capabilitygate.ForNode(t.Context(), &offAdmin{keys: keys})
	return f
}

// etcdConn dials the etcd listener at addr.
func etcdConn(t *testing.T, addr string, cfg *tls.Config) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(cfg)))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// TestCapabilityGate_EtcdServesNoGatedService: the etcd listener serves no
// watch and no lease while the key is false, and serves the rest.
func TestCapabilityGate_EtcdServesNoGatedService(t *testing.T) {
	for _, tc := range []struct {
		keys         []string
		watch, lease codes.Code
	}{
		{nil, codes.OK, codes.OK},
		{[]string{"watch.enabled"}, codes.Unimplemented, codes.OK},
		{[]string{"lease.enabled"}, codes.OK, codes.Unimplemented},
		{[]string{"watch.enabled", "lease.enabled"}, codes.Unimplemented, codes.Unimplemented},
	} {
		t.Run(strings.Join(append([]string{"off"}, tc.keys...), "+"), func(t *testing.T) {
			f := gatedEtcdFixture(t, tc.keys...)
			etcdSrv, err := startEtcd(f.srv, "acme", "app", etcdListenCfg)
			if err != nil {
				t.Fatalf("startEtcd: %v", err)
			}
			t.Cleanup(func() { stopEtcd(etcdSrv) })
			conn := etcdConn(t, etcdSrv.Addr(), f.clientTLS)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()

			if _, err := pb.NewKVClient(conn).Put(ctx, &pb.PutRequest{Key: []byte("k"), Value: []byte("v")}); err != nil {
				t.Errorf("put: %v", err)
			}
			_, err = pb.NewLeaseClient(conn).LeaseGrant(ctx, &pb.LeaseGrantRequest{TTL: 30})
			if got := status.Code(err); got != tc.lease {
				t.Errorf("lease grant = %v (%v), want %v", got, err, tc.lease)
			}
			if err := openEtcdWatch(ctx, conn); status.Code(err) != tc.watch {
				t.Errorf("watch = %v (%v), want %v", status.Code(err), err, tc.watch)
			}
		})
	}
}

// openEtcdWatch creates a watch and returns the server's answer to it.
func openEtcdWatch(ctx context.Context, conn *grpc.ClientConn) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := pb.NewWatchClient(conn).Watch(ctx)
	if err != nil {
		return err
	}
	create := &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: &pb.WatchCreateRequest{Key: []byte("k")}}}
	// A server without the watch service can end the stream before the send:
	// its status is on the receive.
	if err := stream.Send(create); err != nil && status.Code(err) != codes.Unknown {
		return err
	}
	resp, err := stream.Recv()
	if err != nil {
		return err
	}
	if !resp.Created {
		return errors.New("the first answer does not create the watch")
	}
	return nil
}

// TestCapabilityGate_EtcdNeedsMVCC: an etcd listener is a view of the MVCC
// store, so a node with mvcc.enabled false starts none, whether the listener
// was configured or is enabled at runtime, and the refusal names the key.
func TestCapabilityGate_EtcdNeedsMVCC(t *testing.T) {
	assertRefused := func(t *testing.T, f *etcdScopeFixture, err error) {
		t.Helper()
		var unsupported *service.CapabilityUnsupportedError
		if !errors.As(err, &unsupported) || !strings.Contains(err.Error(), "mvcc.enabled") {
			t.Fatalf("err = %v, want *service.CapabilityUnsupportedError naming mvcc.enabled", err)
		}
		if got := f.srv.EtcdAddr("acme", "app"); got != "" {
			t.Fatalf("EtcdAddr after the refusal = %q, want none", got)
		}
	}
	t.Run("start", func(t *testing.T) {
		f := gatedEtcdFixture(t, "mvcc.enabled")
		etcdSrv, err := startEtcd(f.srv, "acme", "app", etcdListenCfg)
		if err == nil {
			stopEtcd(etcdSrv)
		}
		assertRefused(t, f, err)
	})
	t.Run("enabled at runtime", func(t *testing.T) {
		mgr := newEtcdPathManager(t)
		if _, err := mgr.CreateForTenant(etcdPathCtx(), raftDB(nil)); err != nil {
			t.Fatalf("CreateForTenant: %v", err)
		}
		f := newEtcdScopeFixture(t, true, WithDatabaseManager(mgr))
		t.Cleanup(func() { f.srv.StopEtcd("acme", "app") })
		f.srv.gate = capabilitygate.FromProfile(profileWithout("mvcc.enabled"))
		if err := mgr.UpdateEtcdForTenant(etcdPathCtx(), "app", etcdListenCfg); err != nil {
			t.Fatalf("UpdateEtcdForTenant: %v", err)
		}
		assertRefused(t, f, f.srv.applyEtcdConfig("acme", "app", etcdListenCfg))
	})
}
