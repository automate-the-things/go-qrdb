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
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// The config gate at the server's one seam (docs/run-modes/engineering.md,
// Capability gates): what callers resolve is refused when a key turns it off,
// what the node resolves for itself is not.

// offAdmin is a node whose capability report has keys turned off.
type offAdmin struct {
	mockAdminService
	keys []string
}

func (a *offAdmin) Capabilities(context.Context) (*capabilities.Capabilities, error) {
	caps := profileWithout(a.keys...)
	return &caps, nil
}

// profileWithout is the full profile with keys turned off.
func profileWithout(keys ...string) capabilities.Capabilities {
	profile := capabilities.Get()
	for _, key := range keys {
		profile = capabilities.WithTurnedOff(profile, key)
	}
	return profile
}

// TestCapabilityGate_RegistryRefusesCallersOnly: with a key false, the
// registry every transport resolves through refuses the services that go with
// it, naming the key; the registry the node uses for itself serves them all.
func TestCapabilityGate_RegistryRefusesCallersOnly(t *testing.T) {
	for _, tc := range []struct {
		key     string
		refused []string
	}{
		{"mvcc.enabled", []string{"mvcc"}},
		{"watch.enabled", []string{"watch", "lock"}},
		{"lease.enabled", []string{"lease", "lock"}},
	} {
		for _, mode := range []struct {
			name string
			opts []ServerOption
		}{
			{"raft", nil},
			{"standalone", []ServerOption{WithStandaloneMode()}},
		} {
			t.Run(tc.key+"/"+mode.name, func(t *testing.T) {
				dbRegistry := NewDatabaseServiceRegistry("system")
				dbRegistry.Register("system", coordinationServices(t))
				srv := New(testConfig(t, false, false), nil, &offAdmin{keys: []string{tc.key}},
					append([]ServerOption{WithDatabaseServiceRegistry(dbRegistry)}, mode.opts...)...)

				for svc, err := range resolveGated(srv.nodeServiceRegistry()) {
					if err != nil {
						t.Errorf("the node's own %s is refused: %v", svc, err)
					}
				}
				off := map[string]bool{}
				for _, svc := range tc.refused {
					off[svc] = true
				}
				for svc, err := range resolveGated(srv.ServiceRegistry()) {
					if !off[svc] {
						if err != nil {
							t.Errorf("%s must stay served, got %v", svc, err)
						}
						continue
					}
					var unsupported *service.CapabilityUnsupportedError
					if !errors.As(err, &unsupported) || !strings.Contains(err.Error(), tc.key) {
						t.Errorf("%s = %v, want *service.CapabilityUnsupportedError naming %s", svc, err, tc.key)
					}
				}
			})
		}
	}
}

// resolveGated resolves each service a config key can turn off.
func resolveGated(reg service.Registry) map[string]error {
	out := map[string]error{}
	_, out["mvcc"] = reg.MVCCService(tenantid.System, "system")
	_, out["watch"] = reg.WatchService(tenantid.System, "system")
	_, out["lease"] = reg.LeaseService(tenantid.System, "system")
	_, out["lock"] = reg.LockService(tenantid.System, "system")
	return out
}

// TestCapabilityGate_SQLiteRestoreKeepsItsWriterLock: a revision restore of a
// SQLite database holds the database's writer lock, a lock the node takes for
// itself, so it works while the lock service is off for callers.
func TestCapabilityGate_SQLiteRestoreKeepsItsWriterLock(t *testing.T) {
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			gate := withCapabilityGate(capabilitygate.FromProfile(profileWithout("watch.enabled", "lease.enabled")))
			reg := scene.build(t, &isolationTenantServicer{isolation: scene.isolation}, gate).registry
			var unsupported *service.CapabilityUnsupportedError
			if _, err := reg.LockService(lockTenantA, lockTestDB); !errors.As(err, &unsupported) {
				t.Fatalf("LockService = %v, want *service.CapabilityUnsupportedError", err)
			}
			rev := newRestoreStore(t, reg, lockTenantA).restoreCommit(t, 0x11, 0x22)
			newRestoreStore(t, reg, lockTenantA).restoreCommit(t, 0x33, 0x44)
			res, err := restoreScope(t, reg, lockTenantA, "sqlite/", rev, false)
			if err != nil {
				t.Fatalf("restore: %v", err)
			}
			if res.Applied == 0 || res.Conflicted != 0 {
				t.Fatalf("restore applied %d conflicted %d, want >0 and 0", res.Applied, res.Conflicted)
			}
			newRestoreStore(t, reg, lockTenantA).assertPages(t, 0x11, 0x22)
		})
	}
}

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
