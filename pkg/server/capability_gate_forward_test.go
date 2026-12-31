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

package server

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"

	grpcapi "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward/replicaforwardtest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

const (
	forwardGateTenant = "rt"
	forwardGateDB     = "orders"
)

// admitAll authorizes every call.
type admitAll struct{}

func (admitAll) Authorize(context.Context, *auth.Identity, string, string) error { return nil }

// raftNodeRegistry is the registry the listeners of a node with cfg resolve
// through, for a tenant whose databases each have their own shard. store is
// the cluster's placement table and nodeID the node's identity in it.
func raftNodeRegistry(t *testing.T, cfg *config.Config, store *placement.Store, nodeID string) service.Registry {
	t.Helper()
	barriers := newVolumePooledRegistry(t)
	registerVolumeTenant(t, barriers, forwardGateTenant)
	dbRegistry := NewDatabaseServiceRegistry("system")
	dbRegistry.Register("system", coordinationServices(t))
	return New(cfg, nil, nil,
		WithDatabaseServiceRegistry(dbRegistry),
		WithTenantService(&isolationTenantServicer{isolation: tenant.IsolationRaft}),
		WithRaftBackendFactory(newPlacementRaftFactory(t, store, nodeID, barriers)),
	).ServiceRegistry()
}

// placeOnReplica records forwardGateDB with its one replica on node-1.
func placeOnReplica(t *testing.T) *placement.Store {
	t.Helper()
	store := newPlacementStore(t)
	if err := store.Put(context.Background(), &placement.Placement{
		TenantID: forwardGateTenant, Database: forwardGateDB, ShardID: 5080, RF: 1, LeaderReplicaID: 1,
		Replicas: []placement.Replica{{ReplicaID: 1, NodeID: "node-1", RaftAddr: sharedHostRaftAddr}},
	}); err != nil {
		t.Fatalf("Put: %v", err)
	}
	return store
}

// TestCapabilityGate_ANodeDoesNotForwardAroundItsOwnGate: a node holding no
// replica of a database forwards a caller's request to one that does. A
// service this node turned off is refused here, naming the key, although the
// replica would serve it.
func TestCapabilityGate_ANodeDoesNotForwardAroundItsOwnGate(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	store := placeOnReplica(t)
	caller := authmw.New(admitAll{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithAuthenticator(authtest.NewFixedAuthenticator(&auth.Identity{Subject: "alice", TenantID: forwardGateTenant})))
	start := func(reg service.Registry, node string, opts ...grpcapi.ServerOption) string {
		t.Helper()
		srv := grpcapi.NewServer(nil, nil, "127.0.0.1:0", append(opts, grpcapi.WithTLS(ca.TLS(t, node)),
			grpcapi.WithAuthMiddleware(caller), grpcapi.WithServiceRegistry(reg))...)
		if err := srv.Start(); err != nil {
			t.Fatalf("start %s: %v", node, err)
		}
		t.Cleanup(srv.Stop)
		return srv.Addr()
	}
	replica := start(raftNodeRegistry(t, configWithout(t), store, "node-1"), "node-1")
	members := replicaforwardtest.Members{{NodeID: 1, Address: sharedHostRaftAddr,
		APIEndpoints: map[cluster.APIProtocol]string{cluster.APIProtocolGRPC: replica}}}

	for name, tc := range map[string]struct {
		off    []string
		served bool
	}{
		"lease on":  {served: true},
		"lease off": {off: []string{"lease.enabled"}},
	} {
		t.Run(name, func(t *testing.T) {
			ingress := start(raftNodeRegistry(t, configWithout(t, tc.off...), store, "node-a"), "node-a",
				grpcapi.WithReplicaForwarding(replicaforward.Config{
					Locator: replicaforward.NewLocator(members, replicaforward.NewLeaderCache(), "raft-a", nil),
					RootCAs: ca.Pool, Timeout: 20 * time.Second,
				}))
			conn, err := grpc.NewClient(ingress, grpc.WithTransportCredentials(credentials.NewTLS(ca.TLS(t, ""))))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			ctx, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(context.Background(),
				grpcapi.MetadataDatabase, forwardGateDB), 30*time.Second)
			defer cancel()

			var header metadata.MD
			_, err = pb.NewQRDBServiceClient(conn).LeaseGrant(ctx, &pb.LeaseGrantRequest{Ttl: 30}, grpc.Header(&header))
			forwarded := len(header.Get(replicaforward.MetadataForwardedTo)) > 0
			if tc.served {
				if err != nil || !forwarded {
					t.Fatalf("LeaseGrant = %v, forwarded %v; want it served by the replica", err, forwarded)
				}
				return
			}
			if err == nil || forwarded || !strings.Contains(err.Error(), tc.off[0]) {
				t.Fatalf("LeaseGrant = %v, forwarded %v; want it refused here, naming %s", err, forwarded, tc.off[0])
			}
		})
	}
}

// TestCapabilityGate_RefusesBeforeTheDatabaseIsResolved: a refusal of the
// database's store, which is what sends a request on to another node, does
// not take the place of the gate's for any service it covers. The checks that
// admit the request still answer first.
func TestCapabilityGate_RefusesBeforeTheDatabaseIsResolved(t *testing.T) {
	store := placeOnReplica(t)
	off := []string{"mvcc.enabled", "watch.enabled", "lease.enabled"}
	resolve := func(reg service.Registry, db string) map[string]error {
		out := map[string]error{}
		_, out["mvcc"] = reg.MVCCService(forwardGateTenant, db)
		_, out["watch"] = reg.WatchService(forwardGateTenant, db)
		_, out["lease"] = reg.LeaseService(forwardGateTenant, db)
		_, out["lock"] = reg.LockService(forwardGateTenant, db)
		return out
	}

	for svc, err := range resolve(raftNodeRegistry(t, configWithout(t), store, "node-a"), forwardGateDB) {
		if !errors.As(err, new(*placement.NotAReplicaError)) {
			t.Errorf("%s turned on = %v, want *placement.NotAReplicaError", svc, err)
		}
	}
	gated := raftNodeRegistry(t, configWithout(t, off...), store, "node-a")
	for svc, err := range resolve(gated, forwardGateDB) {
		if !errors.As(err, new(*service.CapabilityUnsupportedError)) {
			t.Errorf("%s turned off = %v, want *service.CapabilityUnsupportedError", svc, err)
		}
	}
	for svc, err := range resolve(gated, database.TenantHomeName) {
		if !errors.As(err, new(*rest.DatabaseNotFoundError)) {
			t.Errorf("%s of the tenant's home = %v, want *rest.DatabaseNotFoundError", svc, err)
		}
	}
}
