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

// No build constraint: generateCredentialE2ETLS and credentialE2ERoundTrip
// (handlers_credentials_e2e_test.go) and mockAdminService (mocks_test.go) are
// unconstrained.

package quic

import (
	"crypto/tls"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestClusterAdminScope: a tenant's Admin or SO may not add or remove a
// replica, request a snapshot or drain the node over QUIC. The cluster is a
// platform asset addressed by shard id, and the built-in Admin and SO roles
// grant these in every tenant.
func TestClusterAdminScope(t *testing.T) {
	marshal := func(m proto.Message) []byte {
		b, err := proto.Marshal(m)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		return b
	}
	ops := []struct {
		method  string
		payload []byte
	}{
		{"admin.AddMember", marshal(&pb.AddMemberRequest{ShardId: 1, ReplicaId: 9, RaftAddress: "127.0.0.1:1"})},
		{"admin.RemoveMember", marshal(&pb.RemoveMemberRequest{ShardId: 1, ReplicaId: 2})},
		{"admin.PromoteMember", marshal(&pb.PromoteMemberRequest{ShardId: 1, ReplicaId: 2})},
		{"admin.TransferLeadership", marshal(&pb.TransferLeadershipRequest{ShardId: 1, ReplicaId: 2})},
		{"admin.RequestSnapshot", marshal(&pb.RequestSnapshotMessage{ShardId: 1})},
		{"admin.Drain", nil},
		// The node keyspace's compaction policy: the platform's, and its
		// compaction discards every tenant's raw history on the node.
		{"admin.GetNodeCompaction", nil},
		{"admin.SetNodeCompaction", marshal(&pb.SetNodeCompactionRequest{
			Compaction: &pb.DatabaseCompactionConfig{Mode: "revision", RetainRevisions: 10},
		})},
		// Replica state hashes cover every tenant's replicas on the node.
		{"admin.GetStateHashes", marshal(&pb.GetStateHashesRequest{})},
		// Starting a shard places a replica group on the cluster (#1281).
		{"admin.StartShard", marshal(&pb.StartShardRequest{ShardId: 7, ReplicaId: 1})},
	}
	roles := authtest.BuiltInRoles(t, tenantid.System, authtest.ClusterAdminTenant)
	// One server per caller serves every op: the property is the caller's
	// scope, not the server's, and a TLS server per op made the test 27
	// server starts and stops where 3 suffice.
	for _, c := range authtest.ClusterAdminCallers(t) {
		t.Run(c.Name, func(t *testing.T) {
			caller := authtest.NewFixedAuthenticator(c.Identity)
			admin := &authtest.Admin{AdminServicer: &mockAdminService{}}
			serverCfg, clientCfg := generateCredentialE2ETLS(t)
			serverCfg.ClientAuth = tls.RequireAnyClientCert
			clientCfg.Certificates = serverCfg.Certificates
			srv := NewServer(nil, admin, "127.0.0.1:0", WithTLS(serverCfg),
				WithAuthMiddleware(authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles), authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users()))))
			if err := srv.Start(); err != nil {
				t.Fatalf("start server: %v", err)
			}
			t.Cleanup(srv.Stop)

			for _, op := range ops {
				t.Run(op.method, func(t *testing.T) {
					before := admin.ClusterChanges()
					status, _ := credentialE2ERoundTrip(t, srv.Addr(), clientCfg, op.method, op.payload)
					want, calls := uint16(wire.StatusPermissionDenied), int64(0)
					if c.Admitted {
						want, calls = wire.StatusOK, 1
					}
					if status != want {
						t.Fatalf("status = %s, want %s", wire.StatusName(status), wire.StatusName(want))
					}
					if got := admin.ClusterChanges() - before; got != calls {
						t.Fatalf("admin calls = %d, want %d", got, calls)
					}
				})
			}
		})
	}
}
