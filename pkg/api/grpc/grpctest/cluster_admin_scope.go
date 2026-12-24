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

package grpctest

import (
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// ClusterStartFunc starts the transport under test with mw as its auth
// middleware and admin as its admin service, and returns a client connection
// to it. It may set admin's embedded AdminServicer to its package's own admin
// double for the methods the transport calls besides the ones under test. It
// registers its own cleanup.
type ClusterStartFunc func(t *testing.T, mw *authmw.AuthMiddleware, admin *authtest.Admin) *grpc.ClientConn

// ClusterAdminScope is the cluster-admin scope conformance suite for the
// transports that serve the QRDBService protobuf API. Adding and removing a
// replica, requesting a snapshot and draining the node act on the cluster, a
// platform asset addressed by shard id; the built-in Admin and SO roles grant
// them in every tenant, and only the system tenant's holders may use them.
func ClusterAdminScope(t *testing.T, start ClusterStartFunc) {
	ops := []struct {
		name string
		call func(c pb.QRDBServiceClient, t *testing.T) error
	}{
		{"add member", func(c pb.QRDBServiceClient, t *testing.T) error {
			_, err := c.AddMember(callCtx(t), &pb.AddMemberRequest{ShardId: 1, ReplicaId: 9, RaftAddress: "127.0.0.1:1"})
			return err
		}},
		{"remove member", func(c pb.QRDBServiceClient, t *testing.T) error {
			_, err := c.RemoveMember(callCtx(t), &pb.RemoveMemberRequest{ShardId: 1, ReplicaId: 2})
			return err
		}},
		{"request snapshot", func(c pb.QRDBServiceClient, t *testing.T) error {
			_, err := c.RequestSnapshot(callCtx(t), &pb.RequestSnapshotMessage{ShardId: 1})
			return err
		}},
		{"drain", func(c pb.QRDBServiceClient, t *testing.T) error {
			_, err := c.Drain(callCtx(t), &emptypb.Empty{})
			return err
		}},
		// The node keyspace's compaction policy: the platform's, and its
		// compaction discards every tenant's raw history on the node.
		{"get node compaction", func(c pb.QRDBServiceClient, t *testing.T) error {
			_, err := c.GetNodeCompaction(callCtx(t), &emptypb.Empty{})
			return err
		}},
		{"set node compaction", func(c pb.QRDBServiceClient, t *testing.T) error {
			_, err := c.SetNodeCompaction(callCtx(t), &pb.SetNodeCompactionRequest{
				Compaction: &pb.DatabaseCompactionConfig{Mode: "revision", RetainRevisions: 10},
			})
			return err
		}},
		// Replica state hashes cover every tenant's replicas on the node.
		{"get state hashes", func(c pb.QRDBServiceClient, t *testing.T) error {
			_, err := c.GetStateHashes(callCtx(t), &pb.GetStateHashesRequest{})
			return err
		}},
		// Starting a shard places a replica group on the cluster (#1281).
		{"start shard", func(c pb.QRDBServiceClient, t *testing.T) error {
			_, err := c.StartShard(callCtx(t), &pb.StartShardRequest{ShardId: 7, ReplicaId: 1})
			return err
		}},
	}
	roles := authtest.BuiltInRoles(t, tenantid.System, authtest.ClusterAdminTenant)
	for _, op := range ops {
		for _, c := range authtest.ClusterAdminCallers(t) {
			t.Run(op.name+"/"+c.Name, func(t *testing.T) {
				caller := authtest.NewFixedAuthenticator(c.Identity)
				admin := &authtest.Admin{}
				conn := start(t, authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles), authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users())), admin)
				err := op.call(pb.NewQRDBServiceClient(conn), t)
				if c.Admitted {
					if err != nil || admin.ClusterChanges() != 1 {
						t.Fatalf("err=%v, calls=%d; want served once", err, admin.ClusterChanges())
					}
					return
				}
				wantCode(t, op.name, err, codes.PermissionDenied)
				if admin.ClusterChanges() != 0 {
					t.Fatalf("a refused %s reached the admin service", op.name)
				}
			})
		}
	}
}
