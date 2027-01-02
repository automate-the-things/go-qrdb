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

package grpc

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// systemNodeAdmin is an admin service that takes the system-node mark on every
// admission, recording each call as text.
type systemNodeAdmin struct {
	*mockAdminService
	service.JoinRequestReviewer
	got string
	err error
}

func (a *systemNodeAdmin) MintJoinToken(_ context.Context, nodeID string, _ time.Duration, systemNode bool) (string, time.Time, error) {
	a.got = fmt.Sprintf("token %s %v", nodeID, systemNode)
	return "tok", time.Now(), a.err
}

func (a *systemNodeAdmin) ApproveJoinRequest(_ context.Context, id, nodeID string, systemNode bool) error {
	a.got = fmt.Sprintf("approval %s %s %v", id, nodeID, systemNode)
	return a.err
}

func (a *systemNodeAdmin) SetSystemNode(_ context.Context, replicaID uint64, systemNode bool) error {
	a.got = fmt.Sprintf("member %d %v", replicaID, systemNode)
	return a.err
}

// Every admission carries the mark to the service as the request says it, and
// one that does not say it carries none.
func TestGRPC_SystemNode_ReachesTheService(t *testing.T) {
	ctx := context.Background()
	for want, call := range map[string]func(*qrdbServiceServer) error{
		"token n1 true": func(s *qrdbServiceServer) error {
			_, err := s.MintJoinToken(ctx, &pb.MintJoinTokenRequest{NodeId: "n1", SystemNode: true})
			return err
		},
		"token n1 false": func(s *qrdbServiceServer) error {
			_, err := s.MintJoinToken(ctx, &pb.MintJoinTokenRequest{NodeId: "n1"})
			return err
		},
		"approval r1 n1 true": func(s *qrdbServiceServer) error {
			_, err := s.ApproveJoinRequest(ctx, &pb.ApproveJoinRequestRequest{Id: "r1", NodeId: "n1", SystemNode: true})
			return err
		},
		"approval r1 n1 false": func(s *qrdbServiceServer) error {
			_, err := s.ApproveJoinRequest(ctx, &pb.ApproveJoinRequestRequest{Id: "r1", NodeId: "n1"})
			return err
		},
		"member 4 true": func(s *qrdbServiceServer) error {
			_, err := s.SetSystemNode(ctx, &pb.SetSystemNodeRequest{ReplicaId: 4, SystemNode: proto.Bool(true)})
			return err
		},
		"member 4 false": func(s *qrdbServiceServer) error {
			_, err := s.SetSystemNode(ctx, &pb.SetSystemNodeRequest{ReplicaId: 4, SystemNode: proto.Bool(false)})
			return err
		},
	} {
		t.Run(want, func(t *testing.T) {
			admin := &systemNodeAdmin{mockAdminService: newMockAdminService()}
			if err := call(&qrdbServiceServer{adminSvc: admin}); err != nil {
				t.Fatalf("call: %v", err)
			}
			if admin.got != want {
				t.Fatalf("service got %q, want %q", admin.got, want)
			}
		})
	}
}

// A request that does not say the value is refused before the service sees it.
func TestGRPC_SetSystemNode_RequiresTheValue(t *testing.T) {
	admin := &systemNodeAdmin{mockAdminService: newMockAdminService()}
	srv := &qrdbServiceServer{adminSvc: admin}
	_, err := srv.SetSystemNode(context.Background(), &pb.SetSystemNodeRequest{ReplicaId: 4})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("err = %v, want InvalidArgument", err)
	}
	if admin.got != "" {
		t.Fatalf("service got %q, want no call", admin.got)
	}
}

func TestGRPC_SetSystemNode_Refusals(t *testing.T) {
	for name, tc := range map[string]struct {
		server *qrdbServiceServer
		want   codes.Code
	}{
		"no admin service":           {&qrdbServiceServer{}, codes.Unimplemented},
		"a service without the verb": {&qrdbServiceServer{adminSvc: newMockAdminService()}, codes.Unimplemented},
		"a number no node has": {&qrdbServiceServer{adminSvc: &systemNodeAdmin{
			mockAdminService: newMockAdminService(), err: &service.UnknownReplicaError{ReplicaID: 9},
		}}, codes.NotFound},
		"a failure of the service": {&qrdbServiceServer{adminSvc: &systemNodeAdmin{
			mockAdminService: newMockAdminService(), err: errors.New("boom"),
		}}, codes.Internal},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := tc.server.SetSystemNode(context.Background(), &pb.SetSystemNodeRequest{ReplicaId: 9, SystemNode: proto.Bool(true)})
			if status.Code(err) != tc.want {
				t.Fatalf("err = %v, want %s", err, tc.want)
			}
		})
	}
}
