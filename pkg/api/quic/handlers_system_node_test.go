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

package quic

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// systemNodeAdmin is an admin service that takes the system-node mark on every
// admission, recording each call as text.
type systemNodeAdmin struct {
	mockAdminService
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
func TestSystemNode_ReachesTheService(t *testing.T) {
	for want, call := range map[string]struct {
		method  string
		payload []byte
	}{
		"token n1 true":        {"admin.MintJoinToken", mustMarshal(t, &pb.MintJoinTokenRequest{NodeId: "n1", SystemNode: true})},
		"token n1 false":       {"admin.MintJoinToken", mustMarshal(t, &pb.MintJoinTokenRequest{NodeId: "n1"})},
		"approval r1 n1 true":  {"admin.ApproveJoinRequest", mustMarshal(t, &pb.ApproveJoinRequestRequest{Id: "r1", NodeId: "n1", SystemNode: true})},
		"approval r1 n1 false": {"admin.ApproveJoinRequest", mustMarshal(t, &pb.ApproveJoinRequestRequest{Id: "r1", NodeId: "n1"})},
		"member 4 true":        {"admin.SetSystemNode", mustMarshal(t, &pb.SetSystemNodeRequest{ReplicaId: 4, SystemNode: proto.Bool(true)})},
		"member 4 false":       {"admin.SetSystemNode", mustMarshal(t, &pb.SetSystemNodeRequest{ReplicaId: 4, SystemNode: proto.Bool(false)})},
	} {
		t.Run(want, func(t *testing.T) {
			admin := &systemNodeAdmin{}
			srv := newTestServer(&mockKVService{}, admin)
			if _, err := srv.handlers[call.method](context.Background(), call.payload); err != nil {
				t.Fatalf("%s: %v", call.method, err)
			}
			if admin.got != want {
				t.Fatalf("service got %q, want %q", admin.got, want)
			}
		})
	}
}

// A request that does not say the value is refused before the service sees it.
func TestHandleSetSystemNode_RequiresTheValue(t *testing.T) {
	admin := &systemNodeAdmin{}
	srv := newTestServer(&mockKVService{}, admin)
	var invalid *InvalidArgumentError
	_, err := srv.handleSetSystemNode(context.Background(), mustMarshal(t, &pb.SetSystemNodeRequest{ReplicaId: 4}))
	if !errors.As(err, &invalid) {
		t.Fatalf("err = %v, want *InvalidArgumentError", err)
	}
	if admin.got != "" {
		t.Fatalf("service got %q, want no call", admin.got)
	}
}

func TestHandleSetSystemNode_Refusals(t *testing.T) {
	boom := errors.New("boom")
	srv := newTestServer(&mockKVService{}, &systemNodeAdmin{err: boom})
	var malformed *UnmarshalError
	if _, err := srv.handleSetSystemNode(context.Background(), badProto); !errors.As(err, &malformed) {
		t.Fatalf("malformed payload = %v, want *UnmarshalError", err)
	}
	set := mustMarshal(t, &pb.SetSystemNodeRequest{ReplicaId: 4, SystemNode: proto.Bool(false)})
	if _, err := srv.handleSetSystemNode(context.Background(), set); !errors.Is(err, boom) {
		t.Fatalf("failure of the service = %v, want it returned", err)
	}
	srv = newTestServer(&mockKVService{}, &mockAdminService{})
	var unsupported *service.ClusterJoinTokenNotConfiguredError
	if _, err := srv.handleSetSystemNode(context.Background(), set); !errors.As(err, &unsupported) {
		t.Fatalf("service without the verb = %v, want *ClusterJoinTokenNotConfiguredError", err)
	}
}
