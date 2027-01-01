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
	"reflect"
	"sync/atomic"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestE2E_ReplicaStates_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	// The responder runs on the server's handler goroutine, and the round trip
	// is no happens-before edge to the race detector: gotShard is atomic.
	var gotShard atomic.Uint64
	srv.SetResponder("admin.GetReplicaStates", func(payload []byte) (uint16, []byte) {
		var req pb.GetReplicaStatesRequest
		if err := proto.Unmarshal(payload, &req); err != nil {
			return wire.StatusInvalidArgument, nil
		}
		gotShard.Store(req.GetShardId())
		return wire.StatusOK, mustMarshal(&pb.ReplicaStatesResponse{NodeId: "n2", Replicas: []*pb.ReplicaStateProto{
			{ShardId: 1, ReplicaId: 2, AppliedIndex: 48211, Hash: 1<<63 + 5},
		}})
	})
	resp, err := tr.ReplicaStates(context.Background(), 1)
	if err != nil {
		t.Fatalf("ReplicaStates: %v", err)
	}
	if s := gotShard.Load(); s != 1 {
		t.Fatalf("shard on the wire = %d, want 1", s)
	}
	want := &transport.ReplicaStatesResponse{NodeID: "n2", Replicas: []transport.ReplicaState{
		{ShardID: 1, ReplicaID: 2, AppliedIndex: 48211, Hash: 1<<63 + 5},
	}}
	if !reflect.DeepEqual(resp, want) {
		t.Fatalf("ReplicaStates = %+v, want %+v", resp, want)
	}
}

func TestE2E_ReplicaStates_UnsupportedIsCapabilityUnsupported(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("admin.GetReplicaStates", func(_ []byte) (uint16, []byte) {
		return wire.StatusUnimplemented, []byte("replica state read is not supported on a standalone node")
	})
	_, err := tr.ReplicaStates(context.Background(), 0)
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("err = %v (%T), want *transport.CapabilityUnsupportedError", err, err)
	}
}

func TestE2E_ReplicaStates_UnmarshalError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("admin.GetReplicaStates", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, garbageProto
	})
	_, err := tr.ReplicaStates(context.Background(), 0)
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) || reqErr.Method != "ReplicaStates" {
		t.Fatalf("err = %v (%T), want *transport.RequestError for ReplicaStates", err, err)
	}
}

func TestTransport_ReplicaStates_Closed(t *testing.T) {
	_, tr := startE2EServer(t)
	_ = tr.Close()
	_, err := tr.ReplicaStates(context.Background(), 0)
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("err = %v (%T), want *transport.ClosedError", err, err)
	}
}
