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

package statehashconv

import (
	"testing"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestFromProto_CarriesEveryField(t *testing.T) {
	got := FromProto(&pb.GetStateHashesResponse{
		NodeId: "node-a",
		Replicas: []*pb.ReplicaStateHash{
			{TenantId: "acme", ShardId: 3, ReplicaId: 2, AppliedIndex: 9, Records: 4, Hash: "ab"},
			{ShardId: 5, ReplicaId: 2, Error: "not started"},
		},
	})
	want := transport.StateHashesResponse{
		NodeID: "node-a",
		Replicas: []transport.ReplicaStateHash{
			{TenantID: "acme", ShardID: 3, ReplicaID: 2, AppliedIndex: 9, Records: 4, Hash: "ab"},
			{ShardID: 5, ReplicaID: 2, Error: "not started"},
		},
	}
	if got.NodeID != want.NodeID || len(got.Replicas) != len(want.Replicas) {
		t.Fatalf("FromProto = %+v, want %+v", got, want)
	}
	for i := range want.Replicas {
		if got.Replicas[i] != want.Replicas[i] {
			t.Fatalf("replica %d = %+v, want %+v", i, got.Replicas[i], want.Replicas[i])
		}
	}
}

func TestFromProto_NilAndEmpty(t *testing.T) {
	for name, in := range map[string]*pb.GetStateHashesResponse{
		"nil":   nil,
		"empty": {},
	} {
		got := FromProto(in)
		if got == nil || got.NodeID != "" || got.Replicas == nil || len(got.Replicas) != 0 {
			t.Fatalf("%s: FromProto = %+v, want an empty non-nil response", name, got)
		}
	}
}
