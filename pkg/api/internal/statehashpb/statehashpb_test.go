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

package statehashpb

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

func TestToProto_CarriesEveryField(t *testing.T) {
	got := ToProto(&service.StateHashesResponse{
		NodeID: "node-a",
		Replicas: []service.ReplicaStateHash{
			{TenantID: "acme", ShardID: 3, ReplicaID: 2, AppliedIndex: 40, Records: 7, Hash: "ab"},
			{ShardID: 4, ReplicaID: 1, Error: "replica not loaded"},
		},
	})
	if got.GetNodeId() != "node-a" || len(got.GetReplicas()) != 2 {
		t.Fatalf("response = %v", got)
	}
	r := got.GetReplicas()[0]
	if r.GetTenantId() != "acme" || r.GetShardId() != 3 || r.GetReplicaId() != 2 ||
		r.GetAppliedIndex() != 40 || r.GetRecords() != 7 || r.GetHash() != "ab" || r.GetError() != "" {
		t.Fatalf("replica 0 = %v", r)
	}
	if e := got.GetReplicas()[1]; e.GetError() != "replica not loaded" || e.GetHash() != "" || e.GetTenantId() != "" {
		t.Fatalf("replica 1 = %v", e)
	}
}

func TestToProto_NilAndEmpty(t *testing.T) {
	if got := ToProto(nil); got == nil || got.GetNodeId() != "" || len(got.GetReplicas()) != 0 {
		t.Fatalf("ToProto(nil) = %v, want an empty response", got)
	}
	got := ToProto(&service.StateHashesResponse{NodeID: "n"})
	if got.GetNodeId() != "n" || len(got.GetReplicas()) != 0 {
		t.Fatalf("ToProto(no replicas) = %v", got)
	}
}
