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

package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// replicaStateAdmin is a mockAdminService that can read replica states, as
// the real AdminService can.
type replicaStateAdmin struct {
	*mockAdminService
	replicaStatesFn func(ctx context.Context, shardID uint64) (*service.ReplicaStatesResponse, error)
}

func (a *replicaStateAdmin) ReplicaStates(ctx context.Context, shardID uint64) (*service.ReplicaStatesResponse, error) {
	return a.replicaStatesFn(ctx, shardID)
}

var _ service.ReplicaStateReader = (*replicaStateAdmin)(nil)

func TestHandleGetReplicaStates_Success(t *testing.T) {
	var gotShard uint64
	want := &service.ReplicaStatesResponse{NodeID: "node-1", Replicas: []service.ReplicaState{
		{ShardID: 3, ReplicaID: 2, AppliedIndex: 48211, Hash: 1<<63 + 5},
	}}
	admin := &replicaStateAdmin{mockAdminService: newMockAdminService(),
		replicaStatesFn: func(_ context.Context, shardID uint64) (*service.ReplicaStatesResponse, error) {
			gotShard = shardID
			return want, nil
		}}
	req := buildCallToolRequest(t, "qrdb_replica_states", map[string]any{"shard_id": float64(3)})
	result, err := handleGetReplicaStates(admin)(context.Background(), req)
	if err != nil {
		t.Fatalf("handleGetReplicaStates: %v", err)
	}
	if gotShard != 3 {
		t.Fatalf("shard passed to the service = %d, want 3", gotShard)
	}
	var got service.ReplicaStatesResponse
	if err := json.Unmarshal([]byte(resultText(t, result)), &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !reflect.DeepEqual(&got, want) {
		t.Fatalf("result = %+v, want %+v; the full 64-bit hash must survive the text", got, want)
	}
}

func TestHandleGetReplicaStates_NoShardReadsEveryShard(t *testing.T) {
	gotShard := uint64(99)
	admin := &replicaStateAdmin{mockAdminService: newMockAdminService(),
		replicaStatesFn: func(_ context.Context, shardID uint64) (*service.ReplicaStatesResponse, error) {
			gotShard = shardID
			return &service.ReplicaStatesResponse{NodeID: "node-1", Replicas: []service.ReplicaState{}}, nil
		}}
	req := buildCallToolRequest(t, "qrdb_replica_states", map[string]any{})
	if _, err := handleGetReplicaStates(admin)(context.Background(), req); err != nil {
		t.Fatalf("handleGetReplicaStates: %v", err)
	}
	if gotShard != 0 {
		t.Fatalf("shard passed to the service = %d, want 0", gotShard)
	}
}

func TestHandleGetReplicaStates_ServiceError(t *testing.T) {
	admin := &replicaStateAdmin{mockAdminService: newMockAdminService(),
		replicaStatesFn: func(context.Context, uint64) (*service.ReplicaStatesResponse, error) {
			return nil, &service.ReplicaNotHostedError{ShardID: 9}
		}}
	req := buildCallToolRequest(t, "qrdb_replica_states", map[string]any{"shard_id": float64(9)})
	_, err := handleGetReplicaStates(admin)(context.Background(), req)
	var toolErr *ToolError
	if !errors.As(err, &toolErr) || toolErr.Tool != "qrdb_replica_states" {
		t.Fatalf("err = %v, want *ToolError for qrdb_replica_states", err)
	}
	var nh *service.ReplicaNotHostedError
	if !errors.As(err, &nh) {
		t.Fatalf("err = %v does not carry *service.ReplicaNotHostedError", err)
	}
}

func TestHandleGetReplicaStates_AdminServiceCannotRead(t *testing.T) {
	req := buildCallToolRequest(t, "qrdb_replica_states", map[string]any{})
	_, err := handleGetReplicaStates(newMockAdminService())(context.Background(), req)
	var un *service.ReplicaStateReadUnsupportedError
	if !errors.As(err, &un) {
		t.Fatalf("err = %v, want *service.ReplicaStateReadUnsupportedError", err)
	}
}

func TestToolGetReplicaStates_ShardIDOptional(t *testing.T) {
	tool := toolGetReplicaStates()
	if tool.Name != "qrdb_replica_states" {
		t.Fatalf("name = %q", tool.Name)
	}
	if _, ok := tool.InputSchema.Properties["shard_id"]; !ok {
		t.Fatal("schema has no shard_id")
	}
	for _, r := range tool.InputSchema.Required {
		if r == "shard_id" {
			t.Fatal("shard_id is required; omitting it must read every shard")
		}
	}
}
