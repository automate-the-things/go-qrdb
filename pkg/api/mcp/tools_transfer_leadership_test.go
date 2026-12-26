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
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// leaderTransferAdmin is a mockAdminService that also implements
// service.LeaderTransferrer.
type leaderTransferAdmin struct {
	*mockAdminService
	transferFn func(ctx context.Context, shardID, replicaID uint64) error
}

// TransferLeadership implements service.LeaderTransferrer.
func (m *leaderTransferAdmin) TransferLeadership(ctx context.Context, shardID, replicaID uint64) error {
	return m.transferFn(ctx, shardID, replicaID)
}

var _ service.LeaderTransferrer = (*leaderTransferAdmin)(nil)

func TestHandleTransferLeadership_Success(t *testing.T) {
	var gotShardID, gotReplicaID uint64
	handler := handleTransferLeadership(&leaderTransferAdmin{
		mockAdminService: newMockAdminService(),
		transferFn: func(_ context.Context, shardID, replicaID uint64) error {
			gotShardID, gotReplicaID = shardID, replicaID
			return nil
		},
	})

	result, err := handler(context.Background(), buildCallToolRequest(t, "qrdb_transfer_leadership", map[string]any{
		"shard_id":   float64(1),
		"replica_id": float64(3),
	}))
	if err != nil {
		t.Fatalf("handleTransferLeadership: %v", err)
	}
	if text := resultText(t, result); text != "ok" {
		t.Errorf("result = %q, want ok", text)
	}
	if gotShardID != 1 || gotReplicaID != 3 {
		t.Fatalf("transfer(shard=%d, replica=%d), want (1, 3)", gotShardID, gotReplicaID)
	}
}

func TestHandleTransferLeadership_MissingArguments(t *testing.T) {
	handler := handleTransferLeadership(&leaderTransferAdmin{
		mockAdminService: newMockAdminService(),
		transferFn: func(context.Context, uint64, uint64) error {
			t.Fatal("an incomplete request reached the service")
			return nil
		},
	})

	for name, args := range map[string]map[string]any{
		"shard_id":   {"replica_id": float64(3)},
		"replica_id": {"shard_id": float64(1)},
	} {
		t.Run(name, func(t *testing.T) {
			result, err := handler(context.Background(), buildCallToolRequest(t, "qrdb_transfer_leadership", args))
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !result.IsError {
				t.Fatalf("expected an error result for a missing %s", name)
			}
		})
	}
}

func TestHandleTransferLeadership_Unsupported(t *testing.T) {
	handler := handleTransferLeadership(newMockAdminService())

	_, err := handler(context.Background(), buildCallToolRequest(t, "qrdb_transfer_leadership", map[string]any{
		"shard_id":   float64(1),
		"replica_id": float64(3),
	}))
	var unsupported *service.LeaderTransferUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("err = %v (%T), want *LeaderTransferUnsupportedError", err, err)
	}
}

func TestHandleTransferLeadership_TimeoutEnvelopeCarriesTheRefusal(t *testing.T) {
	want := &service.LeaderTransferTimeoutError{ShardID: 1, FromReplicaID: 1, ToReplicaID: 3, Timeout: 5 * time.Second}
	handler := handleTransferLeadership(&leaderTransferAdmin{
		mockAdminService: newMockAdminService(),
		transferFn:       func(context.Context, uint64, uint64) error { return want },
	})

	_, err := handler(context.Background(), buildCallToolRequest(t, "qrdb_transfer_leadership", map[string]any{
		"shard_id":   float64(1),
		"replica_id": float64(3),
	}))
	if err == nil {
		t.Fatal("expected the timeout")
	}

	env, ok := classifiedToolError("qrdb_transfer_leadership", err).StructuredContent.(*wire.ErrorEnvelope)
	if !ok {
		t.Fatal("tool error carries no envelope")
	}
	if env.Error.Code != wire.CodeUnavailable {
		t.Errorf("code = %v, want Unavailable", env.Error.Code)
	}
	if env.Error.Reason != replicaforward.ReasonLeaderTransferTimeout {
		t.Fatalf("reason = %q, want %s", env.Error.Reason, replicaforward.ReasonLeaderTransferTimeout)
	}
	got, err := replicaforward.ParseLeaderTransferTimeout(env.Error.Metadata)
	if err != nil {
		t.Fatalf("ParseLeaderTransferTimeout: %v", err)
	}
	if *got != *want {
		t.Fatalf("rebuilt %+v, want %+v", *got, *want)
	}
}
