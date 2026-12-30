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

package unix

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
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

func TestTransferLeadership(t *testing.T) {
	var gotShardID, gotReplicaID uint64
	adminSvc := &leaderTransferAdmin{
		mockAdminService: newMockAdminService(),
		transferFn: func(_ context.Context, shardID, replicaID uint64) error {
			gotShardID, gotReplicaID = shardID, replicaID
			return nil
		},
	}
	tr, cleanup := connectTransport(t, newMockKVService(), adminSvc)
	defer cleanup()

	if err := tr.TransferLeadership(context.Background(), 1, 3); err != nil {
		t.Fatalf("TransferLeadership: %v", err)
	}
	if gotShardID != 1 || gotReplicaID != 3 {
		t.Fatalf("transfer(shard=%d, replica=%d), want (1, 3)", gotShardID, gotReplicaID)
	}
}

func TestTransferLeadership_TimeoutCarriesTheRefusal(t *testing.T) {
	want := &service.LeaderTransferTimeoutError{ShardID: 1, FromReplicaID: 1, ToReplicaID: 3, Timeout: 5 * time.Second}
	adminSvc := &leaderTransferAdmin{
		mockAdminService: newMockAdminService(),
		transferFn:       func(context.Context, uint64, uint64) error { return want },
	}
	tr, cleanup := connectTransport(t, newMockKVService(), adminSvc)
	defer cleanup()

	err := tr.TransferLeadership(context.Background(), 1, 3)
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("err = %v (%T), want *transport.RequestError", err, err)
	}
	if reqErr.Reason != replicaforward.ReasonLeaderTransferTimeout {
		t.Fatalf("reason = %q, want %s", reqErr.Reason, replicaforward.ReasonLeaderTransferTimeout)
	}
	got, parseErr := replicaforward.ParseLeaderTransferTimeout(reqErr.Metadata)
	if parseErr != nil {
		t.Fatalf("ParseLeaderTransferTimeout: %v", parseErr)
	}
	if *got != *want {
		t.Fatalf("rebuilt %+v, want %+v", *got, *want)
	}
}

func TestTransferLeadership_Unsupported(t *testing.T) {
	tr, cleanup := connectTransport(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	err := tr.TransferLeadership(context.Background(), 1, 3)
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("err = %v (%T), want *transport.CapabilityUnsupportedError", err, err)
	}
}

func TestTransferLeadership_OnClosedTransport(t *testing.T) {
	tr, cleanup := connectTransport(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_ = tr.Close()
	err := tr.TransferLeadership(context.Background(), 1, 3)
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("err = %v (%T), want *transport.ClosedError", err, err)
	}
}
