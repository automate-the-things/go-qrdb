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

package service

import (
	"context"
	"errors"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/stretchr/testify/require"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

// TestLeaderTransferLapsed_FollowsRaft proves on a real group what a repeated
// leadership transfer waits for: the leader reports the transfer to a stopped
// replica as active, and as over once Raft has given it up, on a shard whose
// state machine keeps no leases.
func TestLeaderTransferLapsed_FollowsRaft(t *testing.T) {
	t.Parallel()

	const shardID = uint64(9103)
	const readTimeout = time.Second
	c := raftharness.NewCluster(t, 3)
	startImportLeaderClusterShard(t, c, shardID)

	leaderIdx, leaderID := waitForLeaderExcept(t, c.Hosts, shardID, nil)
	targetIdx := (leaderIdx + 1) % len(c.Hosts)
	host := alwaysEnabledHost{raftbackend.New(c.Hosts[leaderIdx])}
	lapsed := leaderTransferLapsed(host, shardID)
	idle := func() bool { return lapsed(context.Background(), readTimeout) == nil }
	require.Eventually(t, idle, raftharness.Bound, 20*time.Millisecond, "a leader without a transfer reports one")

	require.NoError(t, c.Hosts[targetIdx].StopShard(shardID))
	require.NoError(t, host.RequestLeaderTransfer(context.Background(), shardID, uint64(targetIdx+1)))

	var last error
	require.Eventually(t, func() bool {
		last = lapsed(context.Background(), readTimeout)
		return last != nil
	}, raftharness.Bound, 10*time.Millisecond, "the transfer to a stopped replica was never reported active")
	require.ErrorIs(t, last, quicraft.ErrTransferInProgress)

	require.Eventually(t, idle, raftharness.Bound, 20*time.Millisecond, "the transfer to a stopped replica never lapsed")
	id, known, err := c.Hosts[leaderIdx].LeaderID(shardID)
	require.NoError(t, err)
	require.True(t, known)
	require.Equal(t, leaderID, id, "leadership moved without a target")
}

// TestLeaderTransferLapsed_NeedsAnAnswer pins which outcomes of the read let a
// repeated transfer go: an answer, and a state machine's refusal of the query.
// Raft reports every other error without having looked at the transfer, or
// because of it.
func TestLeaderTransferLapsed_NeedsAnAnswer(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		read   error
		lapsed bool
	}{
		{"answered", nil, true},
		{"query unknown to the state machine", &fakeUnsupportedQueryTypeError{unsupported: true}, true},
		{"no lessor behind the state machine", &fakeUnsupportedQueryTypeError{}, true},
		{"query unknown to a vector state machine", &statemachine.IncompleteDataError{Reason: "unsupported query type"}, true},
		{"transfer active", quicraft.ErrTransferInProgress, false},
		{"timed out in Raft", quicraft.ErrTimeout, false},
		{"busy", quicraft.ErrSystemBusy, false},
		{"shard not ready", quicraft.ErrShardNotReady, false},
		{"aborted", quicraft.ErrAborted, false},
		{"not the leader", quicraft.ErrNotLeader, false},
		{"unknown failure", errors.New("read failed"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			host := &mockHost{syncReadFn: func(context.Context, uint64, any) (any, error) { return nil, tc.read }}
			err := leaderTransferLapsed(host, 7)(context.Background(), time.Second)
			if tc.lapsed {
				require.NoError(t, err)
				return
			}
			require.Error(t, err, "the repeat was let go")
		})
	}
}
