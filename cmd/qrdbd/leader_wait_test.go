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

package main

import (
	"context"
	"errors"
	"testing"
	"time"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
)

// replacedLeaderWait is the wall time the leader wait used to give up after: 30
// polls with a backoff doubling from 50 ms to a 500 ms cap. It is here only so
// the budget tests can say that no configuration waits less than it did.
const replacedLeaderWait = 13250 * time.Millisecond

// TestWaitForLeaderElection_ReportsTheLeaderWaitAsAnAuthBootstrapStep asserts
// that the bootstrap wrapper keeps the typed cause recoverable.
func TestWaitForLeaderElection_ReportsTheLeaderWaitAsAnAuthBootstrapStep(t *testing.T) {
	node := &mockRaftNode{
		getLeaderFn: func(uint64) (uint64, bool, error) { return 0, false, nil },
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	err := waitForLeaderElection(ctx, node, 50*time.Millisecond, 3)
	var abe *AuthBootstrapError
	require.ErrorAs(t, err, &abe)
	assert.Equal(t, "wait for leader", abe.Step)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	var we *server.ShardLeaderWaitError
	assert.False(t, errors.As(err, &we), "an exhausted round of the budget must not end the wait: %v", err)
}

// TestLeaderWaitBudget_MultiNodeIsElectionsAtQuicraftDefaults: a clustered
// daemon leaves the election timeout to go-quicraft, so the budget follows
// go-quicraft's defaults.
func TestLeaderWaitBudget_MultiNodeIsElectionsAtQuicraftDefaults(t *testing.T) {
	f := multiNodeFlags()
	require.False(t, isSingleNode(f), "precondition: multi-node flags")

	electionTimeout := time.Duration(quicraftconfig.DefaultElectionRTT*quicraftconfig.DefaultRTTMillisecond) * time.Millisecond
	assert.Equal(t, leaderWaitElections*electionTimeout, leaderWaitBudget(f))
	assert.Greater(t, leaderWaitBudget(f), replacedLeaderWait)
}

// TestLeaderWaitBudget_SingleNodeIsElectionsAtTransportlessTuning: a
// single-node daemon elects on the transport-less tuning, so its budget is
// that much shorter -- and still no shorter than the wait it replaces.
func TestLeaderWaitBudget_SingleNodeIsElectionsAtTransportlessTuning(t *testing.T) {
	f := singleNodeFlags()
	require.True(t, isSingleNode(f), "precondition: single-node flags")

	electionTimeout := time.Duration(cluster.SingleNodeElectionRTT*cluster.TransportlessRTTMillisecond) * time.Millisecond
	assert.Equal(t, leaderWaitElections*electionTimeout, leaderWaitBudget(f))
	assert.GreaterOrEqual(t, leaderWaitBudget(f), replacedLeaderWait)
}

// TestLeaderWaitBudget_FounderWithATransportIsAtQuicraftDefaults: a founder
// alone in its peer list that has a Raft transport elects on go-quicraft's
// timing, and the budget follows the configuration actually built.
func TestLeaderWaitBudget_FounderWithATransportIsAtQuicraftDefaults(t *testing.T) {
	f := singleNodeFlags()
	f.raftCertificate, f.clusterJoinEnabled = true, true

	electionTimeout := time.Duration(quicraftconfig.DefaultElectionRTT*quicraftconfig.DefaultRTTMillisecond) * time.Millisecond
	assert.Equal(t, leaderWaitElections*electionTimeout, leaderWaitBudget(f))
}
