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

//go:build !integration

package main

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// The service doubles the success-path test below uses live in
// service_doubles_test.go, which every build of this package compiles.

// ---------------------------------------------------------------------------
// startDynamicMembership success-path test
// ---------------------------------------------------------------------------

// TestStartDynamicMembership_SuccessPath covers start.go:1953.2,1953.17
// (the "return mgr, nil" success path). All three supplementary services
// (lease, MVCC, watch) are provided as in-memory mocks so embedded.New,
// sdkgo.NewClient, NewMembershipManager, and mgr.Start all succeed, and
// the function returns a non-nil manager without error.
func TestStartDynamicMembership_SuccessPath(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := make(map[string][]byte)
	kvMock := newMockKVStore(store)
	adminMock := &minimalAdminServicer{}
	leaseMock := &mockLeaseServicer{}
	mvccMock := &mockMVCCKVServicer{mockKVServicer: &mockKVServicer{}}
	watchMock := &mockWatchServicer{}

	f := &startFlags{Config: qrdbconfig.Config{
		Raft: qrdbconfig.RaftConfig{
			ReplicaID:   1,
			RaftAddress: "127.0.0.1:63099",
			ShardID:     1,
		},
		Discovery: qrdbconfig.DiscoveryConfig{MinPeers: 3},
	}}

	mgr, err := startDynamicMembership(ctx, f, kvMock, adminMock, mvccMock, leaseMock, watchMock, nil, nil)
	require.NoError(t, err, "startDynamicMembership must succeed with valid mock services")
	require.NotNil(t, mgr)

	// Signal shutdown; mgr.Close cancels the run context and waits for
	// background goroutines to drain before deregistering the member lease.
	cancel()
	if closeErr := mgr.Close(); closeErr != nil {
		t.Logf("mgr.Close() = %v (acceptable on test shutdown)", closeErr)
	}
}
