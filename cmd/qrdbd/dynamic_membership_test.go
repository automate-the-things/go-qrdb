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
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestStartDynamicMembership_SuccessPath verifies that
// startDynamicMembership returns a running manager. All three supplementary
// services (lease, MVCC, watch) are provided as in-memory mocks so
// embedded.New, sdkgo.NewClient, NewMembershipManager, and mgr.Start all
// succeed, and the function returns a non-nil manager without error.
//
// The service doubles live in service_doubles_test.go, which every build of
// this package compiles.
func TestStartDynamicMembership_SuccessPath(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := make(map[string][]byte)
	kvMock := newMockKVStore(store)
	adminMock := &minimalAdminServicer{}
	leaseMock := &mockLeaseServicer{}
	mvccMock := &mockMVCCKVServicer{mockKVServicer: &mockKVServicer{}}
	watchMock := &mockWatchServicer{}

	f := &startFlags{
		replicaID:       1,
		raftAddress:     "127.0.0.1:63099",
		shardID:         1,
		clusterMinPeers: 3,
	}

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

// TestStartDynamicMembership_EmbeddedNewError passes a nil KVServicer so
// that embedded.New returns an error, which startDynamicMembership returns
// early.
func TestStartDynamicMembership_EmbeddedNewError(t *testing.T) {
	f := &startFlags{
		replicaID:       1,
		raftAddress:     "127.0.0.1:63001",
		shardID:         1,
		clusterMinPeers: 3,
	}

	// Pass nil for kvSvc so embedded.New returns an error.
	_, err := startDynamicMembership(context.Background(), f, nil, nil, nil, nil, nil, nil, nil)
	require.Error(t, err, "startDynamicMembership must propagate embedded.New error")
}

// TestRunStart_DynamicMembership_StartsOnPebble starts a node with dynamic
// membership on the default "pebble" state machine.
//
// "pebble" keeps no MVCC revision history. Membership registration is a
// lease-attached put, which pebble applies, and the revision read-back is
// not required on such a state machine (service.MVCCKVService.PutWithLease).
// The node must therefore register and reach its listener: a runStart that
// returns early, with any error, fails the test.
func TestRunStart_DynamicMembership_StartsOnPebble(t *testing.T) {
	registered := make(chan struct{}, 1)
	orig := dynamicMembershipStarted
	t.Cleanup(func() { dynamicMembershipStarted = orig })
	dynamicMembershipStarted = func() {
		select {
		case registered <- struct{}{}:
		default:
		}
	}

	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
		f := fullStartFlags(t.TempDir(), p) // pebble: no MVCC revision history
		f.dynamicMembership = true
		return runStartLaunch(t, f, hookFired(registered))
	})
	if runErr := signalUntilReturn(t, done, syscall.SIGTERM); runErr != nil {
		t.Fatalf("runStart with dynamic membership on pebble did not start cleanly: %v", runErr)
	}
	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
}
