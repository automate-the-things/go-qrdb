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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
)

// ---------------------------------------------------------------------------
// kvstore_adapter.go: Exists (lines 97-107)
// ---------------------------------------------------------------------------

func TestKVServiceAdapter_Exists_Found(t *testing.T) {
	mock := &mockKVServicer{
		getFn: func(_ context.Context, key string) ([]byte, error) {
			if key == "existing" {
				return []byte("value"), nil
			}
			return nil, &service.KeyNotFoundError{Key: key}
		},
	}
	adapter := newKVServiceAdapter(mock, nil, nil)

	exists, err := adapter.Exists(context.Background(), "existing")
	require.NoError(t, err)
	assert.True(t, exists)
}

func TestKVServiceAdapter_Exists_NotFound(t *testing.T) {
	mock := &mockKVServicer{
		getFn: func(_ context.Context, _ string) ([]byte, error) {
			return nil, &service.KeyNotFoundError{Key: "missing"}
		},
	}
	adapter := newKVServiceAdapter(mock, nil, nil)

	exists, err := adapter.Exists(context.Background(), "missing")
	require.NoError(t, err)
	assert.False(t, exists)
}

func TestKVServiceAdapter_Exists_NilDataMeansAbsent(t *testing.T) {
	mock := &mockKVServicer{
		getFn: func(_ context.Context, _ string) ([]byte, error) {
			return nil, nil
		},
	}
	adapter := newKVServiceAdapter(mock, nil, nil)

	exists, err := adapter.Exists(context.Background(), "nil-key")
	require.NoError(t, err)
	assert.False(t, exists)
}

// ---------------------------------------------------------------------------
// start.go: defaultAuthFactors (line 1922)
// ---------------------------------------------------------------------------

func TestDefaultAuthFactors_ReturnsNil(t *testing.T) {
	factors := defaultAuthFactors()
	assert.Nil(t, factors,
		"standalone qrdbd registers no hardware auth factors at construction time")
}

func TestDefaultAuthFactors_CalledTwiceIsStable(t *testing.T) {
	a := defaultAuthFactors()
	b := defaultAuthFactors()
	assert.Equal(t, a, b, "defaultAuthFactors must be idempotent")
}

// ---------------------------------------------------------------------------
// start.go: startDynamicMembership error path (line 1572)
//
// The happy path requires a fully initialised host and is covered by the
// integration tests. The unit-testable seam is the error path: pass a nil
// KVServicer so that embedded.New returns an error, which causes
// startDynamicMembership to return early with that error.
// ---------------------------------------------------------------------------

func TestStartDynamicMembership_EmbeddedNewError(t *testing.T) {
	f := &startFlags{Config: qrdbconfig.Config{
		Raft: qrdbconfig.RaftConfig{
			ReplicaID:   1,
			RaftAddress: "127.0.0.1:63001",
			ShardID:     1,
		},
		Discovery: qrdbconfig.DiscoveryConfig{MinPeers: 3},
	}}

	// Pass nil for kvSvc so embedded.New returns an error.
	_, err := startDynamicMembership(context.Background(), f, nil, nil, nil, nil, nil, nil, nil)
	require.Error(t, err, "startDynamicMembership must propagate embedded.New error")
}

// ---------------------------------------------------------------------------
// start.go: resolveCreateFunc with backend qualifier (mirrors the test in
// coverage_boost_test.go which requires extra build tags)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// start.go: init — state machine type registrations exercised from init()
// (mirrors the tests in coverage_boost_test.go)
// ---------------------------------------------------------------------------

func TestInit_PebbleStateMachineRegisteredByInit(t *testing.T) {
	fn, err := resolveCreateFunc("pebble", "", statemachine.StorageConfig{})
	require.NoError(t, err)
	require.NotNil(t, fn, "pebble SM factory must be registered by init()")
}

func TestInit_MVCCStateMachineRegisteredByInit(t *testing.T) {
	fn, err := resolveCreateFunc("mvcc", "", statemachine.StorageConfig{})
	require.NoError(t, err)
	require.NotNil(t, fn, "mvcc SM factory must be registered by init()")
}
