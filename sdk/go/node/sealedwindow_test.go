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

package node

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
)

// TestServeSealedWindow_NilNode verifies the typed error on a nil node.
func TestServeSealedWindow_NilNode(t *testing.T) {
	err := ServeSealedWindow(context.Background(), nil)
	var cfgErr *ConfigError
	require.ErrorAs(t, err, &cfgErr)
}

// TestServeSealedWindow_SealedNodeWithNoPendingBoot: a sealed node that
// holds no pending boot has nothing to serve the window for, and refuses
// with a ConfigError naming the node.
func TestServeSealedWindow_SealedNodeWithNoPendingBoot(t *testing.T) {
	barrier, closeBarrier := newTestBarrier(t)
	defer closeBarrier()
	n := &Node{}
	n.barrier.Store(barrier)
	require.True(t, n.IsSealed(), "precondition: the node must report sealed")
	var cfgErr *ConfigError
	require.ErrorAs(t, ServeSealedWindow(context.Background(), n), &cfgErr)
	assert.Equal(t, "node", cfgErr.Field)
}

// TestServeSealedWindow_UnsealedNodeIsNoop verifies that a node without a
// seal barrier (seal disabled) returns nil immediately — there is no
// sealed window to serve.
func TestServeSealedWindow_UnsealedNodeIsNoop(t *testing.T) {
	n := &Node{} // no barrier → IsSealed() == false
	require.NoError(t, ServeSealedWindow(context.Background(), n))
}

// TestServeSealedWindow_CanceledContext verifies that canceling ctx while
// the barrier is still sealed tears the listener down and returns
// *server.SealedWindowCanceledError.
func TestServeSealedWindow_CanceledContext(t *testing.T) {
	dataDir := t.TempDir()
	cfg := sealedStandaloneConfig(t, dataDir)

	n, err := NewStandaloneNode(context.Background(), cfg, nil)
	require.NoError(t, err)
	require.True(t, n.IsSealed())
	defer func() { require.NoError(t, n.Close()) }()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // pre-canceled: the wait loop must exit on its first select

	err = ServeSealedWindow(ctx, n)
	var canceled *server.SealedWindowCanceledError
	require.ErrorAs(t, err, &canceled)
	assert.True(t, n.IsSealed(), "node must remain sealed after canceled wait")
}

// TestServeSealedWindow_ReturnsOnUnseal verifies the full sealed-window
// flow: the listener blocks while sealed, observes the operator-driven
// unseal, tears down, and returns nil; the node then completes its boot
// via Unseal with the barrier already unsealed.
func TestServeSealedWindow_ReturnsOnUnseal(t *testing.T) {
	dataDir := t.TempDir()
	cfg := sealedStandaloneConfig(t, dataDir)

	n, err := NewStandaloneNode(context.Background(), cfg, nil)
	require.NoError(t, err)
	require.True(t, n.IsSealed())

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- ServeSealedWindow(ctx, n)
	}()

	// Drive the unseal the way an operator would through the barrier API
	// (Initialize on a fresh barrier both initializes and unseals it).
	creds := seal.MustCredentials(context.Background(), []byte("window-passphrase"))
	initErr := n.barrier.Load().Initialize(context.Background(), creds)
	if initErr != nil && !errors.Is(initErr, seal.ErrAlreadyInitialized) {
		t.Fatalf("barrier initialize: %v", initErr)
	}
	require.False(t, n.barrier.Load().IsSealed(), "barrier must be unsealed")

	select {
	case err := <-serveErr:
		require.NoError(t, err, "ServeSealedWindow must return nil once unsealed")
	case <-ctx.Done():
		t.Fatal("ServeSealedWindow did not observe the unseal in time")
	}

	// Complete the boot: the barrier is already unsealed, so Unseal runs
	// straight into the pending data-plane build.
	require.NoError(t, n.Unseal(context.Background(), creds))
	assert.False(t, n.IsSealed())
	assert.NotNil(t, n.Server(), "server must be wired after boot completes")
	require.NoError(t, n.Close())
}

// TestSealedWindowOptions_CarryThePINBackend proves the sealed-window
// listener serves the node's PIN backend, as the daemon's does: the node's
// own seal-store backend by default, the caller's when one is injected.
func TestSealedWindowOptions_CarryThePINBackend(t *testing.T) {
	cfg := sealedStandaloneConfig(t, t.TempDir())
	n, err := NewStandaloneNode(context.Background(), cfg, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	require.True(t, n.IsSealed())

	got := server.ResolveCryptoOptions(n.sealedWindowOptions(nil)...).PINBackend
	require.NotNil(t, got, "the sealed window must serve a PIN backend")
	assert.Same(t, n.sealPINBackend, got, "by default the node's own seal-store backend")

	// An injected backend wins, as the one decorated instance its option
	// carries: the option installs the node's SO PIN lockout around it once.
	injected := server.WithPINBackend(pintest.NewBackend(t))
	want := server.ResolveCryptoOptions(injected).PINBackend
	got = server.ResolveCryptoOptions(n.sealedWindowOptions([]server.ServerOption{injected})...).PINBackend
	assert.Same(t, want, got, "an injected backend wins")
	assert.Same(t, got, pin.NewLockoutBackend(got), "the injected backend carries the SO PIN lockout")
}

func TestSealedWindowConfig_ClusteredBoot(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	n := &Node{pendingClustered: &pendingClusteredBoot{cfg: cfg}}
	if got := n.sealedWindowConfig(); got != cfg {
		t.Fatalf("sealedWindowConfig = %p; want the pending clustered boot's config %p", got, cfg)
	}
}
