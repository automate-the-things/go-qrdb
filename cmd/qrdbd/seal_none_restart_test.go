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
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// bootSealSubsystem opens the seal subsystem on dir under strategy, the way
// each qrdbd start does, and closes it when the test ends.
func bootSealSubsystem(t *testing.T, dir, strategy string) *sealSubsystem {
	t.Helper()
	f := &startFlags{Config: qrdbconfig.Config{
		Seal: qrdbconfig.SealConfig{Strategy: strategy, RootKeyPath: "seal-root"},
		Raft: qrdbconfig.RaftConfig{
			DataDir:      dir,
			DeploymentID: 1,
		},
		Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}
	sub, err := initSealSubsystem(f, context.Background(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sub.Close() })
	return sub
}

// TestInitSealSubsystem_NoneBarrierUnsealsItselfOnRestart proves the
// contract in docs/seal/README.md and docs/cluster-verification: a node whose
// barrier was initialized under `none` opens it at boot, with no unseal call.
func TestInitSealSubsystem_NoneBarrierUnsealsItselfOnRestart(t *testing.T) {
	dir := t.TempDir()
	first := bootSealSubsystem(t, dir, string(seal.StrategyNone))
	require.True(t, first.SealBarrier.IsSealed(), "an uninitialized barrier stays sealed until it is initialized")
	require.NoError(t, first.SealBarrier.Initialize(context.Background(), seal.Credentials{}))
	require.False(t, first.SealBarrier.IsSealed())
	require.NoError(t, first.Close())

	restarted := bootSealSubsystem(t, dir, string(seal.StrategyNone))
	require.False(t, restarted.SealBarrier.IsSealed(), "a none barrier must unseal itself at boot")
}

// TestInitSealSubsystem_PassphraseBarrierStaysSealedOnRestart is the
// counterpart: a keyed barrier is never opened without its credential.
func TestInitSealSubsystem_PassphraseBarrierStaysSealedOnRestart(t *testing.T) {
	dir := t.TempDir()
	first := bootSealSubsystem(t, dir, string(seal.StrategyPassphrase))
	creds, err := seal.CredentialsFor(context.Background(), []byte("correct horse battery staple"))
	require.NoError(t, err)
	defer seal.DestroyCredentials(creds)
	require.NoError(t, first.SealBarrier.Initialize(context.Background(), creds))
	require.NoError(t, first.Close())

	restarted := bootSealSubsystem(t, dir, string(seal.StrategyPassphrase))
	require.True(t, restarted.SealBarrier.IsSealed(), "a passphrase barrier must stay sealed at boot")
}

// TestUnsealNoneBarrier_LeavesUninitializedBarrierSealed proves the boot-time
// unseal never initializes: first boot belongs to the operator's init.
func TestUnsealNoneBarrier_LeavesUninitializedBarrierSealed(t *testing.T) {
	sub := bootSealSubsystem(t, t.TempDir(), string(seal.StrategyNone))
	require.NoError(t, unsealNoneBarrier(context.Background(), sub.SealBarrier))
	require.True(t, sub.SealBarrier.IsSealed())
	require.Empty(t, sub.SealBarrier.PersistedStrategy(context.Background()), "no root key may be persisted")
}

// TestUnsealNoneBarrier_AlreadyUnsealedIsNoop proves a second call is harmless.
func TestUnsealNoneBarrier_AlreadyUnsealedIsNoop(t *testing.T) {
	sub := bootSealSubsystem(t, t.TempDir(), string(seal.StrategyNone))
	require.NoError(t, sub.SealBarrier.Initialize(context.Background(), seal.Credentials{}))
	require.NoError(t, unsealNoneBarrier(context.Background(), sub.SealBarrier))
	require.False(t, sub.SealBarrier.IsSealed())
}

// TestUnsealNoneBarrier_StandingSOIntentKeepsBarrierSealedAcrossRestart pins
// go-qrdb#1129's round-5 finding on the real none-strategy boot path: a
// process that dies between barrier init and the system SO record write
// leaves the SO intent standing, and the restart must not auto-unseal into a
// first boot without the SO. Once the retried ceremony records the SO and
// clears the intent, the next boot unseals itself again.
func TestUnsealNoneBarrier_StandingSOIntentKeepsBarrierSealedAcrossRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	first := bootSealSubsystem(t, dir, string(seal.StrategyNone))
	require.NoError(t, first.SealBarrier.MarkSystemSOIntent(ctx))
	require.NoError(t, first.SealBarrier.Initialize(ctx, seal.Credentials{}))
	require.NoError(t, first.Close()) // crash before the SO record write

	restarted := bootSealSubsystem(t, dir, string(seal.StrategyNone))
	require.True(t, restarted.SealBarrier.IsSealed(), "a standing SO intent must keep the none barrier sealed")
	pending, err := restarted.SealBarrier.SystemSOIntent(ctx)
	require.NoError(t, err)
	require.True(t, pending)

	require.NoError(t, restarted.SealBarrier.ClearSystemSOIntent(ctx))
	require.NoError(t, restarted.Close())
	recovered := bootSealSubsystem(t, dir, string(seal.StrategyNone))
	require.False(t, recovered.SealBarrier.IsSealed(), "with the intent cleared the none barrier unseals itself")
}
