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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/clock/clocktest"
	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
)

// TestWithClock_ReachesThePINLockoutAndTheClaimChallenge pins that the
// composer's clock reaches the node's two holder time gates: the SO PIN
// lockout over the node's seal store, and the ceremony's claim challenge.
func TestWithClock_ReachesThePINLockoutAndTheClaimChallenge(t *testing.T) {
	fake := clocktest.NewAt(time.Now().Add(-24 * time.Hour))
	n := newSeamNode(t, nil, WithClock(fake))

	b := n.sealPINBackend
	require.NotNil(t, b, "the node opens a PIN backend over its seal store")
	require.NoError(t, b.SetSOPIN(context.Background(), nil, pintest.Seal(t, "so-pin-1234")))
	for i := 0; i < auth.SOPINFreeFailures; i++ {
		require.ErrorIs(t, b.VerifySOPIN(context.Background(), pintest.Seal(t, "wrong-pin-0000")), pin.ErrPINInvalid)
	}
	status := b.GetLockoutStatus()
	require.True(t, status.IsLocked)
	require.True(t, status.LockoutUntil.Equal(fake.Now().Add(auth.SOPINBaseBackoff)),
		"the lockout runs on the composer's clock: locked until %v, want %v", status.LockoutUntil, fake.Now().Add(auth.SOPINBaseBackoff))
	fake.Advance(auth.SOPINBaseBackoff)
	require.NoError(t, b.VerifySOPIN(context.Background(), pintest.Seal(t, "so-pin-1234")), "the lockout lifts once the composer's clock passes the backoff")

	core := n.sealedWindowCeremonyCore()
	require.NotNil(t, core, "the node builds a ceremony service")
	require.Same(t, fake, core.HolderDeps().Clock, "the claim challenge runs on the composer's clock")
}

// TestWithClock_NilLeavesTheHolderGatesOnTheRealClock pins the default: a
// node built without a clock runs both gates on the wall clock.
func TestWithClock_NilLeavesTheHolderGatesOnTheRealClock(t *testing.T) {
	n := newSeamNode(t, nil)
	b := n.sealPINBackend
	require.NotNil(t, b)
	require.NoError(t, b.SetSOPIN(context.Background(), nil, pintest.Seal(t, "so-pin-1234")))
	for i := 0; i < auth.SOPINFreeFailures; i++ {
		require.ErrorIs(t, b.VerifySOPIN(context.Background(), pintest.Seal(t, "wrong-pin-0000")), pin.ErrPINInvalid)
	}
	require.WithinDuration(t, time.Now().Add(auth.SOPINBaseBackoff), b.GetLockoutStatus().LockoutUntil, time.Minute)

	core := n.sealedWindowCeremonyCore()
	require.NotNil(t, core)
	require.Nil(t, core.HolderDeps().Clock)
}
