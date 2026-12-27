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

package credentials

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// newCancellingManualService returns a manual-strategy service whose
// operations are admitted and then find ctx cancelled, so the step that
// seals the value into an enclave is the first to see the cancellation.
func newCancellingManualService(t *testing.T) (*CredentialService, context.Context) {
	t.Helper()
	svc, err := NewCredentialService(&Config{Strategy: StrategyManual}, nil, testLogger())
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	svc.testHooks.afterAdmit = cancel
	return svc, ctx
}

// manualHolds reports whether the manual store holds a value for name.
func manualHolds(svc *CredentialService, name string) bool {
	svc.mu.RLock()
	defer svc.mu.RUnlock()
	_, ok := svc.manualCreds[name]
	return ok
}

// A manual store, submit or rotation whose ctx ends before the value is
// sealed fails with the cancellation and stores nothing.
func TestManual_SealFailureStoresNothing(t *testing.T) {
	t.Run("store", func(t *testing.T) {
		svc, ctx := newCancellingManualService(t)
		err := svc.StoreCredential(ctx, "db", []byte("secret"))
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, manualHolds(svc, "db"))
	})

	t.Run("submit", func(t *testing.T) {
		svc, err := NewCredentialService(&Config{Strategy: StrategyManual}, nil, testLogger())
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err = svc.SubmitCredential(ctx, "db", []byte("secret"))
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, manualHolds(svc, "db"))
		// The refused submit did not take the name: a later one succeeds.
		require.NoError(t, svc.SubmitCredential(context.Background(), "db", []byte("secret")))
		require.True(t, manualHolds(svc, "db"))
	})

	t.Run("rotate creating version 1", func(t *testing.T) {
		svc, ctx := newCancellingManualService(t)
		res, err := svc.RotateCredential(ctx, "db", RotateOptions{NewValue: []byte("secret")})
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, res)
		require.False(t, manualHolds(svc, "db"))
	})
}
