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

package seal

import (
	"testing"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestStampNoneOriginSealedState pins the recovery-over-none contract:
// quicraft's Initialize deliberately leaves a StrategyNone blob without a
// metadata MAC, and the recovery unseal -- which runs the full MAC
// verification with the reconstructed root key -- must stamp exactly that
// shape and no other. Without the stamp, every recovery of a
// none-initialized barrier failed closed with
// ErrSealedStateUnauthenticated ("carries no metadata MAC").
func TestStampNoneOriginSealedState(t *testing.T) {
	b := &StorageBarrier{config: BarrierConfig{DeploymentID: 7}}
	rootKey := make([]byte, 32)
	for i := range rootKey {
		rootKey[i] = byte(i)
	}

	t.Run("none-origin unstamped blob is stamped", func(t *testing.T) {
		sealed := &SealedRootKey{Strategy: StrategyNone, Epoch: 1}
		require.NoError(t, b.stampNoneOriginSealedState(rootKey, sealed))
		assert.NotEmpty(t, sealed.StateMAC, "the recovered root key must stamp the MAC")
	})

	t.Run("already-stamped blob untouched", func(t *testing.T) {
		sealed := &SealedRootKey{Strategy: StrategyNone, Epoch: 1}
		require.NoError(t, quicraftseal.StampSealedStateMACWithRootKey(rootKey, 7, sealed))
		before := append([]byte(nil), sealed.StateMAC...)
		require.NoError(t, b.stampNoneOriginSealedState(rootKey, sealed))
		assert.Equal(t, before, sealed.StateMAC)
	})

	t.Run("key-holding strategy blob untouched", func(t *testing.T) {
		// A passphrase-sealed blob with a stripped MAC must NOT be blessed
		// here -- it fails closed inside Unseal instead.
		sealed := &SealedRootKey{Strategy: StrategyPassphrase, Epoch: 1}
		require.NoError(t, b.stampNoneOriginSealedState(rootKey, sealed))
		assert.Empty(t, sealed.StateMAC)
	})

	t.Run("nil blob is a no-op", func(t *testing.T) {
		require.NoError(t, b.stampNoneOriginSealedState(rootKey, nil))
	})
}
