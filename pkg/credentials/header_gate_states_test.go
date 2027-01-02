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
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// headerGateStates are the answers the two checks of a gate can give: whether
// every member reads sealed values, and whether it reads the sealed form with
// an algorithm header.
var headerGateStates = []struct{ active, writable bool }{
	{false, false},
	{false, true},
	{true, false},
	{true, true},
}

// seededUngatedStore returns a service over mem that holds "db" with the
// plaintext versions v1, v2 and v3, and the two checks of its gate, both false.
func seededUngatedStore(t *testing.T, mem Store, opts ...Option) (svc *CredentialService, active, writable *atomic.Bool) {
	t.Helper()
	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, mem, testLogger(), opts...)
	require.NoError(t, err)
	active, writable = new(atomic.Bool), new(atomic.Bool)
	svc.SetSealedFormatGate(active.Load, writable.Load)
	rotateTwiceWithGrace(t, svc, "db")
	return svc, active, writable
}

// requireNothingSealed fails when mem holds a sealed value or a key record.
func requireNothingSealed(t *testing.T, mem Store) {
	t.Helper()
	for key, value := range storeContents(t, mem) {
		require.False(t, isSealed([]byte(value)), "%s is sealed", key)
		require.False(t, strings.HasPrefix(key, KeyringKeyPrefix), "%s is stored", key)
	}
}

// The lifecycle mutations ask for the first check alone: they apply as soon as
// every member reads sealed values, whether or not the form with an algorithm
// header may be written, and store no sealed value themselves.
func TestHeaderGate_LifecycleAsksForSealedValuesAlone(t *testing.T) {
	ctx := context.Background()
	for _, state := range headerGateStates {
		t.Run(fmt.Sprintf("active=%t,writable=%t", state.active, state.writable), func(t *testing.T) {
			mem := seal.NewMemoryBackend()
			svc, active, writable := seededUngatedStore(t, mem)
			active.Store(state.active)
			writable.Store(state.writable)
			before := storeContents(t, mem)

			for _, op := range []struct {
				name string
				call func() error
			}{
				{"metadata", func() error { return svc.SetCredentialMetadata(ctx, "db", map[string]string{"k": "v"}) }},
				{"destroy", func() error { return svc.DestroyCredentialVersions(ctx, "db", 1) }},
				{"soft delete", func() error { return svc.SoftDeleteCredential(ctx, "db") }},
				{"undelete", func() error { return svc.UndeleteCredential(ctx, "db") }},
			} {
				err := op.call()
				if !state.active {
					require.ErrorIs(t, err, ErrLifecycleInactive, op.name)
					continue
				}
				require.NoError(t, err, op.name)
				if op.name == "soft delete" {
					_, err := svc.retrieveBytes(ctx, "db")
					require.ErrorIs(t, err, ErrCredentialDeleted)
				}
			}

			requireNothingSealed(t, mem)
			assert.Equal(t, "v3", retrieveString(t, svc, "db"))
			if !state.active {
				assert.Equal(t, before, storeContents(t, mem), "a refused mutation writes nothing")
				return
			}
			info, err := svc.DescribeCredential(ctx, "db")
			require.NoError(t, err)
			assert.Equal(t, map[string]string{"k": "v"}, info.Metadata)
			_, err = readVersion(svc, "db", 1)
			require.ErrorIs(t, err, ErrVersionDestroyed)
		})
	}
}
