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

package ceremony

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// restoreStateMetaPath is where the barriers of these tests keep their
// metadata, beside the sealed root key.
const restoreStateMetaPath = "test/root-key.meta"

// enrollingStore returns the store of an M-of-N ceremony that keyed its
// barrier and whose holders have not claimed.
func enrollingStore(t *testing.T) seal.StorageBackend {
	t.Helper()
	e := newHolderEnv(t, 2, 2)
	alice := newHolder(t, "alice", seal.RoleSecurityOfficer)
	bob := newHolder(t, "bob", seal.RoleSecurityOfficer)
	res, err := e.svc.Initialize(context.Background(), e.ca, initOpts(2, alice, bob))
	require.NoError(t, err)
	require.Equal(t, StateEnrolling, res.State)
	return e.backend
}

// TestRestoreState_UnreadableBarrierStatusRefusesInitialize: a restarted
// ceremony over a barrier whose metadata does not parse does not know that the
// barrier was never initialized, so it refuses to initialize it.
func TestRestoreState_UnreadableBarrierStatusRefusesInitialize(t *testing.T) {
	ctx := context.Background()
	store := enrollingStore(t)
	require.NoError(t, store.Put(ctx, restoreStateMetaPath, []byte("not-json")))

	svc := newTestCeremonyService(t, &CeremonyConfig{DataDir: t.TempDir()}, shamirBarrier(t, store, 2, 2))
	require.Equal(t, StateRestoreFailed, svc.State())

	_, err := svc.Initialize(ctx, newMockCA(t), &InitializeOptions{SOPin: "123456", UserPin: "654321", AdminGenerate: true})
	require.ErrorIs(t, err, ErrRestoreFailed)
}

// TestRestoreState_ShamirRootKeyWithoutMetadataIsEnrolling: a barrier that
// kept no metadata beside its root key is initialized all the same.
func TestRestoreState_ShamirRootKeyWithoutMetadataIsEnrolling(t *testing.T) {
	store := enrollingStore(t)
	require.NoError(t, store.Delete(context.Background(), restoreStateMetaPath))

	svc := newTestCeremonyService(t, &CeremonyConfig{DataDir: t.TempDir()}, shamirBarrier(t, store, 2, 2))
	require.Equal(t, StateEnrolling, svc.State())
}
