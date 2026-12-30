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
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// keyFaultBackend fails Put or Delete of one key while its switch is on.
type keyFaultBackend struct {
	StorageBackend
	putKey, deleteKey string
	failPut, failDel  atomic.Bool
}

func (f *keyFaultBackend) Put(ctx context.Context, key string, data []byte) error {
	if f.failPut.Load() && key == f.putKey {
		return errStorageInject
	}
	return f.StorageBackend.Put(ctx, key, data)
}

func (f *keyFaultBackend) Delete(ctx context.Context, key string) error {
	if f.failDel.Load() && key == f.deleteKey {
		return errStorageInject
	}
	return f.StorageBackend.Delete(ctx, key)
}

// newNoneBarrierWithRecoveryKeys returns a none barrier over a keyFaultBackend
// that holds recovery keys, and a passphrase sibling minted to replace its
// root key.
func newNoneBarrierWithRecoveryKeys(t *testing.T) (src, sib *StorageBarrier, base *keyFaultBackend) {
	t.Helper()
	ctx := t.Context()
	base = &keyFaultBackend{StorageBackend: NewMemoryBackend(), putKey: "root-key", deleteKey: "root-key" + recoveryWrappedPathSuffix}
	src, err := NewStorageBarrier(testLogger(), base, BarrierConfig{RootKeyPath: "root-key"}, NewNoneStrategy())
	require.NoError(t, err)
	t.Cleanup(func() { _ = src.Close() })
	require.NoError(t, src.Initialize(ctx, Credentials{}))
	withRecoveryHolders(src)
	_, err = src.GenerateRecoveryKeys(ctx, 2, FactorPolicyAnyEnrolled)
	require.NoError(t, err)
	sib, err = src.MintKeyedSibling(ctx, ".migrating", NewDeferredSoftwareStrategy(), MustCredentials(ctx, []byte("pw")))
	require.NoError(t, err)
	t.Cleanup(func() { _ = sib.Close() })
	return src, sib, base
}

func requireStored(t *testing.T, base StorageBackend, key string, want bool) {
	t.Helper()
	got, err := base.Exists(t.Context(), key)
	require.NoError(t, err)
	require.Equal(t, want, got, "stored %q", key)
}

// A migration whose root-key commit fails leaves the source on its old key,
// so it keeps the recovery keys that open it.
func TestAdoptMigratedRootKey_FailedCommitKeepsRecoveryKeys(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := t.Context()
	src, sib, base := newNoneBarrierWithRecoveryKeys(t)

	base.failPut.Store(true)
	require.ErrorIs(t, src.AdoptMigratedRootKey(ctx, sib), errStorageInject)
	base.failPut.Store(false)

	has, err := src.HasRecoveryKeys(ctx)
	require.NoError(t, err)
	require.True(t, has, "a failed commit deleted the recovery keys of a root key still in force")
	requireStored(t, base, "root-key"+recoveryWrappedPathSuffix, true)
	requireStored(t, base, src.recoveryDeletionPendingPath(), false)
}

// A commit that lands but whose recovery-key delete fails (or never runs)
// leaves the keys unusable, and the next read deletes them.
func TestAdoptMigratedRootKey_DeleteAfterCommitFailsLeavesKeysUnusable(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := t.Context()
	src, sib, base := newNoneBarrierWithRecoveryKeys(t)

	base.failDel.Store(true)
	require.NoError(t, src.AdoptMigratedRootKey(ctx, sib))
	requireStored(t, base, "root-key"+recoveryWrappedPathSuffix, true)
	requireStored(t, base, src.recoveryDeletionPendingPath(), true)

	has, err := src.HasRecoveryKeys(ctx)
	require.NoError(t, err)
	require.False(t, has, "recovery keys over the replaced root key still count")
	_, _, _, err = src.loadWrapped(ctx, DomainRecovery)
	require.ErrorIs(t, err, ErrHolderRosterMissing, "a recover could still load the replaced recovery keys")

	base.failDel.Store(false)
	has, err = src.HasRecoveryKeys(ctx)
	require.NoError(t, err)
	require.False(t, has)
	requireStored(t, base, "root-key"+recoveryWrappedPathSuffix, false)
	requireStored(t, base, src.recoveryDeletionPendingPath(), false)

	// Recovery keys made over the migrated key afterwards stay.
	migrated, err := src.ReopenKeyed(ctx, NewDeferredSoftwareStrategy(), MustCredentials(ctx, []byte("pw")))
	require.NoError(t, err)
	t.Cleanup(func() { _ = migrated.Close() })
	withRecoveryHolders(migrated)
	_, err = migrated.GenerateRecoveryKeys(ctx, 2, FactorPolicyAnyEnrolled)
	require.NoError(t, err)
	has, err = migrated.HasRecoveryKeys(ctx)
	require.NoError(t, err)
	require.True(t, has)
}

// A crash after the marker but before the commit leaves the canonical blob
// unchanged: the recovery keys still open it, and the next unseal removes
// the marker and keeps them.
func TestUnseal_SettlesUncommittedRecoveryDeletionMarker(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := t.Context()
	src, _, base := newNoneBarrierWithRecoveryKeys(t)
	require.NoError(t, src.markRecoveryDeletionPending(ctx, StrategyNone, StrategyPassphrase))

	has, err := src.HasRecoveryKeys(ctx)
	require.NoError(t, err)
	require.True(t, has, "an uncommitted adoption's marker hid recovery keys that still open the root key")

	reboot, err := NewStorageBarrier(testLogger(), base, BarrierConfig{RootKeyPath: "root-key"}, NewNoneStrategy())
	require.NoError(t, err)
	t.Cleanup(func() { _ = reboot.Close() })
	require.NoError(t, reboot.Unseal(ctx, Credentials{}))
	requireStored(t, base, reboot.recoveryDeletionPendingPath(), false)
	requireStored(t, base, "root-key"+recoveryWrappedPathSuffix, true)
}

// A crash after the commit but before the delete: the next unseal deletes
// the replaced recovery keys before anything can rewrite the canonical blob.
func TestUnseal_SettlesCommittedRecoveryDeletionMarker(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := t.Context()
	src, sib, base := newNoneBarrierWithRecoveryKeys(t)
	base.failDel.Store(true)
	require.NoError(t, src.AdoptMigratedRootKey(ctx, sib))
	base.failDel.Store(false)

	reboot, err := NewStorageBarrier(testLogger(), base, BarrierConfig{RootKeyPath: "root-key"}, NewDeferredSoftwareStrategy())
	require.NoError(t, err)
	t.Cleanup(func() { _ = reboot.Close() })
	require.NoError(t, reboot.Unseal(ctx, MustCredentials(ctx, []byte("pw"))))
	requireStored(t, base, reboot.recoveryDeletionPendingPath(), false)
	requireStored(t, base, "root-key"+recoveryWrappedPathSuffix, false)
}

// A marker that cannot be decoded fails closed: the recovery keys count as
// replaced.
func TestRecoveryKeysReplaced_CorruptMarkerFailsClosed(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := t.Context()
	src, _, base := newNoneBarrierWithRecoveryKeys(t)
	require.NoError(t, base.Put(ctx, src.recoveryDeletionPendingPath(), []byte("{not json")))
	has, err := src.HasRecoveryKeys(ctx)
	require.NoError(t, err)
	require.False(t, has)
	requireStored(t, base, "root-key"+recoveryWrappedPathSuffix, false)
}

// An already-adopted barrier refuses to adopt any other target: that would
// put a superseded root key back over the barrier now serving the migrated
// one. The same target may be adopted again (a retry).
func TestAdoptMigratedRootKey_SecondTargetIsRefused(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := t.Context()
	src, sib := newAdoptingPassphraseMigration(t)
	other, err := src.MintKeyedSibling(ctx, ".other", NewDeferredSoftwareStrategy(), MustCredentials(ctx, []byte("other")))
	require.NoError(t, err)
	t.Cleanup(func() { _ = other.Close() })

	require.NoError(t, src.AdoptMigratedRootKey(ctx, sib))
	require.NoError(t, src.AdoptMigratedRootKey(ctx, sib), "retrying the same adoption")
	require.ErrorIs(t, src.AdoptMigratedRootKey(ctx, other), ErrRootKeyAdopted)
	requireAdoptedAndReopens(t, src)
}

// TestAdoptMigratedRootKey_PersisterAdoptsWhileGenerationHoldsTheSlot pins the
// ordering the sleep-based test cannot: the generation already holds the
// recovery slot, and only then does a rotation's persister (holding the
// EpochBarrier lock) adopt, waiting for that slot. The generation must finish
// its writes without the EpochBarrier lock; the adoption then deletes the
// keys it made over the replaced root key.
func TestAdoptMigratedRootKey_PersisterAdoptsWhileGenerationHoldsTheSlot(t *testing.T) {
	ctx := t.Context()
	src, sib := newAdoptingPassphraseMigration(t)
	withRecoveryHolders(src)

	inPersister := make(chan struct{})
	adoptErr := make(chan error, 1)
	rotated := make(chan struct{})
	src.recoverySlotHeld = func() {
		src.recoverySlotHeld = nil
		*src.rootKeyPersisting = func() {
			*src.rootKeyPersisting = nil
			close(inPersister)
			adoptErr <- src.AdoptMigratedRootKey(ctx, sib)
		}
		go func() {
			defer close(rotated)
			_, _ = src.barrier.Rotate(ctx)
		}()
		<-inPersister // the persister now holds the EpochBarrier lock
	}

	genErr := make(chan error, 1)
	go func() {
		_, err := src.GenerateRecoveryKeys(ctx, 2, FactorPolicyAnyEnrolled)
		genErr <- err
	}()
	select {
	case err := <-genErr:
		require.NoError(t, err, "the generation holding the slot")
	case <-time.After(10 * time.Second):
		t.Fatal("the generation holding the recovery slot waited for the persister's EpochBarrier lock")
	}
	select {
	case err := <-adoptErr:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the persister's adoption never got the recovery slot")
	}
	select {
	case <-rotated:
	case <-time.After(10 * time.Second):
		t.Fatal("the rotation never returned")
	}
	has, err := src.HasRecoveryKeys(ctx)
	require.NoError(t, err)
	require.False(t, has, "recovery keys over the replaced root key survived the adoption")
	requireAdoptedAndReopens(t, src)
}
