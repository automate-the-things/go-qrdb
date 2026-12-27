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
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// The behaviour below is the go-quicbaas secret lifecycle, ported from its
// stated behaviour: a soft delete keeps the versions and refuses reads, a
// destroy wipes version data and keeps the tombstone, and metadata rides
// along with the secret.

func readVersion(svc *CredentialService, name string, version uint64) (string, error) {
	return bufferString(svc.RetrieveCredentialVersionBuffer(context.Background(), name, version))
}

func TestSoftDelete_RefusesReadsAndKeepsVersions(t *testing.T) {
	ctx := context.Background()
	svc := newBarrierService(t)
	rotateTwiceWithGrace(t, svc, "db")

	require.NoError(t, svc.SoftDeleteCredential(ctx, "db"))

	_, err := svc.retrieveBytes(ctx, "db")
	require.ErrorIs(t, err, ErrCredentialDeleted)
	for _, v := range []uint64{1, 2, 3} {
		_, err := readVersion(svc, "db", v)
		require.ErrorIs(t, err, ErrCredentialDeleted, "version %d", v)
	}
	_, err = svc.RotateCredential(ctx, "db", RotateOptions{NewValue: []byte("v4")})
	require.ErrorIs(t, err, ErrCredentialDeleted)

	// The versions are kept: every record is still stored.
	for _, key := range []string{credentialPrefix + "db", versionKey("db", 1), versionKey("db", 2)} {
		raw, err := svc.getOptional(ctx, key)
		require.NoError(t, err)
		assert.NotNil(t, raw, key)
	}
	info, err := svc.DescribeCredential(ctx, "db")
	require.NoError(t, err)
	assert.False(t, info.DeletedAt.IsZero())
	assert.Equal(t, uint64(3), info.CurrentVersion)

	// A second soft delete keeps the first deletion time.
	require.NoError(t, svc.SoftDeleteCredential(ctx, "db"))
	again, err := svc.DescribeCredential(ctx, "db")
	require.NoError(t, err)
	assert.Equal(t, info.DeletedAt, again.DeletedAt)

	// Undelete restores every version.
	require.NoError(t, svc.UndeleteCredential(ctx, "db"))
	assert.Equal(t, "v3", retrieveString(t, svc, "db"))
	for v, want := range map[uint64]string{1: "v1", 2: "v2", 3: "v3"} {
		got, err := readVersion(svc, "db", v)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
}

func TestSoftDelete_StoreRevives(t *testing.T) {
	ctx := context.Background()
	svc := newBarrierService(t)
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("old")))
	require.NoError(t, svc.SoftDeleteCredential(ctx, "db"))
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("new")))
	assert.Equal(t, "new", retrieveString(t, svc, "db"))
	info, err := svc.DescribeCredential(ctx, "db")
	require.NoError(t, err)
	assert.True(t, info.DeletedAt.IsZero())
}

func TestSoftDelete_HardDeletePurges(t *testing.T) {
	ctx := context.Background()
	svc := newBarrierService(t)
	rotateTwiceWithGrace(t, svc, "db")
	require.NoError(t, svc.SoftDeleteCredential(ctx, "db"))
	require.NoError(t, svc.DeleteCredential(ctx, "db"))
	_, err := svc.DescribeCredential(ctx, "db")
	require.ErrorIs(t, err, ErrCredentialNotFound)
	for _, key := range []string{credentialPrefix + "db", metaKey("db"), versionKey("db", 1), versionKey("db", 2)} {
		raw, err := svc.getOptional(ctx, key)
		require.NoError(t, err)
		assert.Nil(t, raw, key)
	}
}

func TestSoftDelete_NotFound(t *testing.T) {
	ctx := context.Background()
	svc := newBarrierService(t)
	require.ErrorIs(t, svc.SoftDeleteCredential(ctx, "missing"), ErrCredentialNotFound)
	require.ErrorIs(t, svc.UndeleteCredential(ctx, "missing"), ErrCredentialNotFound)
	require.ErrorIs(t, svc.DestroyCredentialVersions(ctx, "missing"), ErrCredentialNotFound)
	require.ErrorIs(t, svc.SetCredentialMetadata(ctx, "missing", map[string]string{"a": "b"}), ErrCredentialNotFound)
	_, err := svc.DescribeCredential(ctx, "missing")
	require.ErrorIs(t, err, ErrCredentialNotFound)
	require.ErrorIs(t, svc.SoftDeleteCredential(ctx, " "), ErrEmptyCredentialName)
}

// A soft-deleted credential is not rotated on its schedule.
func TestSoftDelete_ScheduledRotationSkipped(t *testing.T) {
	ctx := context.Background()
	svc := newBarrierService(t)
	svc.rotationSource = func(context.Context, string, string) (*secure.Buffer, error) {
		return bufferFromHeap([]byte("scheduled"))
	}
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("v1")))
	require.NoError(t, svc.SetRotationPolicy(ctx, "db", RotationPolicy{Enabled: true, Interval: time.Hour, RetainVersions: 1}))
	require.NoError(t, svc.SoftDeleteCredential(ctx, "db"))
	n, err := svc.RotateDue(ctx, time.Now().Add(2*time.Hour))
	require.NoError(t, err)
	assert.Zero(t, n)
	require.NoError(t, svc.UndeleteCredential(ctx, "db"))
	assert.Equal(t, "v1", retrieveString(t, svc, "db"))
}

func TestDestroy_NamedVersionKeepsTombstone(t *testing.T) {
	ctx := context.Background()
	svc := newBarrierService(t)
	rotateTwiceWithGrace(t, svc, "db")

	require.NoError(t, svc.DestroyCredentialVersions(ctx, "db", 1))
	_, err := readVersion(svc, "db", 1)
	require.ErrorIs(t, err, ErrVersionDestroyed)
	raw, err := svc.getOptional(ctx, versionKey("db", 1))
	require.NoError(t, err)
	assert.Nil(t, raw, "the version's data is gone")
	got, err := readVersion(svc, "db", 2)
	require.NoError(t, err)
	assert.Equal(t, "v2", got)
	assert.Equal(t, "v3", retrieveString(t, svc, "db"))

	// Destroying it again is a no-op; an unknown version is not found.
	require.NoError(t, svc.DestroyCredentialVersions(ctx, "db", 1))
	require.ErrorIs(t, svc.DestroyCredentialVersions(ctx, "db", 9), ErrVersionNotFound)

	info, err := svc.DescribeCredential(ctx, "db")
	require.NoError(t, err)
	assert.Equal(t, []uint64{1}, info.Destroyed)
}

func TestDestroy_AllVersionsThenRotate(t *testing.T) {
	ctx := context.Background()
	svc := newBarrierService(t)
	rotateTwiceWithGrace(t, svc, "db")

	require.NoError(t, svc.DestroyCredentialVersions(ctx, "db"))
	for _, v := range []uint64{1, 2, 3} {
		_, err := readVersion(svc, "db", v)
		require.ErrorIs(t, err, ErrVersionDestroyed, "version %d", v)
	}
	_, err := svc.retrieveBytes(ctx, "db")
	require.ErrorIs(t, err, ErrVersionDestroyed)
	for _, key := range []string{credentialPrefix + "db", versionKey("db", 1), versionKey("db", 2)} {
		raw, err := svc.getOptional(ctx, key)
		require.NoError(t, err)
		assert.Nil(t, raw, key)
	}
	info, err := svc.DescribeCredential(ctx, "db")
	require.NoError(t, err)
	assert.Equal(t, []uint64{1, 2, 3}, info.Destroyed)

	// The tombstoned numbers are never reused.
	res, err := svc.RotateCredential(ctx, "db", RotateOptions{NewValue: []byte("v4")})
	require.NoError(t, err)
	assert.Equal(t, uint64(4), res.NewVersion)
	assert.Equal(t, "v4", retrieveString(t, svc, "db"))
	require.NoError(t, svc.DestroyCredentialVersions(ctx, "db", 4))
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("v5")))
	info, err = svc.DescribeCredential(ctx, "db")
	require.NoError(t, err)
	assert.Equal(t, uint64(5), info.CurrentVersion)
	got, err := readVersion(svc, "db", 5)
	require.NoError(t, err)
	assert.Equal(t, "v5", got)
	_, err = readVersion(svc, "db", 4)
	require.ErrorIs(t, err, ErrVersionDestroyed)
}

// An untracked value (stored, never rotated) is version 1; destroying it
// numbers it so the next version is 2.
func TestDestroy_UntrackedValue(t *testing.T) {
	ctx := context.Background()
	svc := newBarrierService(t)
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("v1")))
	require.NoError(t, svc.DestroyCredentialVersions(ctx, "db", 1))
	_, err := svc.retrieveBytes(ctx, "db")
	require.ErrorIs(t, err, ErrVersionDestroyed)
	res, err := svc.RotateCredential(ctx, "db", RotateOptions{NewValue: []byte("v2")})
	require.NoError(t, err)
	assert.Equal(t, uint64(2), res.NewVersion)
}

// Destroy works on a soft-deleted credential and keeps it deleted.
func TestDestroy_SoftDeleted(t *testing.T) {
	ctx := context.Background()
	svc := newBarrierService(t)
	rotateTwiceWithGrace(t, svc, "db")
	require.NoError(t, svc.SoftDeleteCredential(ctx, "db"))
	require.NoError(t, svc.DestroyCredentialVersions(ctx, "db", 2))
	require.NoError(t, svc.UndeleteCredential(ctx, "db"))
	_, err := readVersion(svc, "db", 2)
	require.ErrorIs(t, err, ErrVersionDestroyed)
	assert.Equal(t, "v3", retrieveString(t, svc, "db"))
}

func TestMetadata_SetDescribeReplaceClear(t *testing.T) {
	ctx := context.Background()
	svc := newBarrierService(t)
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("v1")))

	md := map[string]string{"owner": "team-a", "env": "prod"}
	require.NoError(t, svc.SetCredentialMetadata(ctx, "db", md))
	md["owner"] = "changed after the call"
	info, err := svc.DescribeCredential(ctx, "db")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"owner": "team-a", "env": "prod"}, info.Metadata)
	info.Metadata["env"] = "mutated copy"

	// Metadata survives a rotation, a store and a soft delete.
	_, err = svc.RotateCredential(ctx, "db", RotateOptions{NewValue: []byte("v2")})
	require.NoError(t, err)
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("v3")))
	require.NoError(t, svc.SoftDeleteCredential(ctx, "db"))
	info, err = svc.DescribeCredential(ctx, "db")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"owner": "team-a", "env": "prod"}, info.Metadata)

	require.NoError(t, svc.SetCredentialMetadata(ctx, "db", map[string]string{"env": "dev"}))
	info, err = svc.DescribeCredential(ctx, "db")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"env": "dev"}, info.Metadata)

	require.NoError(t, svc.SetCredentialMetadata(ctx, "db", nil))
	info, err = svc.DescribeCredential(ctx, "db")
	require.NoError(t, err)
	assert.Nil(t, info.Metadata)
}

func TestMetadata_Limits(t *testing.T) {
	ctx := context.Background()
	svc := newBarrierService(t)
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("v1")))
	tooMany := map[string]string{}
	for i := range MaxMetadataEntries + 1 {
		tooMany[strings.Repeat("k", i+1)] = "v"
	}
	for name, md := range map[string]map[string]string{
		"empty key":  {"": "v"},
		"long key":   {strings.Repeat("k", MaxMetadataKeyLen+1): "v"},
		"long value": {"k": strings.Repeat("v", MaxMetadataValueLen+1)},
		"too many":   tooMany,
	} {
		require.ErrorIs(t, svc.SetCredentialMetadata(ctx, "db", md), ErrInvalidMetadata, name)
	}
	edge := map[string]string{strings.Repeat("k", MaxMetadataKeyLen): strings.Repeat("v", MaxMetadataValueLen)}
	require.NoError(t, svc.SetCredentialMetadata(ctx, "db", edge))
}

// The manual strategy holds no record for these operations.
func TestLifecycle_ManualStrategyUnsupported(t *testing.T) {
	ctx := context.Background()
	svc, err := NewCredentialService(&Config{Strategy: StrategyManual}, nil, testLogger())
	require.NoError(t, err)
	require.ErrorIs(t, svc.SoftDeleteCredential(ctx, "db"), ErrStrategyNotSupported)
	require.ErrorIs(t, svc.UndeleteCredential(ctx, "db"), ErrStrategyNotSupported)
	require.ErrorIs(t, svc.DestroyCredentialVersions(ctx, "db"), ErrStrategyNotSupported)
	require.ErrorIs(t, svc.SetCredentialMetadata(ctx, "db", nil), ErrStrategyNotSupported)
	_, err = svc.DescribeCredential(ctx, "db")
	require.ErrorIs(t, err, ErrStrategyNotSupported)
}

// TestLifecycle_InvalidMetadataRefusedByStrategyAndGateFirst: invalid
// metadata does not jump the strategy check or the gate. Under manual the
// call returns ErrStrategyNotSupported, while the gate is inactive it
// returns ErrLifecycleInactive and writes nothing, and only with the gate
// active is the metadata itself refused, with ErrInvalidMetadata.
func TestLifecycle_InvalidMetadataRefusedByStrategyAndGateFirst(t *testing.T) {
	ctx := context.Background()
	invalid := map[string]string{"": "v"}

	manual, err := NewCredentialService(&Config{Strategy: StrategyManual}, nil, testLogger())
	require.NoError(t, err)
	err = manual.SetCredentialMetadata(ctx, "db", invalid)
	require.ErrorIs(t, err, ErrStrategyNotSupported)
	require.NotErrorIs(t, err, ErrInvalidMetadata)

	svc := newBarrierService(t)
	rotateTwiceWithGrace(t, svc, "db")
	records := func() map[string][]byte {
		out := map[string][]byte{}
		for _, key := range []string{metaKey("db"), credentialPrefix + "db"} {
			v, err := svc.getOptional(ctx, key)
			require.NoError(t, err)
			out[key] = v
		}
		return out
	}
	before := records()
	require.NotNil(t, before[metaKey("db")])
	svc.SetSealedFormatGate(func() bool { return false })
	err = svc.SetCredentialMetadata(ctx, "db", invalid)
	require.ErrorIs(t, err, ErrLifecycleInactive)
	require.NotErrorIs(t, err, ErrInvalidMetadata)
	var inactive *LifecycleInactiveError
	require.ErrorAs(t, err, &inactive)
	assert.Equal(t, "set credential metadata", inactive.Op)
	assert.Equal(t, before, records(), "a refused metadata change writes nothing")

	svc.SetSealedFormatGate(func() bool { return true })
	require.ErrorIs(t, svc.SetCredentialMetadata(ctx, "db", invalid), ErrInvalidMetadata)
	assert.Equal(t, before, records(), "invalid metadata writes nothing")
}

// TestLifecycle_GateInactiveOnUnmigratedStoreWritesNothing: on a store
// whose migration has not run (the bind found the shard without a leader),
// every lifecycle mutation sent while the gate is inactive, with valid
// arguments, returns ErrLifecycleInactive and leaves the legacy records and
// the destination store byte-for-byte as they were: the gate is consulted
// before the migration, so no migration runs and no destination record is
// created. Once the gate is active the same call migrates and applies.
func TestLifecycle_GateInactiveOnUnmigratedStoreWritesNothing(t *testing.T) {
	ctx := context.Background()
	legacy := seal.NewMemoryBackend()
	writeLegacy(t, legacy, "db", "v2", "v1", nil)
	shared := &leaderlessStore{Store: seal.NewMemoryBackend()}
	shared.down.Store(true)
	svc := newMigratingService(t, legacy)
	require.NoError(t, svc.BindStore(ctx, shared), "a migration that cannot finish does not fail the bind")
	shared.down.Store(false)
	svc.SetSealedFormatGate(func() bool { return false })

	legacyBefore := storeContents(t, legacy)
	sharedBefore := storeContents(t, shared.Store)
	require.NotEmpty(t, legacyBefore)

	calls := map[string]func() error{
		"soft delete credential":      func() error { return svc.SoftDeleteCredential(ctx, "db") },
		"undelete credential":         func() error { return svc.UndeleteCredential(ctx, "db") },
		"destroy credential versions": func() error { return svc.DestroyCredentialVersions(ctx, "db") },
		"set credential metadata": func() error {
			return svc.SetCredentialMetadata(ctx, "db", map[string]string{"k": "v"})
		},
		"set invalid credential metadata": func() error {
			return svc.SetCredentialMetadata(ctx, "db", map[string]string{"": "v"})
		},
	}
	for name, call := range calls {
		err := call()
		require.ErrorIs(t, err, ErrLifecycleInactive, name)
		var inactive *LifecycleInactiveError
		require.ErrorAs(t, err, &inactive, name)
		assert.Equal(t, legacyBefore, storeContents(t, legacy), "%s: the legacy records are unchanged", name)
		sharedAfter := storeContents(t, shared.Store)
		assert.Equal(t, sharedBefore, sharedAfter, "%s: the destination store is unchanged", name)
		for _, key := range []string{credentialPrefix + "db", metaKey("db")} {
			assert.NotContains(t, sharedAfter, key, "%s: no destination record is created", name)
		}
	}

	svc.SetSealedFormatGate(func() bool { return true })
	require.NoError(t, svc.SetCredentialMetadata(ctx, "db", map[string]string{"k": "v"}))
	info, err := svc.DescribeCredential(ctx, "db")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"k": "v"}, info.Metadata)
	assert.Contains(t, storeContents(t, shared.Store), credentialPrefix+"db", "the active gate lets the migration run")
}

// TestLifecycle_ActiveGateInvalidInputOnUnmigratedStoreWritesNothing: with
// the gate active, a lifecycle mutation whose name or metadata is invalid
// is refused by that validation before the store's pending migration runs:
// the legacy records and the destination store stay byte-for-byte as they
// were and the migration is still pending. A valid call then migrates.
func TestLifecycle_ActiveGateInvalidInputOnUnmigratedStoreWritesNothing(t *testing.T) {
	ctx := context.Background()
	legacy := seal.NewMemoryBackend()
	writeLegacy(t, legacy, "db", "v2", "v1", nil)
	shared := &leaderlessStore{Store: seal.NewMemoryBackend()}
	shared.down.Store(true)
	svc := newMigratingService(t, legacy)
	require.NoError(t, svc.BindStore(ctx, shared), "a migration that cannot finish does not fail the bind")
	shared.down.Store(false)
	svc.SetSealedFormatGate(func() bool { return true })

	legacyBefore := storeContents(t, legacy)
	sharedBefore := storeContents(t, shared.Store)
	require.NotEmpty(t, legacyBefore)

	calls := map[string]struct {
		call func() error
		want error
	}{
		"soft delete, empty name": {func() error { return svc.SoftDeleteCredential(ctx, " ") }, ErrEmptyCredentialName},
		"undelete, empty name":    {func() error { return svc.UndeleteCredential(ctx, "") }, ErrEmptyCredentialName},
		"destroy, empty name":     {func() error { return svc.DestroyCredentialVersions(ctx, "", 1) }, ErrEmptyCredentialName},
		"metadata, empty name": {func() error {
			return svc.SetCredentialMetadata(ctx, "", map[string]string{"k": "v"})
		}, ErrEmptyCredentialName},
		"metadata, empty key": {func() error {
			return svc.SetCredentialMetadata(ctx, "db", map[string]string{"": "v"})
		}, ErrInvalidMetadata},
	}
	for name, tc := range calls {
		err := tc.call()
		require.ErrorIs(t, err, tc.want, name)
		var opErr *OperationError
		assert.False(t, errors.As(err, &opErr) && opErr.Op == "migrate", "%s: no migration ran", name)
		assert.Equal(t, legacyBefore, storeContents(t, legacy), "%s: the legacy records are unchanged", name)
		assert.Equal(t, sharedBefore, storeContents(t, shared.Store), "%s: the destination store is unchanged", name)
		assert.False(t, svc.migrated, "%s: the migration is still pending", name)
	}

	require.NoError(t, svc.SetCredentialMetadata(ctx, "db", map[string]string{"k": "v"}))
	assert.True(t, svc.migrated, "a valid call runs the pending migration")
	assert.Contains(t, storeContents(t, shared.Store), credentialPrefix+"db")
}

// storeContents reads every key of st and its value.
func storeContents(t *testing.T, st Store) map[string]string {
	t.Helper()
	ctx := context.Background()
	keys, err := st.List(ctx, "")
	require.NoError(t, err)
	out := make(map[string]string, len(keys))
	for _, k := range keys {
		v, err := st.Get(ctx, k)
		require.NoError(t, err)
		out[k] = string(v)
	}
	return out
}

// TestLifecycle_StrategyCheckedBeforeGate pins the order the credentials
// row of docs/SPEC.md states (#2657): a lifecycle mutation checks the
// strategy before the activation gate, so a non-barrier store answers
// ErrStrategyNotSupported, never LifecycleInactiveError, while the
// cluster feature is still inactive.
func TestLifecycle_StrategyCheckedBeforeGate(t *testing.T) {
	ctx := context.Background()
	svc, err := NewCredentialService(&Config{Strategy: StrategyManual}, nil, testLogger())
	require.NoError(t, err)
	svc.SetSealedFormatGate(func() bool { return false })
	for op, call := range map[string]func() error{
		"soft delete": func() error { return svc.SoftDeleteCredential(ctx, "db") },
		"undelete":    func() error { return svc.UndeleteCredential(ctx, "db") },
		"destroy":     func() error { return svc.DestroyCredentialVersions(ctx, "db", 1) },
		"metadata":    func() error { return svc.SetCredentialMetadata(ctx, "db", map[string]string{"k": "v"}) },
	} {
		err := call()
		require.ErrorIs(t, err, ErrStrategyNotSupported, op)
		assert.NotErrorIs(t, err, ErrLifecycleInactive, op)
	}
}

// A write that raced the record's read retries against the new record
// instead of overwriting it.
func TestLifecycle_ConcurrentMetaWritesAllLand(t *testing.T) {
	ctx := context.Background()
	svc := newBarrierService(t)
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("v1")))
	done := make(chan error, 2)
	go func() { done <- svc.SetCredentialMetadata(ctx, "db", map[string]string{"a": "1"}) }()
	go func() { done <- svc.SoftDeleteCredential(ctx, "db") }()
	require.NoError(t, <-done)
	require.NoError(t, <-done)
	info, err := svc.DescribeCredential(ctx, "db")
	require.NoError(t, err)
	assert.False(t, info.DeletedAt.IsZero())
	assert.Equal(t, map[string]string{"a": "1"}, info.Metadata)
}

// TestLifecycle_GateInactiveRefusesEveryMutation: until the cluster gate says
// every member reads lifecycle metadata, soft delete, undelete, destroy and
// set-metadata are refused with *LifecycleInactiveError and write nothing.
func TestLifecycle_GateInactiveRefusesEveryMutation(t *testing.T) {
	ctx := context.Background()
	svc := newBarrierService(t)
	rotateTwiceWithGrace(t, svc, "db")
	before, err := svc.getOptional(ctx, metaKey("db"))
	require.NoError(t, err)
	svc.SetSealedFormatGate(func() bool { return false })

	for op, call := range map[string]func() error{
		"soft delete": func() error { return svc.SoftDeleteCredential(ctx, "db") },
		"undelete":    func() error { return svc.UndeleteCredential(ctx, "db") },
		"destroy":     func() error { return svc.DestroyCredentialVersions(ctx, "db", 1) },
		"metadata":    func() error { return svc.SetCredentialMetadata(ctx, "db", map[string]string{"k": "v"}) },
	} {
		err := call()
		require.ErrorIs(t, err, ErrLifecycleInactive, op)
		var inactive *LifecycleInactiveError
		require.ErrorAs(t, err, &inactive, op)
		assert.NotEmpty(t, inactive.Op, op)
	}
	after, err := svc.getOptional(ctx, metaKey("db"))
	require.NoError(t, err)
	assert.Equal(t, before, after, "a refused mutation writes nothing")
	got, err := readVersion(svc, "db", 1)
	require.NoError(t, err)
	assert.Equal(t, "v1", got, "the version a refused destroy named is intact")
	assert.Equal(t, "v3", retrieveString(t, svc, "db"))

	svc.SetSealedFormatGate(func() bool { return true })
	require.NoError(t, svc.SoftDeleteCredential(ctx, "db"))
}

// TestDestroy_LeavesHistorySoRetentionKeepsOlderVersions: a destroyed version
// leaves the history, so the retention trim of the next scheduled rotation
// does not count it and keeps the older live version.
func TestDestroy_LeavesHistorySoRetentionKeepsOlderVersions(t *testing.T) {
	var calls atomic.Int32
	svc := newRotationService(t, WithRotationValueSource(countingSource(&calls)))
	ctx := t.Context()
	storeRotationCredential(t, svc, "k")
	grace := 100 * 365 * 24 * time.Hour
	for _, v := range []string{"v2", "v3"} {
		_, err := svc.RotateCredential(ctx, "k", RotateOptions{NewValue: []byte(v), GracePeriod: grace})
		require.NoError(t, err)
	}
	require.NoError(t, svc.SetRotationPolicy(ctx, "k", RotationPolicy{Enabled: true, Interval: time.Hour, RetainVersions: 3}))
	require.NoError(t, svc.DestroyCredentialVersions(ctx, "k", 2))
	meta, err := svc.loadBarrierMeta(ctx, "k")
	require.NoError(t, err)
	for _, h := range meta.History {
		assert.NotEqual(t, uint64(2), h.Version, "the destroyed version left the history")
	}
	assert.Equal(t, []uint64{2}, meta.Destroyed)

	n, err := svc.RotateDue(ctx, rotationEpoch.Add(time.Hour))
	require.NoError(t, err)
	require.Equal(t, 1, n)
	_, err = readVersion(svc, "k", 1)
	require.NoError(t, err, "v1 survives: v4 current, v3 and v1 retained")
	_, err = readVersion(svc, "k", 2)
	require.ErrorIs(t, err, ErrVersionDestroyed)
}

// TestList_DestroyedCurrentWithLiveHistoryListed: a credential whose current
// version was destroyed but which retains a live version is listed; an empty
// record GCExpiredVersions leaves, and a credential with nothing live, are not.
func TestList_DestroyedCurrentWithLiveHistoryListed(t *testing.T) {
	ctx := context.Background()
	svc := newBarrierService(t)
	rotateTwiceWithGrace(t, svc, "db")
	require.NoError(t, svc.DestroyCredentialVersions(ctx, "db", 3))
	rotateTwiceWithGrace(t, svc, "gone")
	require.NoError(t, svc.DestroyCredentialVersions(ctx, "gone"))
	require.NoError(t, svc.store.Put(ctx, metaKey("gc-only"), []byte(`{"current_version":0}`)))
	require.NoError(t, svc.StoreCredential(ctx, "live", []byte("x")))

	names, err := svc.ListCredentials(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"db", "live"}, names)
}
