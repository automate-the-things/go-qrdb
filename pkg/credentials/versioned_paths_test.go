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
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// unencodable is a time json.Marshal refuses (its year is past 9999), so a
// record carrying it cannot be encoded.
var unencodable = time.Date(10000, time.January, 1, 0, 0, 0, 0, time.UTC)

// A store over a record naming a value staged for a version other than the
// one the store takes deletes that staged value too, and clears the record.
func TestStoreCredential_DeletesAValueStagedForAnotherVersion(t *testing.T) {
	ctx := context.Background()
	svc, _ := newFaultBarrierService(t)
	require.NoError(t, svc.StoreCredential(ctx, "k", []byte("first")))
	require.NoError(t, svc.store.Put(ctx, stagedKey("k", 7), []byte("stale")))
	require.NoError(t, svc.updateBarrierMeta(ctx, "k", "stage", func(m *credentialMeta) bool {
		m.Staged = 7
		return true
	}))

	require.NoError(t, svc.StoreCredential(ctx, "k", []byte("second")))
	requireStoredVersion(t, svc, "k", 0, "second", 2)
	assert.False(t, keyExists(t, svc, stagedKey("k", 7)), "the stale staged value outlived the store")
	meta, err := svc.loadBarrierMeta(ctx, "k")
	require.NoError(t, err)
	assert.Zero(t, meta.Staged)
}

// A record that cannot be encoded fails the store as "encode meta" and
// writes nothing: the value before it stays current.
func TestStoreBarrierWith_UnencodableRecordWritesNothing(t *testing.T) {
	ctx := context.Background()
	svc, _ := newFaultBarrierService(t)
	require.NoError(t, svc.StoreCredential(ctx, "k", []byte("first")))

	err := svc.storeBarrierWith(ctx, "k", []byte("second"), func(m *credentialMeta) bool {
		m.NextRotation = unencodable
		return true
	})
	requireOperationError(t, err, "encode meta")
	requireStoredVersion(t, svc, "k", 0, "first", 1)
}

// A reap whose record cannot be encoded fails as "encode meta" and deletes
// no retained version.
func TestReapBarrierVersions_UnencodableRecordDeletesNothing(t *testing.T) {
	ctx := context.Background()
	svc, _ := newFaultBarrierService(t)
	seedGraceVersion(t, svc, "k")

	n, err := svc.reapBarrierVersions(ctx, "k", func(m *credentialMeta) ([]credentialMetaEntry, bool) {
		m.NextRotation = unencodable
		return append([]credentialMetaEntry(nil), m.History...), true
	})
	requireOperationError(t, err, "encode meta")
	assert.Zero(t, n)
	assert.True(t, keyExists(t, svc, versionKey("k", 1)))
}

// A staged value whose delete fails fails the staged cleanup, naming it,
// and the value stays.
func TestDeleteBarrierStaged_DeleteFailure(t *testing.T) {
	ctx := context.Background()
	svc, backend := newFaultBarrierService(t)
	require.NoError(t, svc.store.Put(ctx, stagedKey("k", 1), []byte("staged")))
	arm(&backend.failDelete, stagedKey("k", 1))

	err := svc.deleteBarrierStaged(ctx, "k", 5)
	requireOperationError(t, err, "delete staged rotation")
	assert.ErrorIs(t, err, errInjectedFault)
	backend.failDelete.Store(nil)
	assert.True(t, keyExists(t, svc, stagedKey("k", 1)))
}

// ListCredentials skips a record that does not decode, and fails, naming
// the step, when the records cannot be listed.
func TestListCredentials_Barrier_MetaRecords(t *testing.T) {
	ctx := context.Background()

	t.Run("undecodable record skipped", func(t *testing.T) {
		svc, _ := newFaultBarrierService(t)
		require.NoError(t, svc.StoreCredential(ctx, "k", []byte("v")))
		require.NoError(t, svc.store.Put(ctx, metaKey("ghost"), []byte("{")))
		names, err := svc.ListCredentials(ctx)
		require.NoError(t, err)
		assert.Equal(t, []string{"k"}, names)
	})

	t.Run("record list fails", func(t *testing.T) {
		svc, backend := newFaultBarrierService(t)
		require.NoError(t, svc.StoreCredential(ctx, "k", []byte("v")))
		arm(&backend.failList, MetaKeyPrefix)
		_, err := svc.ListCredentials(ctx)
		requireOperationError(t, err, "list barrier")
		assert.ErrorIs(t, err, errInjectedFault)
	})
}

// A legacy value, stored before version records, reads and lists as
// version 1, and a failed read of it names the step.
func TestBarrierLegacyValue_ListAndReadFailure(t *testing.T) {
	ctx := context.Background()
	svc, backend := newFaultBarrierService(t)
	require.NoError(t, svc.store.Put(ctx, credentialPrefix+"legacy", []byte("old")))

	versions, err := svc.ListCredentialVersions(ctx, "legacy")
	require.NoError(t, err)
	require.Len(t, versions, 1)
	assert.Equal(t, uint64(1), versions[0].Version)
	assert.True(t, versions[0].IsCurrent)

	arm(&backend.failGet, credentialPrefix+"legacy")
	_, err = svc.RetrieveCredentialVersionBuffer(ctx, "legacy", 1)
	require.Error(t, err)
	assert.ErrorIs(t, err, errInjectedFault)
}
