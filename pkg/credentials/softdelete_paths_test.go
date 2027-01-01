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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newFaultLifecycleService(t *testing.T) (*CredentialService, *keyringFaultStore) {
	t.Helper()
	f := newKeyringFaultStore()
	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, f, testLogger())
	require.NoError(t, err)
	return svc, f
}

func TestSoftDelete_TwiceKeepsTheFirstTimeAndUndeleteIsIdempotent(t *testing.T) {
	ctx := context.Background()
	svc, _ := newFaultLifecycleService(t)
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("v1")))

	require.NoError(t, svc.SoftDeleteCredential(ctx, "db"))
	first, err := svc.DescribeCredential(ctx, "db")
	require.NoError(t, err)
	require.False(t, first.DeletedAt.IsZero())

	require.NoError(t, svc.SoftDeleteCredential(ctx, "db"))
	second, err := svc.DescribeCredential(ctx, "db")
	require.NoError(t, err)
	assert.True(t, first.DeletedAt.Equal(second.DeletedAt), "a second soft delete keeps the first time")

	require.NoError(t, svc.UndeleteCredential(ctx, "db"))
	require.NoError(t, svc.UndeleteCredential(ctx, "db"), "undeleting a live credential is a no-op")
	info, err := svc.DescribeCredential(ctx, "db")
	require.NoError(t, err)
	assert.True(t, info.DeletedAt.IsZero())
	assert.Equal(t, "v1", retrieveString(t, svc, "db"))
}

func TestLifecycle_InvalidNameRefused(t *testing.T) {
	ctx := context.Background()
	svc, _ := newFaultLifecycleService(t)
	assert.Error(t, svc.SoftDeleteCredential(ctx, ""))
	assert.Error(t, svc.UndeleteCredential(ctx, ""))
	assert.Error(t, svc.DestroyCredentialVersions(ctx, ""))
	assert.Error(t, svc.SetCredentialMetadata(ctx, "", nil))
	_, err := svc.DescribeCredential(ctx, "")
	assert.Error(t, err)
}

func TestLifecycle_MetaReadFailureRefuses(t *testing.T) {
	ctx := context.Background()
	svc, f := newFaultLifecycleService(t)
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("v1")))
	f.failGet[metaKey("db")] = true

	opErr(t, svc.SoftDeleteCredential(ctx, "db"), "read meta")
	_, err := svc.DescribeCredential(ctx, "db")
	opErr(t, err, "read meta")
	// A plain read that cannot read the record is refused, not served.
	_, err = svc.retrieveBytes(ctx, "db")
	assert.ErrorIs(t, err, errKeyringFault)
}

func TestLifecycle_ValueReadFailureRefuses(t *testing.T) {
	ctx := context.Background()
	svc, f := newFaultLifecycleService(t)
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("v1")))
	f.failGet[credentialPrefix+"db"] = true

	err := svc.SoftDeleteCredential(ctx, "db")
	opErr(t, err, "read credential")
	assert.ErrorIs(t, err, errKeyringFault)
	// With no record, describe must read the value to know it exists.
	_, err = svc.DescribeCredential(ctx, "db")
	opErr(t, err, "read credential")
}

func TestLifecycle_ContendedMetaWriteGivesUp(t *testing.T) {
	ctx := context.Background()
	svc, f := newFaultLifecycleService(t)
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("v1")))
	f.loseBatch = true

	err := svc.SoftDeleteCredential(ctx, "db")
	opErr(t, err, "soft delete credential")
	assert.ErrorIs(t, err, ErrRotationMetaContended)
	f.loseBatch = false
	info, err := svc.DescribeCredential(ctx, "db")
	require.NoError(t, err)
	assert.True(t, info.DeletedAt.IsZero(), "a lost write leaves the credential live")
}

func TestDescribe_UntrackedValueIsVersionOne(t *testing.T) {
	ctx := context.Background()
	svc, f := newFaultLifecycleService(t)
	require.NoError(t, f.Store.Put(ctx, credentialPrefix+"legacy", []byte("old")))
	info, err := svc.DescribeCredential(ctx, "legacy")
	require.NoError(t, err)
	assert.Equal(t, "legacy", info.Name)
	assert.Equal(t, uint64(1), info.CurrentVersion)
	assert.True(t, info.DeletedAt.IsZero())
	assert.Empty(t, info.Destroyed)
	assert.Empty(t, info.Metadata)
}

// TestRetrieve_UndecodableRecordFailsClosed verifies a present record that
// does not decode refuses the plain read: soft deletion keeps the value in
// storage, so serving it would release a deleted credential.
func TestRetrieve_UndecodableRecordFailsClosed(t *testing.T) {
	ctx := context.Background()
	svc, f := newFaultLifecycleService(t)
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("v1")))
	require.NoError(t, svc.SoftDeleteCredential(ctx, "db"))
	require.NoError(t, f.Store.Put(ctx, metaKey("db"), []byte("{not json")))

	buf, err := svc.RetrieveCredentialBuffer(ctx, "db")
	opErr(t, err, "decode meta")
	assert.Nil(t, buf, "the caller receives no value")
	// Every operation that writes the record refuses it too.
	opErr(t, svc.SoftDeleteCredential(ctx, "db"), "decode meta")
}
