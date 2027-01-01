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

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// TestRotateDue_SoftDeleteBetweenClaimAndCommitWins verifies a scheduled
// rotation that claimed the credential before a soft delete does not commit
// after it: no version is installed, no history is pruned, and undeleting
// the credential serves the value it held. The staged value stays for the
// rotation to resume once the credential is live again.
func TestRotateDue_SoftDeleteBetweenClaimAndCommitWins(t *testing.T) {
	ctx := t.Context()
	svc, _ := newFaultRotationService(t)
	setFaultPolicy(t, svc, "k", 1)
	before, err := svc.loadBarrierMeta(ctx, "k")
	require.NoError(t, err)

	source := svc.rotationSource
	deleted := false
	svc.rotationSource = func(ctx context.Context, name, op string) (*secure.Buffer, error) {
		// The claim is held here: the value is drawn after it.
		meta, err := svc.loadBarrierMeta(ctx, name)
		require.NoError(t, err)
		require.NotNil(t, meta.Claim, "the source runs under the claim")
		require.NoError(t, svc.SoftDeleteCredential(ctx, name))
		deleted = true
		return source(ctx, name, op)
	}
	n, err := svc.RotateDue(ctx, rotationEpoch.Add(time.Hour))
	require.True(t, deleted, "the rotation reached its value source")
	assert.Zero(t, n, "no rotation completes after the soft delete (err %v)", err)

	meta, err := svc.loadBarrierMeta(ctx, "k")
	require.NoError(t, err)
	assert.False(t, meta.DeletedAt.IsZero(), "the credential stays deleted")
	assert.Equal(t, before.CurrentVersion, meta.CurrentVersion, "no version is installed")
	assert.Len(t, meta.History, len(before.History), "no history is pruned")
	_, err = svc.RetrieveCredentialBuffer(ctx, "k")
	require.ErrorIs(t, err, ErrCredentialDeleted)

	require.NoError(t, svc.UndeleteCredential(ctx, "k"))
	assert.Equal(t, "k-initial", retrieveString(t, svc, "k"))
}

// TestListVersions_DestroyedCurrentListsTheSurvivors verifies destroying
// only the current version leaves the credential listed by its surviving
// versions, and its destroyed ones are not listed.
func TestListVersions_DestroyedCurrentListsTheSurvivors(t *testing.T) {
	ctx := context.Background()
	svc := newBarrierService(t)
	require.NoError(t, svc.StoreCredential(ctx, "k", []byte("v1")))
	_, err := svc.RotateCredential(ctx, "k", RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour})
	require.NoError(t, err)
	require.NoError(t, svc.DestroyCredentialVersions(ctx, "k", 2))

	versions, err := svc.ListCredentialVersions(ctx, "k")
	require.NoError(t, err)
	require.Len(t, versions, 1)
	assert.Equal(t, uint64(1), versions[0].Version)
	assert.False(t, versions[0].IsCurrent)
	buf, err := svc.RetrieveCredentialVersionBuffer(ctx, "k", 1)
	require.NoError(t, err)
	buf.Destroy()

	require.NoError(t, svc.DestroyCredentialVersions(ctx, "k", 1))
	versions, err = svc.ListCredentialVersions(ctx, "k")
	require.NoError(t, err)
	assert.Empty(t, versions, "a destroyed version is not listed")
}

// TestLifecycle_EmptyGCRecordIsNoCredential verifies the record
// GCExpiredVersions leaves on a name that never held a value does not make
// the name a live credential, on the lookup and the mutation paths alike.
func TestLifecycle_EmptyGCRecordIsNoCredential(t *testing.T) {
	ctx := context.Background()
	svc := newBarrierService(t)
	_, err := svc.GCExpiredVersions(ctx, "ghost")
	require.NoError(t, err)
	// Whatever GC left, an empty record stands for no credential.
	require.NoError(t, svc.store.Put(ctx, metaKey("ghost"), []byte("{}")))

	_, err = svc.DescribeCredential(ctx, "ghost")
	require.ErrorIs(t, err, ErrCredentialNotFound)
	_, err = svc.ListCredentialVersions(ctx, "ghost")
	require.ErrorIs(t, err, ErrCredentialNotFound)
	for name, op := range map[string]func() error{
		"soft delete": func() error { return svc.SoftDeleteCredential(ctx, "ghost") },
		"undelete":    func() error { return svc.UndeleteCredential(ctx, "ghost") },
		"destroy":     func() error { return svc.DestroyCredentialVersions(ctx, "ghost") },
		"metadata":    func() error { return svc.SetCredentialMetadata(ctx, "ghost", map[string]string{"a": "b"}) },
	} {
		require.ErrorIs(t, op(), ErrCredentialNotFound, name)
	}
}
