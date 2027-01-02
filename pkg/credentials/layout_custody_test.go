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
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestBindStoreFrom_ProviderPlaintextCustody: a rebind onto a store opened
// through a provider-plaintext backend leaves a credential with a
// release-on-evidence policy in the earlier store, untouched, and moves
// every other credential with the destination's custody class recorded on
// its current and every history version.
func TestBindStoreFrom_ProviderPlaintextCustody(t *testing.T) {
	ctx := context.Background()
	from := memStore(t)
	src := newMoveService(t, from, nil, &fakeAuditLogger{})
	seedGuarded(t, src, "guarded")
	require.NoError(t, src.StoreCredential(ctx, "open", []byte("v1")))
	_, err := src.RotateCredential(ctx, "open", RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour})
	require.NoError(t, err)

	dest := memStore(t)
	svc := newUnboundServiceWith(t, withBackend(storeBackend{d: plaintextDescriptor, st: dest}))
	require.NoError(t, svc.BindStoreFrom(ctx, dest, from))

	t.Run("evidence policy stays at the source", func(t *testing.T) {
		for _, key := range []string{credentialPrefix + "guarded", MetaKeyPrefix + "guarded", versionKey("guarded", 1)} {
			held, err := holdsKey(ctx, from, key)
			require.NoError(t, err)
			assert.True(t, held, "%s stays in the earlier store", key)
			held, err = holdsKey(ctx, dest, key)
			require.NoError(t, err)
			assert.False(t, held, "%s is not copied to the provider-plaintext store", key)
		}
		read, value := readValue(t, src, "guarded", 0)
		assert.Equal(t, "v2", value)
		assert.Equal(t, CustodyPlatform, read.Custody)
	})

	t.Run("allowed credential reads back with the new custody", func(t *testing.T) {
		read, value := readValue(t, svc, "open", 0)
		assert.Equal(t, "v2", value)
		assert.Equal(t, uint64(2), read.Version)
		assert.Equal(t, CustodyProviderPlaintext, read.Custody)
		read, value = readValue(t, svc, "open", 1)
		assert.Equal(t, "v1", value)
		assert.Equal(t, CustodyProviderPlaintext, read.Custody, "a moved history version carries the new custody")
		held, err := holdsKey(ctx, from, credentialPrefix+"open")
		require.NoError(t, err)
		assert.False(t, held, "the moved credential leaves the earlier store")
	})
}

// TestMoveLayoutInto_RefusedNamesReported: the refused credential is named
// in the move's LayoutConflictError, apart from the conflicts.
func TestMoveLayoutInto_RefusedNamesReported(t *testing.T) {
	ctx := context.Background()
	from := memStore(t)
	src := newMoveService(t, from, nil, &fakeAuditLogger{})
	seedGuarded(t, src, "guarded")
	dest := memStore(t)

	err := moveLayoutInto(ctx, src.sealStore(from), src.sealStore(dest), plaintextDescriptor)
	var conflict *LayoutConflictError
	require.ErrorAs(t, err, &conflict)
	assert.Empty(t, conflict.Names)
	assert.Equal(t, []string{"guarded"}, conflict.Refused)
	assert.Contains(t, err.Error(), "refuses the release-on-evidence policy of guarded")

	err = moveLayoutInto(ctx, src.sealStore(from), src.sealStore(dest), remoteDescriptor)
	require.ErrorAs(t, err, &conflict, "a provider-envelope store refuses the same credential")
	assert.Equal(t, []string{"guarded"}, conflict.Refused)
	held, err := holdsKey(ctx, dest, credentialPrefix+"guarded")
	require.NoError(t, err)
	assert.False(t, held, "the refused credential is not copied")

	platform := BackendDescriptor{Name: "layout-platform", Provider: "qrdb", Custody: CustodyPlatform}
	require.NoError(t, moveLayoutInto(ctx, src.sealStore(from), src.sealStore(dest), platform),
		"a platform store takes the same credential")
	held, err = holdsKey(ctx, dest, credentialPrefix+"guarded")
	require.NoError(t, err)
	assert.True(t, held)
}

// TestLayoutCustody_UnreadableAndAlreadyStamped: metadata that does not
// decode is refused for a provider's custody, naming the credential and
// keeping the decode error, and metadata already stamped with the
// destination's class is returned as it is.
func TestLayoutCustody_UnreadableAndAlreadyStamped(t *testing.T) {
	t.Run("unreadable", func(t *testing.T) {
		out, err := layoutCustody("broken", []byte("not json"), plaintextDescriptor)
		require.Error(t, err)
		assert.Nil(t, out)
		var unreadable *layoutMetaUnreadableError
		require.ErrorAs(t, err, &unreadable)
		assert.Contains(t, err.Error(), "metadata of credential broken does not decode")
		var syntax *json.SyntaxError
		assert.ErrorAs(t, err, &syntax, "the decode error is kept")
	})

	t.Run("already stamped", func(t *testing.T) {
		raw, err := json.Marshal(&credentialMeta{
			Custody: CustodyProviderPlaintext,
			History: []credentialMetaEntry{{Custody: CustodyProviderPlaintext}},
		})
		require.NoError(t, err)
		want := append([]byte(nil), raw...)
		out, err := layoutCustody("stamped", raw, plaintextDescriptor)
		require.NoError(t, err)
		assert.Equal(t, want, out)
	})
}

// TestReadCredential_RefusesAnInvalidName: a barrier read of a name that
// fails validation is refused before any store read.
func TestReadCredential_RefusesAnInvalidName(t *testing.T) {
	svc := newMoveService(t, memStore(t), nil, &fakeAuditLogger{})
	require.Equal(t, StrategyBarrier, svc.strategy)
	got, err := svc.ReadCredential(context.Background(), "", 0)
	require.Error(t, err)
	assert.Nil(t, got)
}

// TestLifecycleInactiveError_NamesTheOperation: the refusal names the
// operation and matches ErrLifecycleInactive.
func TestLifecycleInactiveError_NamesTheOperation(t *testing.T) {
	err := error(&LifecycleInactiveError{Op: "destroy credential"})
	assert.Equal(t, "credentials: destroy credential: credential lifecycle not active on every cluster member", err.Error())
	assert.ErrorIs(t, err, ErrLifecycleInactive)
}
