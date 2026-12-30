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
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

func readSecret(t *testing.T, p ServicePrincipalSecrets, ref string) string {
	t.Helper()
	buf, err := p.Retrieve(t.Context(), ref)
	require.NoError(t, err)
	defer buf.Destroy()
	var value string
	require.NoError(t, buf.WithBytes(func(b []byte) error {
		value = string(b)
		return nil
	}))
	return value
}

// A service principal's secret is a sealed record of its own: the store holds
// no plaintext of it, and it is under none of the named credentials' keys.
func TestServicePrincipalSecrets_SealedBesideTheNamedCredentials(t *testing.T) {
	ctx := t.Context()
	st := seal.NewMemoryBackend()
	svc := newUnboundService(t)
	require.NoError(t, svc.BindStore(ctx, st))
	svc.SetSealedFormatGate(func() bool { return true })
	secrets := NewServicePrincipalSecrets(svc)

	require.NoError(t, secrets.Store(ctx, "id/cred", []byte("s3cret")))
	assert.Equal(t, "s3cret", readSecret(t, secrets, "id/cred"))
	raw, err := st.Get(ctx, ServicePrincipalKeyPrefix+"id/cred")
	require.NoError(t, err)
	assert.True(t, isSealed(raw), "the store holds the secret unsealed")
	for _, prefix := range layoutPrefixes {
		keys, err := st.List(ctx, prefix)
		require.NoError(t, err)
		assert.Empty(t, keys, prefix)
	}
	held, err := HoldsRecords(ctx, st)
	require.NoError(t, err)
	assert.True(t, held)

	require.NoError(t, secrets.Delete(ctx, "id/cred"))
	_, err = secrets.Retrieve(ctx, "id/cred")
	require.ErrorIs(t, err, ErrCredentialNotFound)
	require.ErrorIs(t, secrets.Delete(ctx, "id/cred"), ErrCredentialNotFound)
}

func TestServicePrincipalSecrets_Refusals(t *testing.T) {
	ctx := t.Context()
	secrets := NewServicePrincipalSecrets(newBarrierService(t))
	require.ErrorIs(t, secrets.Store(ctx, " ", []byte("v")), ErrEmptyCredentialName)
	require.ErrorIs(t, secrets.Store(ctx, "id/cred", nil), ErrEmptyCredentialValue)

	manual, err := NewCredentialService(nil, nil, slog.Default())
	require.NoError(t, err)
	require.ErrorIs(t, NewServicePrincipalSecrets(manual).Store(ctx, "id/cred", []byte("v")), ErrInvalidStrategy)

	unbound := NewServicePrincipalSecrets(newUnboundService(t))
	require.ErrorIs(t, unbound.Store(ctx, "id/cred", []byte("v")), ErrStoreUnavailable)
	_, err = unbound.Retrieve(ctx, "id/cred")
	require.ErrorIs(t, err, ErrStoreUnavailable)
	require.NotErrorIs(t, err, ErrCredentialNotFound)
	require.ErrorIs(t, unbound.Delete(ctx, "id/cred"), ErrStoreUnavailable)
}

// A move of the store takes the secrets along, once: a secret deleted from the
// destination does not come back from a source copy that a pass cut short left.
// A named credential of the same name moves on its own.
func TestMoveLayout_MovesServicePrincipalSecrets(t *testing.T) {
	ctx := t.Context()
	from, to := seal.NewMemoryBackend(), seal.NewMemoryBackend()
	const ref = "id/cred"
	key := ServicePrincipalKeyPrefix + ref
	require.NoError(t, from.Put(ctx, key, []byte("s3cret")))

	cut := &faultyStore{Store: from, op: "delete", key: key}
	require.Error(t, moveLayout(ctx, cut, to))
	assert.True(t, cut.fired)
	requireValue(t, to, key, "s3cret")
	requireValue(t, from, key, "s3cret")

	require.NoError(t, to.Delete(ctx, key))
	named := putLayout(t, from, ref, "v")
	require.NoError(t, moveLayout(ctx, from, to))
	requireAbsent(t, to, key)
	requireAbsent(t, from, key)
	for _, k := range named {
		requireValue(t, to, k, "v@"+k)
	}
}

func TestMoveLayout_ServicePrincipalSecretFaults(t *testing.T) {
	for _, op := range []string{"list", "get"} {
		t.Run(op, func(t *testing.T) {
			ctx := t.Context()
			from, to := seal.NewMemoryBackend(), seal.NewMemoryBackend()
			key := ServicePrincipalKeyPrefix + "id/cred"
			require.NoError(t, from.Put(ctx, key, []byte("s3cret")))
			at := key
			if op == "list" {
				at = ServicePrincipalKeyPrefix
			}
			require.Error(t, moveLayout(ctx, &faultyStore{Store: from, op: op, key: at}, to))
			requireValue(t, from, key, "s3cret")
			requireAbsent(t, to, key)
			require.NoError(t, moveLayout(ctx, from, to))
			requireValue(t, to, key, "s3cret")
		})
	}
}
