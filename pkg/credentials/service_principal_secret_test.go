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
	"log/slog"
	"testing"
	"time"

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
	manual, err := NewCredentialService(nil, nil, slog.Default())
	require.NoError(t, err)
	for _, tc := range []struct {
		name string
		svc  *CredentialService
		ref  string
		want error
	}{
		{name: "blank ref", svc: newBarrierService(t), ref: " ", want: ErrEmptyCredentialName},
		{name: "manual strategy", svc: manual, ref: "id/cred", want: ErrInvalidStrategy},
		{name: "no store bound", svc: newUnboundService(t), ref: "id/cred", want: ErrStoreUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			secrets := NewServicePrincipalSecrets(tc.svc)
			require.ErrorIs(t, secrets.Store(ctx, tc.ref, []byte("v")), tc.want)
			buf, err := secrets.Retrieve(ctx, tc.ref)
			require.ErrorIs(t, err, tc.want)
			require.NotErrorIs(t, err, ErrCredentialNotFound)
			assert.Nil(t, buf)
			require.ErrorIs(t, secrets.Delete(ctx, tc.ref), tc.want)
			requireNoneAdmitted(t, tc.svc)
		})
	}

	svc := newBarrierService(t)
	require.ErrorIs(t, NewServicePrincipalSecrets(svc).Store(ctx, "id/cred", nil), ErrEmptyCredentialValue)
	requireNoneAdmitted(t, svc)
}

// requireNoneAdmitted fails if an operation that returned still holds its
// admission, which would block every later binding of a store.
func requireNoneAdmitted(t *testing.T, svc *CredentialService) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, svc.admitMu.LockContext(ctx), "an operation kept its admission")
	svc.admitMu.Unlock()
}

// retrieveError retrieves ref for its error alone.
func retrieveError(t *testing.T, p ServicePrincipalSecrets, ref string) error {
	t.Helper()
	buf, err := p.Retrieve(t.Context(), ref)
	if err != nil {
		assert.Nil(t, buf)
		return err
	}
	buf.Destroy()
	return nil
}

// A failing store is reported as a failure, never as an absent secret. The
// secret stays as it was, nothing is audited as done, and a retry succeeds.
func TestServicePrincipalSecrets_StoreFaults(t *testing.T) {
	const ref = "id/cred"
	key := ServicePrincipalKeyPrefix + ref
	store := func(t *testing.T, p ServicePrincipalSecrets) error {
		return p.Store(t.Context(), ref, []byte("s3cret"))
	}
	retrieve := func(t *testing.T, p ServicePrincipalSecrets) error {
		return retrieveError(t, p, ref)
	}
	remove := func(t *testing.T, p ServicePrincipalSecrets) error {
		return p.Delete(t.Context(), ref)
	}
	for _, tc := range []struct {
		name   string
		fault  string
		call   func(*testing.T, ServicePrincipalSecrets) error
		op     string
		before bool   // the store holds the secret before the call
		after  bool   // and after the retry
		audit  string // the action the retry records
	}{
		{name: "write", fault: "put", call: store, op: "store service principal secret", after: true, audit: "store"},
		{name: "read", fault: "get", call: retrieve, op: "retrieve service principal secret", before: true, after: true},
		{name: "check before delete", fault: "list", call: remove, op: "delete service principal secret", before: true, audit: "delete"},
		{name: "delete", fault: "delete", call: remove, op: "delete service principal secret", before: true, audit: "delete"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := seal.NewMemoryBackend()
			if tc.before {
				require.NoError(t, mem.Put(t.Context(), key, []byte("s3cret")))
			}
			requireHeld := func(held bool) {
				t.Helper()
				if held {
					requireValue(t, mem, key, "s3cret")
				} else {
					requireAbsent(t, mem, key)
				}
			}
			log := &fakeAuditLogger{}
			svc := newUnboundServiceWith(t, WithAuditLogger(log))
			require.NoError(t, svc.BindStore(t.Context(), &faultyStore{Store: mem, op: tc.fault, key: key}))
			secrets := NewServicePrincipalSecrets(svc)

			err := tc.call(t, secrets)
			var opErr *OperationError
			require.ErrorAs(t, err, &opErr)
			assert.Equal(t, tc.op, opErr.Op)
			require.ErrorIs(t, err, errInjected)
			require.NotErrorIs(t, err, ErrCredentialNotFound)
			requireHeld(tc.before)
			assert.Empty(t, log.snapshot(), "a failed operation is audited as done")
			requireNoneAdmitted(t, svc)

			require.NoError(t, tc.call(t, secrets))
			requireHeld(tc.after)
			if tc.audit == "" {
				assert.Empty(t, log.snapshot())
				return
			}
			_, ok := log.findByAction(tc.audit)
			assert.True(t, ok, "the retry is not audited")
			assert.Len(t, log.snapshot(), 1)
		})
	}
}

// While the store's move has not finished, a secret still in the earlier store
// is not absent: every operation reports the move, writes nothing, and the
// operation after the fault clears finishes the move and finds the secret.
func TestServicePrincipalSecrets_WaitForAnUnfinishedMove(t *testing.T) {
	ctx := t.Context()
	const ref = "id/cred"
	key := ServicePrincipalKeyPrefix + ref
	first, second := seal.NewMemoryBackend(), seal.NewMemoryBackend()
	require.NoError(t, first.Put(ctx, key, []byte("s3cret")))
	from := &faultyStore{Store: first, op: "list", key: ServicePrincipalKeyPrefix}
	svc := newUnboundService(t)
	require.NoError(t, svc.BindStoreFrom(ctx, second, from), "a failed move does not fail the bind")
	require.True(t, from.fired)
	secrets := NewServicePrincipalSecrets(svc)

	for name, call := range map[string]func() error{
		"store":    func() error { return secrets.Store(ctx, "id/new", []byte("v")) },
		"retrieve": func() error { return retrieveError(t, secrets, ref) },
		"delete":   func() error { return secrets.Delete(ctx, ref) },
	} {
		from.mu.Lock()
		from.fired = false
		from.mu.Unlock()
		err := call()
		require.ErrorIs(t, err, errInjected, name)
		require.NotErrorIs(t, err, ErrCredentialNotFound, name)
		requireValue(t, first, key, "s3cret")
		requireAbsent(t, second, key)
		requireAbsent(t, second, ServicePrincipalKeyPrefix+"id/new")
		requireNoneAdmitted(t, svc)
	}

	assert.Equal(t, "s3cret", readSecret(t, secrets, ref))
	requireAbsent(t, first, key)
	requireValue(t, second, key, "s3cret")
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
	const ref = "id/cred"
	key := ServicePrincipalKeyPrefix + ref
	settled := LayoutMovedPrefix + layoutSecretSource + "/" + ref
	for _, tc := range []struct {
		name   string
		to     bool // the fault is in the destination
		op     string
		at     string
		copied bool // the batch applied before the fault
	}{
		{name: "source list", op: "list", at: ServicePrincipalKeyPrefix},
		{name: "source read", op: "get", at: key},
		{name: "guarded batch, secret", to: true, op: "putall", at: key},
		{name: "guarded batch, settlement record", to: true, op: "putall", at: settled},
		{name: "source delete", op: "delete", at: key, copied: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			fromMem, toMem := seal.NewMemoryBackend(), seal.NewMemoryBackend()
			require.NoError(t, fromMem.Put(ctx, key, []byte("s3cret")))
			fault := &faultyStore{Store: fromMem, op: tc.op, key: tc.at}
			var from, to Store = fault, toMem
			if tc.to {
				fault.Store = toMem
				from, to = fromMem, fault
			}

			require.ErrorIs(t, moveLayout(ctx, from, to), errInjected)
			requireValue(t, fromMem, key, "s3cret")
			if tc.copied {
				requireValue(t, toMem, key, "s3cret")
				requireValue(t, toMem, settled, "1")
			} else {
				requireAbsent(t, toMem, key)
				requireAbsent(t, toMem, settled)
			}

			require.NoError(t, moveLayout(ctx, from, to))
			requireValue(t, toMem, key, "s3cret")
			requireValue(t, toMem, settled, "1")
			requireAbsent(t, fromMem, key)
		})
	}
}

// deletedBeforeReadStore deletes key just before a read of it: the window
// between a move's list and its read.
type deletedBeforeReadStore struct {
	Store
	key string
}

func (s deletedBeforeReadStore) Get(ctx context.Context, key string) ([]byte, error) {
	if key == s.key {
		if err := s.Delete(ctx, key); err != nil {
			return nil, err
		}
	}
	return s.Store.Get(ctx, key)
}

// A secret deleted from the source after the move listed it is not moved, not
// recorded as moved, and does not stop the secrets after it.
func TestMoveLayout_SkipsAServicePrincipalSecretDeletedAfterTheList(t *testing.T) {
	ctx := t.Context()
	from, to := seal.NewMemoryBackend(), seal.NewMemoryBackend()
	gone, kept := ServicePrincipalKeyPrefix+"id/a", ServicePrincipalKeyPrefix+"id/b"
	require.NoError(t, from.Put(ctx, gone, []byte("gone")))
	require.NoError(t, from.Put(ctx, kept, []byte("s3cret")))

	require.NoError(t, moveLayout(ctx, deletedBeforeReadStore{Store: from, key: gone}, to))
	requireAbsent(t, to, gone)
	requireAbsent(t, to, LayoutMovedPrefix+layoutSecretSource+"/id/a")
	requireValue(t, to, kept, "s3cret")
	requireAbsent(t, from, kept)
}
