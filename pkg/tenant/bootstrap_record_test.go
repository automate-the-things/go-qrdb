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

package tenant

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// The store keys of tenant acme's sealed key and its bootstrap record, in the
// namespace the tenant barrier gives its store.
const (
	acmeRootKey = "acme/tenant/acme/root-key"
	acmeRecord  = acmeRootKey + ".bootstrap-record"
	acmePending = acmeRootKey + ".bootstrap-record.pending"

	recordPassphrase = "correct-horse-battery"
)

// recordNode is one node that serves tenant acme: its own service and barrier
// registry, over a store the test can read and alter.
type recordNode struct {
	svc  *TenantService
	hook *hookCapture
	base *seal.MemoryBackend
}

func newRecordNode(t *testing.T, opts ...TenantServiceOption) *recordNode {
	t.Helper()
	svc, _, hook := newHookService(t, opts...)
	n := &recordNode{svc: svc, hook: hook, base: seal.NewMemoryBackend()}
	_, err := svc.CreateTenant(context.Background(), "acme", "Acme", "", testFirstAdmin())
	require.NoError(t, err)
	n.restart(t)
	return n
}

// restart registers acme's barrier again over the node's store, as a start of
// the node does.
func (n *recordNode) restart(t *testing.T) {
	t.Helper()
	if err := n.svc.registry.UnregisterTenant("acme"); err != nil {
		require.ErrorIs(t, err, seal.ErrTenantNotFound)
	}
	_, err := n.svc.registry.RegisterTenant(context.Background(), "acme", n.base,
		seal.BarrierConfig{RootKeyPath: "tenant/acme/root-key"}, seal.NewDeferredSoftwareStrategy())
	require.NoError(t, err)
}

func (n *recordNode) init(t *testing.T) {
	t.Helper()
	_, err := n.svc.TenantBarrierInitWithStrategy(WithTenantID(context.Background(), "acme"), "acme",
		[]byte(recordPassphrase), 0, 0, seal.StrategyPassphrase, nil)
	require.NoError(t, err)
}

func (n *recordNode) unseal() error {
	return n.svc.TenantBarrierUnseal(WithTenantID(context.Background(), "acme"), "acme", []byte(recordPassphrase))
}

func (n *recordNode) sealed(t *testing.T) bool {
	t.Helper()
	tb, err := n.svc.registry.GetTenant("acme")
	require.NoError(t, err)
	return tb.IsSealed()
}

func (n *recordNode) get(t *testing.T, key string) []byte {
	t.Helper()
	v, err := n.base.Get(context.Background(), key)
	require.NoError(t, err)
	return v
}

func (n *recordNode) put(t *testing.T, key string, value []byte) {
	t.Helper()
	require.NoError(t, n.base.Put(context.Background(), key, value))
}

func (n *recordNode) record(t *testing.T) bootstrapRecord {
	t.Helper()
	var r bootstrapRecord
	require.NoError(t, json.Unmarshal(n.get(t, acmeRecord), &r))
	return r
}

// requireRefused fails unless err is the record's refusal for reason, the
// tenant is sealed and the ready hook did not run.
func (n *recordNode) requireRefused(t *testing.T, err, reason error) {
	t.Helper()
	var mismatch *BootstrapRecordMismatchError
	require.ErrorAs(t, err, &mismatch)
	require.Equal(t, "acme", mismatch.TenantID)
	require.ErrorIs(t, err, reason)
	require.True(t, n.sealed(t), "a refused record leaves the tenant sealed")
	require.Zero(t, n.hook.count(), "the ready hook ran for a tenant that does not serve")
}

// An init leaves a record of exactly the five fields beside the sealed key, and
// every later unseal, in this process and after a restart, accepts it as it is.
func TestBootstrapRecord_WrittenAtInit_VerifiedAtUnseal(t *testing.T) {
	n := newRecordNode(t)
	n.init(t)
	raw := n.get(t, acmeRecord)

	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &fields))
	require.Len(t, fields, 4, "the verifier is absent until the node holds one: %s", raw)
	for _, f := range []string{"version", "key_digest", "epoch", "mac"} {
		require.Contains(t, fields, f)
	}
	require.Equal(t, uint64(1), n.record(t).Epoch)

	tb, err := n.svc.registry.GetTenant("acme")
	require.NoError(t, err)
	require.NoError(t, tb.Seal())
	n.hook.reset()
	require.NoError(t, n.unseal())
	require.Equal(t, 1, n.hook.count())

	n.restart(t)
	require.True(t, n.sealed(t))
	require.Error(t, n.svc.TenantBarrierUnseal(WithTenantID(context.Background(), "acme"), "acme", []byte("wrong-horse-battery")))
	require.NoError(t, n.unseal())
	require.False(t, n.sealed(t))
	require.Equal(t, raw, n.get(t, acmeRecord), "an unseal does not rewrite the record")
}

// A field altered in the record, or the sealed key altered under it, seals the
// tenant again. Putting the original back opens it.
func TestBootstrapRecord_TamperedField_ResealsTenant(t *testing.T) {
	edit := func(change func(r *bootstrapRecord)) func(*testing.T, *recordNode) {
		return func(t *testing.T, n *recordNode) {
			r := n.record(t)
			change(&r)
			raw, err := json.Marshal(&r)
			require.NoError(t, err)
			n.put(t, acmeRecord, raw)
		}
	}
	raw := func(s string) func(*testing.T, *recordNode) {
		return func(t *testing.T, n *recordNode) { n.put(t, acmeRecord, []byte(s)) }
	}
	cases := map[string]struct {
		tamper func(*testing.T, *recordNode)
		reason error
	}{
		"version":        {edit(func(r *bootstrapRecord) { r.Version = 2 }), errBootstrapRecordVersion},
		"digest":         {edit(func(r *bootstrapRecord) { r.KeyDigest[0] ^= 1 }), errBootstrapRecordMAC},
		"short digest":   {edit(func(r *bootstrapRecord) { r.KeyDigest = r.KeyDigest[1:] }), errBootstrapRecordMalformed},
		"verifier":       {edit(func(r *bootstrapRecord) { r.Verifier = []byte("another credential") }), errBootstrapRecordMAC},
		"epoch":          {edit(func(r *bootstrapRecord) { r.Epoch++ }), errBootstrapRecordMAC},
		"zero epoch":     {edit(func(r *bootstrapRecord) { r.Epoch = 0 }), errBootstrapRecordMalformed},
		"mac":            {edit(func(r *bootstrapRecord) { r.MAC[0] ^= 1 }), errBootstrapRecordMAC},
		"no mac":         {edit(func(r *bootstrapRecord) { r.MAC = nil }), errBootstrapRecordMAC},
		"not a record":   {raw("not a record"), errBootstrapRecordMalformed},
		"empty":          {raw(""), errBootstrapRecordMalformed},
		"unknown field":  {raw(`{"version":1,"roster":"x"}`), errBootstrapRecordMalformed},
		"trailing bytes": {func(t *testing.T, n *recordNode) { n.put(t, acmeRecord, append(n.get(t, acmeRecord), "{}"...)) }, errBootstrapRecordMalformed},
		"sealed key": {func(t *testing.T, n *recordNode) {
			var sealed seal.SealedRootKey
			require.NoError(t, json.Unmarshal(n.get(t, acmeRootKey), &sealed))
			sealed.CreatedAt = sealed.CreatedAt.Add(-time.Hour)
			blob, err := json.Marshal(&sealed)
			require.NoError(t, err)
			n.put(t, acmeRootKey, blob)
		}, errBootstrapRecordDigest},
	}
	n := newRecordNode(t)
	n.init(t)
	record, rootKey := n.get(t, acmeRecord), n.get(t, acmeRootKey)
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			n.restart(t)
			n.hook.reset()
			tc.tamper(t, n)

			n.requireRefused(t, n.unseal(), tc.reason)

			// The refused unseal moved the sealed key's epoch on, and a barrier
			// refuses an older one than it has seen: the originals go back as
			// an operator restores them, with the node down.
			n.put(t, acmeRecord, record)
			n.put(t, acmeRootKey, rootKey)
			n.restart(t)
			require.NoError(t, n.unseal())
			require.False(t, n.sealed(t))
			require.Equal(t, 1, n.hook.count())
		})
	}
}

// Two nodes hold the tenant under the same passphrase, each with its own key:
// the record of one is refused by the other, pending or in place.
func TestBootstrapRecord_AnotherReplicasRecord_ResealsTenant(t *testing.T) {
	a, b := newRecordNode(t), newRecordNode(t)
	a.init(t)
	b.init(t)
	own := a.get(t, acmeRecord)
	require.NotEqual(t, own, b.get(t, acmeRecord))

	a.restart(t)
	a.hook.reset()
	a.put(t, acmeRecord, b.get(t, acmeRecord))
	a.requireRefused(t, a.unseal(), errBootstrapRecordMAC)

	// A pending record is no way round the check.
	require.NoError(t, a.base.Delete(context.Background(), acmeRecord))
	a.put(t, acmePending, b.get(t, acmeRecord))
	a.requireRefused(t, a.unseal(), errBootstrapRecordMAC)

	a.put(t, acmeRecord, own)
	require.NoError(t, a.unseal())
}

// The MAC binds the record to its tenant: under one key, one tenant's record is
// not another's.
func TestBootstrapRecordKeeper_RecordOfAnotherTenantRefused(t *testing.T) {
	mac := func(data []byte) ([]byte, error) { return append([]byte("under one key:"), data...), nil }
	var k bootstrapRecordKeeper
	digest := make([]byte, 32)
	record, err := k.New(t.Context(), "acme", nil, nil, digest, mac)
	require.NoError(t, err)
	require.NoError(t, k.Check("acme", record, digest, mac))
	require.ErrorIs(t, k.Check("globex", record, digest, mac), errBootstrapRecordMAC)
}

// A quorum unseal runs the same check as a passphrase unseal.
func TestBootstrapRecord_QuorumUnseal_TamperedRecordResealsTenant(t *testing.T) {
	n := newRecordNode(t, WithTenantHolderDeps(ceremony.HolderDeps{CA: newTenantHolderCA(t), TrustDomain: holderTrustDomain}))
	ctx := tenantAdminCtx("acme")
	holders := []*tenantHolder{newTenantHolder(t, "alice"), newTenantHolder(t, "bob")}
	shamirTenantWithClaimedHolders(t, n.svc, ctx, "acme", holders)
	quorum := func(op seal.QuorumOp) error {
		_, err := submitTenant(t, n.svc, ctx, "acme", op, holders[0])
		require.NoError(t, err)
		_, err = submitTenant(t, n.svc, ctx, "acme", op, holders[1])
		return err
	}
	own := n.get(t, acmeRecord)
	require.NoError(t, quorum(seal.OpSeal))
	require.True(t, n.sealed(t))

	r := n.record(t)
	r.Epoch++
	tampered, err := json.Marshal(&r)
	require.NoError(t, err)
	n.put(t, acmeRecord, tampered)
	n.hook.reset()
	n.requireRefused(t, quorum(seal.OpUnseal), errBootstrapRecordMAC)

	n.put(t, acmeRecord, own)
	require.NoError(t, quorum(seal.OpUnseal))
	require.False(t, n.sealed(t))
}

// A no-encryption tenant keeps no lasting key, so it has no record, and one
// left by a key that was replaced is refused.
func TestBootstrapRecord_NoEncryptionTenantHasNone(t *testing.T) {
	n := newRecordNode(t)
	ctx := WithTenantID(context.Background(), "acme")
	_, err := n.svc.TenantBarrierInitWithStrategy(ctx, "acme", nil, 0, 0, seal.StrategyNone, nil)
	require.NoError(t, err)
	found, err := n.base.Exists(ctx, acmeRecord)
	require.NoError(t, err)
	require.False(t, found)

	keyed := newRecordNode(t)
	keyed.init(t)
	tb, err := n.svc.registry.GetTenant("acme")
	require.NoError(t, err)
	require.NoError(t, tb.Seal())
	n.put(t, acmeRecord, keyed.get(t, acmeRecord))
	var mismatch *BootstrapRecordMismatchError
	require.ErrorAs(t, tb.Unseal(ctx, seal.Credentials{}), &mismatch)
	require.ErrorIs(t, mismatch, errBootstrapRecordMAC)
	require.True(t, n.sealed(t))
}

// The first record takes the epoch of the tenant's init statement. An epoch
// that cannot be read fails the init: no record states a guess.
func TestBootstrapRecord_EpochOfTheInitStatement(t *testing.T) {
	book := &bookDouble{recorded: map[string]BarrierInitTerms{"acme": {StrategyID: seal.StrategyPassphrase, Epoch: 3}}}
	k := bootstrapRecordKeeper{book: book}
	mac := func(data []byte) ([]byte, error) { return []byte("mac"), nil }
	digest := make([]byte, 32)

	raw, err := k.New(t.Context(), "acme", nil, nil, digest, mac)
	require.NoError(t, err)
	var r bootstrapRecord
	require.NoError(t, json.Unmarshal(raw, &r))
	require.Equal(t, uint64(3), r.Epoch)

	raw, err = k.New(t.Context(), "no-statement", nil, nil, digest, mac)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &r))
	require.Equal(t, uint64(1), r.Epoch)

	book.readErr = errors.New("home store down")
	_, err = k.New(t.Context(), "acme", nil, nil, digest, mac)
	require.ErrorIs(t, err, book.readErr)
}

// A re-wrap keeps the epoch and the verifier of the record it replaces, and
// never signs the contents of one that is not authentic.
func TestBootstrapRecordKeeper_RewrapKeepsEpochAndVerifier(t *testing.T) {
	var k bootstrapRecordKeeper
	oldKey := func(data []byte) ([]byte, error) { return append([]byte("old:"), data...), nil }
	newKey := func(data []byte) ([]byte, error) { return append([]byte("new:"), data...), nil }
	prev := bootstrapRecord{Version: bootstrapRecordVersion, KeyDigest: make([]byte, 32), Verifier: []byte("verifier"), Epoch: 7}
	prev.MAC, _ = oldKey(prev.message("acme"))
	rawPrev, err := json.Marshal(&prev)
	require.NoError(t, err)
	digest := append([]byte{1}, make([]byte, 31)...)

	raw, err := k.New(t.Context(), "acme", rawPrev, oldKey, digest, newKey)
	require.NoError(t, err)
	require.NoError(t, k.Check("acme", raw, digest, newKey))
	var r bootstrapRecord
	require.NoError(t, json.Unmarshal(raw, &r))
	require.Equal(t, uint64(7), r.Epoch)
	require.Equal(t, []byte("verifier"), r.Verifier)

	_, err = k.New(t.Context(), "acme", rawPrev, newKey, digest, newKey)
	require.ErrorIs(t, err, errBootstrapRecordMAC)

	// A key that cannot be read is no mismatch, and no acceptance either.
	down := errors.New("key unavailable")
	noKey := func([]byte) ([]byte, error) { return nil, down }
	_, err = k.New(t.Context(), "acme", nil, nil, digest, noKey)
	require.ErrorIs(t, err, down)
	err = k.Check("acme", raw, digest, noKey)
	require.ErrorIs(t, err, down)
	var mismatch *BootstrapRecordMismatchError
	require.NotErrorAs(t, err, &mismatch)
}

func TestBootstrapRecordMismatchError_NamesTenantAndCause(t *testing.T) {
	err := &BootstrapRecordMismatchError{TenantID: "acme", Err: errBootstrapRecordDigest}
	require.Equal(t, `tenant: bootstrap record of "acme" does not match its key on this node: the record names another sealed key`, err.Error())
	require.ErrorIs(t, err, errBootstrapRecordDigest)
	require.Equal(t, `tenant: bootstrap record of "acme" does not match its key on this node`, (&BootstrapRecordMismatchError{TenantID: "acme"}).Error())
}
