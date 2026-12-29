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

package user

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/factorrecord"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// guardedBatch is one PutAllIfAllUnchanged call a batchRecorder saw.
type guardedBatch struct {
	guards []string
	writes []string
	// deletes are the keys among writes the batch deletes.
	deletes []string
}

// batchRecorder records each guarded batch, and runs before, when set, ahead of
// the guards.
type batchRecorder struct {
	*kvstoretest.GuardedMemoryStore
	batches []guardedBatch
	before  func()
}

func (r *batchRecorder) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if r.before != nil {
		r.before()
	}
	var b guardedBatch
	for _, g := range guards {
		b.guards = append(b.guards, g.Key)
	}
	for _, w := range writes {
		b.writes = append(b.writes, w.Key)
		if w.Delete {
			b.deletes = append(b.deletes, w.Key)
		}
	}
	r.batches = append(r.batches, b)
	return r.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

// bindingFixture is a user store with no option, one account in it, and the
// store beneath.
type bindingFixture struct {
	t     *testing.T
	kv    *batchRecorder
	users UserServicer
	id    uint64
}

func newBindingFixture(t *testing.T) *bindingFixture {
	t.Helper()
	kv := &batchRecorder{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	users, err := NewStore(kv, newTestIDGen(t))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	f := &bindingFixture{t: t, kv: kv, users: users}
	f.id = f.account("holder")
	return f
}

func (f *bindingFixture) account(name string) uint64 {
	f.t.Helper()
	u, err := f.users.CreateUser(f.t.Context(), &CreateUserRequest{Username: name, Email: name + "@example.com", TenantID: "acme"})
	if err != nil {
		f.t.Fatalf("CreateUser(%s): %v", name, err)
	}
	return u.ID
}

func (f *bindingFixture) add(key string, notAfter time.Time) {
	f.t.Helper()
	if _, err := f.users.AddCertBinding(f.t.Context(), f.id, namedThumbprint(key), unixOrZero(notAfter)); err != nil {
		f.t.Fatalf("AddCertBinding(%s): %v", key, err)
	}
}

// onlyBatch returns the one batch written since the last call of forget.
func (f *bindingFixture) onlyBatch() guardedBatch {
	f.t.Helper()
	if len(f.kv.batches) != 1 {
		f.t.Fatalf("%d batches, want exactly one: %+v", len(f.kv.batches), f.kv.batches)
	}
	return f.kv.batches[0]
}

func (f *bindingFixture) forget() { f.kv.batches = nil }

func (f *bindingFixture) raw(key string) []byte {
	f.t.Helper()
	raw, err := f.kv.Get(f.t.Context(), key)
	if err != nil {
		f.t.Fatalf("Get(%s): %v", key, err)
	}
	return raw
}

// factor returns the stored factor of the named key, or nil.
func (f *bindingFixture) factor(key string) *auth.AuthFactor {
	f.t.Helper()
	raw := f.raw(factorrecord.PrimaryKey(namedFactorID(key)))
	if len(raw) == 0 {
		return nil
	}
	out := &auth.AuthFactor{}
	if err := json.Unmarshal(raw, out); err != nil {
		f.t.Fatalf("factor of %s: %v", key, err)
	}
	return out
}

func (f *bindingFixture) set() *factorrecord.Set {
	f.t.Helper()
	set, _, err := factorrecord.ReadSet(f.t.Context(), f.kv, f.id)
	if err != nil {
		f.t.Fatalf("ReadSet: %v", err)
	}
	return set
}

// wantSet fails unless the set is at version and names exactly the factors of
// keys.
func (f *bindingFixture) wantSet(version uint64, keys ...string) {
	f.t.Helper()
	set := f.set()
	if set.Version != version || len(set.Active) != len(keys) {
		f.t.Fatalf("set = version %d %v, want version %d naming %v", set.Version, set.Active, version, keys)
	}
	for _, key := range keys {
		if set.Active[namedFactorID(key)] != auth.AuthFactorMTLS {
			f.t.Fatalf("set %v does not name the factor of %s", set.Active, key)
		}
	}
}

func (f *bindingFixture) bindings() []CertBinding {
	f.t.Helper()
	u, err := f.users.GetUser(f.t.Context(), f.id)
	if err != nil {
		f.t.Fatalf("GetUser: %v", err)
	}
	return u.CertBindings
}

// keysOf returns every key the named key's factor occupies for the account.
func (f *bindingFixture) keysOf(key string) []string {
	sum := sha256.Sum256([]byte(key))
	id := namedFactorID(key)
	return append([]string{factorrecord.PrimaryKey(id)}, factorrecord.IndexKeys(&auth.AuthFactor{
		ID: id, UserID: f.id, Type: auth.AuthFactorMTLS, Credential: sum[:], SPKICredential: sum[:],
	})...)
}

// wantKeys fails unless every key of the named key's factor is stored, or none.
func (f *bindingFixture) wantKeys(key string, stored bool) {
	f.t.Helper()
	for _, k := range f.keysOf(key) {
		if got := len(f.raw(k)) > 0; got != stored {
			f.t.Fatalf("key %q of %s stored = %v, want %v", k, key, got, stored)
		}
	}
}

// touch rewrites the named key's stored factor as a use of it does.
func (f *bindingFixture) touch(key string, at time.Time) {
	f.t.Helper()
	factor := f.factor(key)
	factor.LastUsedAt = &at
	f.put(factor)
}

func (f *bindingFixture) put(factor *auth.AuthFactor) {
	f.t.Helper()
	data, err := json.Marshal(factor)
	if err != nil {
		f.t.Fatalf("marshal factor: %v", err)
	}
	if err := f.kv.Put(f.t.Context(), factorrecord.PrimaryKey(factor.ID), data); err != nil {
		f.t.Fatalf("put factor: %v", err)
	}
}

// enrollElsewhere stores the named key's factor for another account.
func (f *bindingFixture) enrollElsewhere(key string, userID uint64) {
	f.t.Helper()
	sum := sha256.Sum256([]byte(key))
	factor := &auth.AuthFactor{ID: "other-" + key, UserID: userID, Type: auth.AuthFactorMTLS, Credential: sum[:], SPKICredential: sum[:]}
	f.put(factor)
	for _, k := range factorrecord.IndexKeys(factor) {
		if err := f.kv.Put(f.t.Context(), k, []byte(factor.ID)); err != nil {
			f.t.Fatalf("put %s: %v", k, err)
		}
	}
}

// snapshot returns every stored key and value.
func (f *bindingFixture) snapshot() map[string]string {
	f.t.Helper()
	all := map[string]string{}
	if err := f.kv.Scan(f.t.Context(), "", func(key string, value []byte) error {
		all[key] = string(value)
		return nil
	}); err != nil {
		f.t.Fatalf("Scan: %v", err)
	}
	return all
}

func (f *bindingFixture) wantUnchanged(before map[string]string) {
	f.t.Helper()
	after := f.snapshot()
	for key, value := range before {
		if after[key] != value {
			f.t.Fatalf("a refused write changed %q", key)
		}
	}
	if len(after) != len(before) {
		f.t.Fatalf("a refused write left %d keys, want %d", len(after), len(before))
	}
}

// soon returns a binding expiry about two seconds ahead, in the whole seconds a
// binding is stored in.
func soon() time.Time { return time.Unix(time.Now().Unix()+3, 0).UTC() }

func waitUntilExpired(notAfter time.Time) {
	time.Sleep(time.Until(notAfter) + 10*time.Millisecond)
}

func unixOrZero(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.Unix()
}

func namedThumbprint(key string) string {
	sum := sha256.Sum256([]byte(key))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func namedFactorID(key string) string { return "mtls-" + namedThumbprint(key) }

func namedBindings(keys ...string) []CertBinding {
	out := make([]CertBinding, 0, len(keys))
	for _, key := range keys {
		out = append(out, CertBinding{Thumbprint: namedThumbprint(key), Kind: CertBindingSPKIThumbprint})
	}
	return out
}

func wantSameKeys(t *testing.T, what string, got, want []string) {
	t.Helper()
	got, want = slices.Sorted(slices.Values(got)), slices.Sorted(slices.Values(want))
	if !slices.Equal(got, want) {
		t.Fatalf("%s = %q, want %q", what, got, want)
	}
}

func TestAddCertBinding_FactorInSameBatch(t *testing.T) {
	f := newBindingFixture(t)
	expiry := time.Unix(time.Now().Add(time.Hour).Unix(), 0).UTC()
	f.forget()
	f.add("a", expiry)

	b := f.onlyBatch()
	wantSameKeys(t, "writes", b.writes, append(f.keysOf("a"), primaryKey(f.id), factorrecord.SetKey(f.id)))
	wantSameKeys(t, "guards", b.guards, b.writes)
	f.wantKeys("a", true)
	f.wantSet(1, "a")
	factor := f.factor("a")
	sum := sha256.Sum256([]byte("a"))
	if factor.UserID != f.id || !factor.IsActive() || string(factor.SPKICredential) != string(sum[:]) ||
		factor.ExpiresAt == nil || !factor.ExpiresAt.Equal(expiry) {
		t.Fatalf("factor = %+v, want the account's active factor for the key, expiring at %s", factor, expiry)
	}

	t.Run("a key another account signs in with is refused", func(t *testing.T) {
		f.enrollElsewhere("taken", f.account("someone"))
		before := f.snapshot()
		_, err := f.users.AddCertBinding(t.Context(), f.id, namedThumbprint("taken"), 0)
		var exists *auth.FactorAlreadyExistsError
		if !errors.As(err, &exists) || exists.FactorID != "other-taken" {
			t.Fatalf("err = %v, want *auth.FactorAlreadyExistsError naming the factor", err)
		}
		f.wantUnchanged(before)
	})

	t.Run("a factor enrolled between the plan and the commit refuses both", func(t *testing.T) {
		other := f.account("racer")
		f.kv.before = func() {
			f.kv.before = nil
			f.enrollElsewhere("raced", other)
		}
		_, err := f.users.AddCertBinding(t.Context(), f.id, namedThumbprint("raced"), 0)
		if !errors.Is(err, auth.ErrFactorAlreadyExists) {
			t.Fatalf("err = %v, want ErrFactorAlreadyExists", err)
		}
		if got := f.bindings(); len(got) != 1 || f.factor("raced") != nil {
			t.Fatalf("bindings = %v, factor = %v; want neither for the raced key", got, f.factor("raced"))
		}
		if len(f.raw(certThumbprintIndexKey("acme", namedThumbprint("raced")))) != 0 {
			t.Fatal("the refused binding kept its index entry")
		}
	})

	t.Run("a sealed factor set refuses the binding", func(t *testing.T) {
		key, saved := factorrecord.SetKey(f.id), f.raw(factorrecord.SetKey(f.id))
		set := f.set()
		set.Sealed = true
		data, err := json.Marshal(set)
		if err != nil {
			t.Fatalf("marshal set: %v", err)
		}
		if err := f.kv.Put(t.Context(), key, data); err != nil {
			t.Fatalf("seal: %v", err)
		}
		before := f.snapshot()
		if _, err := f.users.AddCertBinding(t.Context(), f.id, namedThumbprint("late"), 0); !errors.Is(err, factorrecord.ErrSetSealed) {
			t.Fatalf("err = %v, want ErrSetSealed", err)
		}
		f.wantUnchanged(before)
		if err := f.kv.Put(t.Context(), key, saved); err != nil {
			t.Fatalf("restore: %v", err)
		}
	})

	t.Run("a factor record that cannot be read refuses the binding", func(t *testing.T) {
		key := factorrecord.PrimaryKey(namedFactorID("garbled"))
		if err := f.kv.Put(t.Context(), key, []byte("{")); err != nil {
			t.Fatalf("put: %v", err)
		}
		sum := sha256.Sum256([]byte("garbled"))
		if err := f.kv.Put(t.Context(), factorrecord.LookupKey(auth.AuthFactorMTLS, sum[:]), []byte(namedFactorID("garbled"))); err != nil {
			t.Fatalf("put: %v", err)
		}
		before := f.snapshot()
		_, err := f.users.AddCertBinding(t.Context(), f.id, namedThumbprint("garbled"), 0)
		var se *StoreError
		var de *factorrecord.SetDecodeError
		if !errors.As(err, &se) || !errors.As(err, &de) {
			t.Fatalf("err = %v, want *StoreError over *factorrecord.SetDecodeError", err)
		}
		f.wantUnchanged(before)
	})

	t.Run("a store without guarded batches refuses the binding", func(t *testing.T) {
		before := f.snapshot()
		users, err := NewStore(atomicOnlyStore{f.kv}, newTestIDGen(t))
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		_, err = users.AddCertBinding(t.Context(), f.id, namedThumbprint("b"), 0)
		var se *StoreError
		if !errors.As(err, &se) || !strings.Contains(se.Detail, "MultiGuardedBatchKVStore") {
			t.Fatalf("err = %v, want *StoreError naming the missing capability", err)
		}
		f.wantUnchanged(before)
	})
}

func TestRemoveCertBinding_FactorRemovedInSameBatch(t *testing.T) {
	kv := &batchRecorder{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	al := &fakeAuditLogger{}
	users, err := NewStore(kv, newTestIDGen(t), WithAuditLogger(al))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	f := &bindingFixture{t: t, kv: kv, users: users}
	f.id = f.account("holder")
	f.add("a", time.Time{})
	f.wantSet(1, "a")

	// Another use of the factor lands before every attempt's commit, so the
	// guard on it never holds.
	uses := 0
	f.kv.before = func() {
		uses++
		f.touch("a", time.Unix(int64(uses), 0).UTC())
	}
	var lost *ConcurrentUpdateError
	if _, err := users.RemoveCertBinding(t.Context(), f.id, namedThumbprint("a")); !errors.As(err, &lost) {
		t.Fatalf("err = %v, want *ConcurrentUpdateError", err)
	}
	f.kv.before = nil
	if uses != certBindingMutationAttempts || len(f.bindings()) != 1 {
		t.Fatalf("%d attempts, bindings %v; want %d and the binding kept", uses, f.bindings(), certBindingMutationAttempts)
	}
	f.wantKeys("a", true)
	f.wantSet(1, "a")
	if got, err := users.UserByCertThumbprint(tenant.WithTenantID(t.Context(), "acme"), namedThumbprint("a")); err != nil || got.ID != f.id {
		t.Fatalf("UserByCertThumbprint after a refused removal = %v, %v", got, err)
	}

	f.forget()
	if _, err := users.RemoveCertBinding(t.Context(), f.id, namedThumbprint("a")); err != nil {
		t.Fatalf("RemoveCertBinding: %v", err)
	}
	b := f.onlyBatch()
	wantSameKeys(t, "deletes", b.deletes, f.keysOf("a"))
	wantSameKeys(t, "writes", b.writes, append(f.keysOf("a"), primaryKey(f.id), factorrecord.SetKey(f.id)))
	f.wantKeys("a", false)
	f.wantSet(2)
	if got := f.bindings(); len(got) != 0 {
		t.Fatalf("bindings = %v, want none", got)
	}
	ev, ok := al.findByAction("remove_cert_binding")
	if !ok {
		t.Fatal("no remove_cert_binding audit event")
	}
	if ids, _ := ev.Attributes["removed_factor_ids"].([]string); !slices.Equal(ids, []string{namedFactorID("a")}) {
		t.Fatalf("removed_factor_ids = %v, want the removed factor", ev.Attributes["removed_factor_ids"])
	}
}

func TestUpdateUser_ReplacesBindingsInOneFactorSetWrite(t *testing.T) {
	f := newBindingFixture(t)
	for _, key := range []string{"a", "b", "c"} {
		f.add(key, time.Time{})
	}
	f.wantSet(3, "a", "b", "c")
	keptFactor := string(f.raw(factorrecord.PrimaryKey(namedFactorID("b"))))

	f.forget()
	if _, err := f.users.UpdateUser(t.Context(), &UpdateUserRequest{ID: f.id, CertBindings: namedBindings("b", "d", "e")}); err != nil {
		t.Fatalf("UpdateUser: %v", err)
	}
	b := f.onlyBatch()
	setKey := factorrecord.SetKey(f.id)
	for what, keys := range map[string][]string{"guards": b.guards, "writes": b.writes} {
		n := 0
		for _, key := range keys {
			if key == setKey {
				n++
			}
		}
		if n != 1 {
			t.Fatalf("the batch %s the factor set %d times, want once", what, n)
		}
	}
	wantSameKeys(t, "deletes", b.deletes, append(f.keysOf("a"), f.keysOf("c")...))
	wantSameKeys(t, "writes", b.writes, slices.Concat(f.keysOf("a"), f.keysOf("c"), f.keysOf("d"), f.keysOf("e"), []string{primaryKey(f.id), setKey}))
	f.wantSet(4, "b", "d", "e")
	f.wantKeys("a", false)
	f.wantKeys("c", false)
	f.wantKeys("d", true)
	f.wantKeys("e", true)
	if got := string(f.raw(factorrecord.PrimaryKey(namedFactorID("b")))); got != keptFactor {
		t.Fatal("the kept binding's factor was rewritten")
	}

	g := newBindingFixture(t)
	for _, key := range []string{"a", "b", "c"} {
		g.add(key, time.Time{})
	}
	g.enrollElsewhere("d", g.account("someone"))
	before := g.snapshot()
	if _, err := g.users.UpdateUser(t.Context(), &UpdateUserRequest{ID: g.id, CertBindings: namedBindings("b", "d", "e")}); !errors.Is(err, auth.ErrFactorAlreadyExists) {
		t.Fatalf("err = %v, want ErrFactorAlreadyExists", err)
	}
	g.wantUnchanged(before)
}

func TestAddCertBinding_RenewalRecreatesFactor(t *testing.T) {
	// renewal renews the binding of key a and checks the batch: the record, the
	// factor's primary and the set, and no index entry.
	renewal := func(t *testing.T, f *bindingFixture, notAfter time.Time, version uint64) {
		t.Helper()
		was := f.factor("a")
		f.forget()
		f.add("a", notAfter)
		b := f.onlyBatch()
		wantSameKeys(t, "writes", b.writes, []string{primaryKey(f.id), factorrecord.PrimaryKey(namedFactorID("a")), factorrecord.SetKey(f.id)})
		if len(b.deletes) != 0 {
			t.Fatalf("a renewal deleted %q", b.deletes)
		}
		f.wantSet(version, "a")
		got := f.factor("a")
		if got.ID != was.ID || !got.RegisteredAt.Equal(was.RegisteredAt) || got.IsExpired(time.Now()) {
			t.Fatalf("factor = %+v, want %+v with a new expiry", got, was)
		}
		if (got.ExpiresAt == nil) != notAfter.IsZero() || (got.ExpiresAt != nil && !got.ExpiresAt.Equal(notAfter)) {
			t.Fatalf("ExpiresAt = %v, want %v", got.ExpiresAt, notAfter)
		}
		if held := f.bindings(); len(held) != 1 || !held[0].NotAfter.Equal(notAfter) {
			t.Fatalf("bindings = %v, want one entry expiring at %v", held, notAfter)
		}
	}
	hour := time.Unix(time.Now().Add(time.Hour).Unix(), 0).UTC()

	t.Run("before it expires", func(t *testing.T) {
		f := newBindingFixture(t)
		f.add("a", hour)
		renewal(t, f, hour.Add(time.Hour), 2)
		renewal(t, f, time.Time{}, 3)
	})

	t.Run("after it expired", func(t *testing.T) {
		f := newBindingFixture(t)
		expiry := soon()
		f.add("a", expiry)
		waitUntilExpired(expiry)
		if !f.factor("a").IsExpired(time.Now()) {
			t.Fatal("the factor has not expired")
		}
		renewal(t, f, hour, 2)
	})

	t.Run("same expiry, another kind", func(t *testing.T) {
		f := newBindingFixture(t)
		f.add("a", hour)
		f.forget()
		if _, err := f.users.UpdateUser(t.Context(), &UpdateUserRequest{ID: f.id, CertBindings: []CertBinding{
			{Thumbprint: namedThumbprint("a"), Kind: CertBindingSPKIThumbprint + 1, NotAfter: hour},
		}}); err != nil {
			t.Fatalf("UpdateUser: %v", err)
		}
		b := f.onlyBatch()
		wantSameKeys(t, "writes", b.writes, []string{primaryKey(f.id)})
		wantSameKeys(t, "guards", b.guards, []string{primaryKey(f.id), factorrecord.PrimaryKey(namedFactorID("a")), factorrecord.SetKey(f.id)})
		f.wantSet(1, "a")
	})

	t.Run("after a binding write withdrew it", func(t *testing.T) {
		f := newBindingFixture(t)
		expiry := soon()
		f.add("a", expiry)
		waitUntilExpired(expiry)
		f.add("b", time.Time{})
		f.wantKeys("a", false)
		f.wantSet(2, "b")

		f.forget()
		f.add("a", hour)
		wantSameKeys(t, "writes", f.onlyBatch().writes, append(f.keysOf("a"), primaryKey(f.id), factorrecord.SetKey(f.id)))
		f.wantSet(3, "a", "b")
		if got := f.factor("a"); got.ExpiresAt == nil || !got.ExpiresAt.Equal(hour) {
			t.Fatalf("ExpiresAt = %v, want %v", got.ExpiresAt, hour)
		}
	})
}

func TestAddCertBinding_WithdrawsExpiredBindingFactor(t *testing.T) {
	f := newBindingFixture(t)
	expiry := soon()
	f.add("lapsing", expiry)
	f.add("kept", time.Time{})
	waitUntilExpired(expiry)
	f.wantKeys("lapsing", true)

	f.forget()
	f.add("new", time.Time{})
	b := f.onlyBatch()
	wantSameKeys(t, "deletes", b.deletes, f.keysOf("lapsing"))
	wantSameKeys(t, "writes", b.writes, slices.Concat(f.keysOf("lapsing"), f.keysOf("new"), []string{primaryKey(f.id), factorrecord.SetKey(f.id)}))
	f.wantKeys("lapsing", false)
	f.wantSet(3, "kept", "new")
	if got := f.bindings(); len(got) != 3 {
		t.Fatalf("bindings = %v, want all three", got)
	}
}

// Two entries for one key name one factor, which lasts as long as the longer
// entry admits the key; an entry in another encoding names none.
func TestUpdateUser_DuplicateBindingsNameOneFactor(t *testing.T) {
	hour := time.Unix(time.Now().Add(time.Hour).Unix(), 0).UTC()
	entry := func(at time.Time) CertBinding {
		return CertBinding{Thumbprint: namedThumbprint("a"), Kind: CertBindingSPKIThumbprint, NotAfter: at}
	}
	for name, tc := range map[string]struct {
		entries []CertBinding
		want    time.Time
	}{
		"the later expiry wins":  {[]CertBinding{entry(hour), entry(hour.Add(time.Hour)), entry(hour)}, hour.Add(time.Hour)},
		"no expiry wins":         {[]CertBinding{entry(hour), entry(time.Time{}), entry(hour)}, time.Time{}},
		"a malformed one is out": {[]CertBinding{entry(hour), {Thumbprint: "legacy", Kind: CertBindingSPKIThumbprint}}, hour},
	} {
		t.Run(name, func(t *testing.T) {
			f := newBindingFixture(t)
			if _, err := f.users.UpdateUser(t.Context(), &UpdateUserRequest{ID: f.id, CertBindings: tc.entries}); err != nil {
				t.Fatalf("UpdateUser: %v", err)
			}
			f.wantSet(1, "a")
			got := f.factor("a").ExpiresAt
			if (got == nil) != tc.want.IsZero() || (got != nil && !got.Equal(tc.want)) {
				t.Fatalf("ExpiresAt = %v, want %v", got, tc.want)
			}
		})
	}
}

// atomicOnlyStore hides the guarded batch of a store and keeps its
// conditional single-key writes.
type atomicOnlyStore struct {
	kvstore.AtomicKVStore
}
