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

package service

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

var (
	_ StrictUserAuthFactorLister = (*userAuthFactorService)(nil)
	_ StrictUserAuthFactorLister = (*routingUserAuthFactorService)(nil)
)

// strictListerFor asserts svc to StrictUserAuthFactorLister.
func strictListerFor(t *testing.T, svc UserAuthFactorServicer) StrictUserAuthFactorLister {
	t.Helper()
	lister, ok := svc.(StrictUserAuthFactorLister)
	if !ok {
		t.Fatalf("%T does not implement StrictUserAuthFactorLister", svc)
	}
	return lister
}

// putPrimary writes f's primary record only, with no user index entry: the
// state an enrollment whose index write failed leaves behind.
func putPrimary(t *testing.T, kv AuthFactorKV, f *auth.AuthFactor) {
	t.Helper()
	data, err := json.Marshal(f)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := kv.Put(context.Background(), primaryKey(f.ID), data); err != nil {
		t.Fatalf("Put primary: %v", err)
	}
}

// strictIDs returns the ids of factors in order.
func strictIDs(factors []*auth.AuthFactor) []string {
	ids := make([]string, 0, len(factors))
	for _, f := range factors {
		ids = append(ids, f.ID)
	}
	return ids
}

// assertIDs requires got to be exactly want, in order.
func assertIDs(t *testing.T, got []*auth.AuthFactor, want ...string) {
	t.Helper()
	ids := strictIDs(got)
	if len(ids) != len(want) {
		t.Fatalf("ids = %v, want %v", ids, want)
	}
	for i := range want {
		if ids[i] != want[i] {
			t.Fatalf("ids = %v, want %v", ids, want)
		}
	}
}

// registeredAt returns f with RegisteredAt set to base+offset minutes.
func registeredAt(f *auth.AuthFactor, base time.Time, offset int) *auth.AuthFactor {
	f.RegisteredAt = base.Add(time.Duration(offset) * time.Minute)
	return f
}

// TestListStrict_ActiveAndRevokedInOrder: active and revoked factors are both
// listed, ordered by registration, not by id or index key.
func TestListStrict_ActiveAndRevokedInOrder(t *testing.T) {
	kv := kvstore.NewMemoryKVStore()
	svc := newFactorSetService(t, kv)
	ctx := context.Background()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	// Ids sort opposite to registration order.
	for i, id := range []string{"f-c", "f-b", "f-a"} {
		if err := svc.Add(ctx, 7, registeredAt(mtlsFactor(id, 7, []byte("k-"+id)), base, i)); err != nil {
			t.Fatalf("Add(%s): %v", id, err)
		}
	}
	if err := svc.Remove(ctx, "f-b", false); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	got, err := strictListerFor(t, svc).ListStrict(ctx, 7)
	if err != nil {
		t.Fatalf("ListStrict: %v", err)
	}
	assertIDs(t, got, "f-c", "f-b", "f-a")
	if !got[0].IsActive() || got[1].IsActive() || !got[2].IsActive() {
		t.Fatalf("active flags = %v %v %v, want true false true", got[0].IsActive(), got[1].IsActive(), got[2].IsActive())
	}
}

// TestListStrict_IncludesFactorMissingFromTheIndex: a primary record no user
// index entry names is still the user's factor and is listed.
func TestListStrict_IncludesFactorMissingFromTheIndex(t *testing.T) {
	svc, kv := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := svc.Add(ctx, 7, registeredAt(fido2Factor("indexed", 7, []byte("k1")), base, 0)); err != nil {
		t.Fatalf("Add: %v", err)
	}
	putPrimary(t, kv, registeredAt(fido2Factor("orphan", 7, []byte("k2")), base, 1))

	got, err := strictListerFor(t, svc).ListStrict(ctx, 7)
	if err != nil {
		t.Fatalf("ListStrict: %v", err)
	}
	assertIDs(t, got, "indexed", "orphan")
}

// TestListStrict_UnreadableRecordFails: a primary record whose read fails
// fails the call; it is never skipped.
func TestListStrict_UnreadableRecordFails(t *testing.T) {
	kv := &failingGetKV{afMockKV: newAFMockKV(), failKeys: map[string]error{}}
	svc := newFactorSetService(t, kv)
	ctx := context.Background()
	for _, id := range []string{"f1", "f2"} {
		if err := svc.Add(ctx, 7, fido2Factor(id, 7, []byte("k-"+id))); err != nil {
			t.Fatalf("Add(%s): %v", id, err)
		}
	}
	readFault := errors.New("transient read failure")
	kv.failKeys[primaryKey("f2")] = readFault

	got, err := strictListerFor(t, svc).ListStrict(ctx, 7)
	if !errors.Is(err, readFault) {
		t.Fatalf("ListStrict = %v, %v; want the read failure", factorIDs(got), err)
	}
	if got != nil {
		t.Fatalf("ListStrict returned %v alongside its error", factorIDs(got))
	}
}

// TestListStrict_UndecodableRecordFails: a primary record that cannot be
// decoded fails the call with *FactorSetDecodeError naming it.
func TestListStrict_UndecodableRecordFails(t *testing.T) {
	kv := kvstore.NewMemoryKVStore()
	svc := newFactorSetService(t, kv)
	ctx := context.Background()
	if err := svc.Add(ctx, 7, fido2Factor("good", 7, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := kv.Put(ctx, primaryKey("bad"), []byte("{not json")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := kv.Put(ctx, userIndexKey(7, "bad"), []byte("bad")); err != nil {
		t.Fatalf("Put index: %v", err)
	}

	got, err := strictListerFor(t, svc).ListStrict(ctx, 7)
	decodeErr, ok := errors.AsType[*FactorSetDecodeError](err)
	if !ok {
		t.Fatalf("ListStrict = %v, %v; want *FactorSetDecodeError", factorIDs(got), err)
	}
	if decodeErr.Key != primaryKey("bad") {
		t.Fatalf("decode error key = %q, want %q", decodeErr.Key, primaryKey("bad"))
	}
}

// TestListStrict_OtherUsersFactorsLeftOut: only the user's own factors are
// listed, indexed or not; another user's are left out, indexed or not.
func TestListStrict_OtherUsersFactorsLeftOut(t *testing.T) {
	svc, kv := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := svc.Add(ctx, 7, registeredAt(fido2Factor("mine", 7, []byte("k1")), base, 0)); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := svc.Add(ctx, 8, registeredAt(fido2Factor("theirs", 8, []byte("k2")), base, 1)); err != nil {
		t.Fatalf("Add: %v", err)
	}
	putPrimary(t, kv, registeredAt(fido2Factor("mine-orphan", 7, []byte("k3")), base, 2))
	putPrimary(t, kv, registeredAt(fido2Factor("theirs-orphan", 8, []byte("k4")), base, 3))

	got, err := strictListerFor(t, svc).ListStrict(ctx, 7)
	if err != nil {
		t.Fatalf("ListStrict: %v", err)
	}
	assertIDs(t, got, "mine", "mine-orphan")
	for _, f := range got {
		if f.UserID != 7 {
			t.Fatalf("listed %q of user %d", f.ID, f.UserID)
		}
	}
}

// churningKV adds a new primary record for user 7 on every List of the
// primary prefix: a factor set another writer keeps changing.
type churningKV struct {
	*kvstore.MemoryKVStore
	n int
}

func (c *churningKV) List(ctx context.Context, prefix string) ([]string, error) {
	if prefix == userFactorPrimaryPrefix {
		c.n++
		data, err := json.Marshal(fido2Factor("churn-"+strconv.Itoa(c.n), 7, []byte("churn")))
		if err != nil {
			return nil, err
		}
		if err := c.MemoryKVStore.Put(ctx, primaryKey("churn-"+strconv.Itoa(c.n)), data); err != nil {
			return nil, err
		}
	}
	return c.MemoryKVStore.List(ctx, prefix)
}

// TestListStrict_ChangingSetFailsWithTypedError: a factor set that changes
// between every read of its records and the re-read of its ids fails the call
// with *FactorListChangingError after the bounded retries.
func TestListStrict_ChangingSetFailsWithTypedError(t *testing.T) {
	kv := &churningKV{MemoryKVStore: kvstore.NewMemoryKVStore()}
	svc := newFactorSetService(t, kv)
	ctx := context.Background()
	if err := svc.Add(ctx, 7, fido2Factor("f1", 7, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}

	got, err := strictListerFor(t, svc).ListStrict(ctx, 7)
	changing, ok := errors.AsType[*FactorListChangingError](err)
	if !ok {
		t.Fatalf("ListStrict = %v, %v; want *FactorListChangingError", factorIDs(got), err)
	}
	if !errors.Is(err, ErrFactorListChanging) {
		t.Fatalf("err %v does not unwrap to ErrFactorListChanging", err)
	}
	if changing.UserID != 7 || changing.Attempts != listStrictAttempts {
		t.Fatalf("changing error = %+v, want user 7 after %d attempts", changing, listStrictAttempts)
	}
}

// sealedTenant provisions a dedicated-isolation tenant whose store the harness
// resolver cannot reach, and returns its id.
func sealedTenant(t *testing.T, h *factorTenantHarness, id string) string {
	t.Helper()
	if _, err := h.tenants.CreateTenant(context.Background(), id, id, tenant.IsolationVolume, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(%s): %v", id, err)
	}
	if _, err := h.res.Resolve(context.Background(), id); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("the harness resolver reaches %s (%v); the test would not exercise a sealed tenant", id, err)
	}
	return id
}

// TestRoutedListStrict_PerTenantAndSealedFails: through the tenant router a
// user's factors are listed from the user's own tenant only, and a user owned
// by a sealed tenant fails the call with tenant.ErrTenantSealed.
func TestRoutedListStrict_PerTenantAndSealedFails(t *testing.T) {
	h := newFactorTenantHarness(t, "acme", "globex")
	sealed := sealedTenant(t, h, "sealedco")

	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := h.svc.Add(ctxFor("acme"), 1, registeredAt(mtlsFactor("acme-1", 1, []byte("c1")), base, 0)); err != nil {
		t.Fatalf("Add acme: %v", err)
	}
	if err := h.svc.Add(ctxFor("globex"), 2, registeredAt(mtlsFactor("globex-1", 2, []byte("c2")), base, 1)); err != nil {
		t.Fatalf("Add globex: %v", err)
	}
	// A factor of user 1 whose index entry is missing, in acme's namespace.
	acmeKV, err := h.res.Resolve(context.Background(), "acme")
	if err != nil {
		t.Fatalf("Resolve acme: %v", err)
	}
	putPrimary(t, acmeKV, registeredAt(mtlsFactor("acme-orphan", 1, []byte("c3")), base, 2))

	lister := strictListerFor(t, h.svc)
	got, err := lister.ListStrict(ctxFor("acme"), 1)
	if err != nil {
		t.Fatalf("ListStrict acme: %v", err)
	}
	assertIDs(t, got, "acme-1", "acme-orphan")

	got, err = lister.ListStrict(ctxFor("globex"), 2)
	if err != nil {
		t.Fatalf("ListStrict globex: %v", err)
	}
	assertIDs(t, got, "globex-1")

	got, err = lister.ListStrict(ctxFor(sealed), 900)
	if !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("ListStrict sealed = %v, %v; want tenant.ErrTenantSealed", factorIDs(got), err)
	}
	if got != nil {
		t.Fatalf("ListStrict sealed returned %v alongside its error", factorIDs(got))
	}
}
