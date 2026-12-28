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
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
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

// putPrimary writes f's primary record only: the reservation an enrollment
// whose factor-set commit never happened leaves behind.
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

// addUnindexed enrolls f and then drops its user index entry: a committed
// factor the index does not name.
func addUnindexed(t *testing.T, ctx context.Context, svc UserAuthFactorServicer, kv kvstore.KVStore, f *auth.AuthFactor) {
	t.Helper()
	if err := svc.Add(ctx, f.UserID, f); err != nil {
		t.Fatalf("Add(%s): %v", f.ID, err)
	}
	if err := kv.Delete(context.Background(), userIndexKey(f.UserID, f.ID)); err != nil {
		t.Fatalf("Delete index entry of %s: %v", f.ID, err)
	}
}

// editFactorSet applies edit to the stored factor set of userID.
func editFactorSet(t *testing.T, kv AuthFactorKV, userID uint64, edit func(*factorSet)) {
	t.Helper()
	ctx := context.Background()
	raw, err := kv.Get(ctx, factorSetKey(userID))
	if err != nil {
		t.Fatalf("Get factor set: %v", err)
	}
	var set factorSet
	if err := json.Unmarshal(raw, &set); err != nil {
		t.Fatalf("decode factor set: %v", err)
	}
	edit(&set)
	raw, err = json.Marshal(&set)
	if err != nil {
		t.Fatalf("encode factor set: %v", err)
	}
	if err := kv.Put(ctx, factorSetKey(userID), raw); err != nil {
		t.Fatalf("Put factor set: %v", err)
	}
}

// assertUndecided requires err to be the *FactorMembershipUndecidedError that
// names userID and factorID, and got to be nil.
func assertUndecided(t *testing.T, got []*auth.AuthFactor, err error, userID uint64, factorID string) {
	t.Helper()
	undecided, ok := errors.AsType[*FactorMembershipUndecidedError](err)
	if !ok {
		t.Fatalf("ListStrict = %v, %v; want *FactorMembershipUndecidedError", strictIDs(got), err)
	}
	if !errors.Is(err, ErrFactorMembershipUndecided) {
		t.Fatalf("err %v does not unwrap to ErrFactorMembershipUndecided", err)
	}
	if undecided.UserID != userID || undecided.FactorID != factorID || undecided.Attempts != listStrictAttempts {
		t.Fatalf("undecided error = %+v, want user %d, factor %q after %d attempts", undecided, userID, factorID, listStrictAttempts)
	}
	if got != nil {
		t.Fatalf("ListStrict returned %v alongside its error", strictIDs(got))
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
	kv := kvstore.NewMemoryKVStore()
	svc := newFactorSetService(t, kv)
	ctx := context.Background()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := svc.Add(ctx, 7, registeredAt(fido2Factor("indexed", 7, []byte("k1")), base, 0)); err != nil {
		t.Fatalf("Add: %v", err)
	}
	addUnindexed(t, ctx, svc, kv, registeredAt(fido2Factor("orphan", 7, []byte("k2")), base, 1))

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
	kv := kvstore.NewMemoryKVStore()
	svc := newFactorSetService(t, kv)
	ctx := context.Background()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := svc.Add(ctx, 7, registeredAt(fido2Factor("mine", 7, []byte("k1")), base, 0)); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := svc.Add(ctx, 8, registeredAt(fido2Factor("theirs", 8, []byte("k2")), base, 1)); err != nil {
		t.Fatalf("Add: %v", err)
	}
	addUnindexed(t, ctx, svc, kv, registeredAt(fido2Factor("mine-orphan", 7, []byte("k3")), base, 2))
	addUnindexed(t, ctx, svc, kv, registeredAt(fido2Factor("theirs-orphan", 8, []byte("k4")), base, 3))
	// Another user's unfinished enrollment does not concern user 7.
	putPrimary(t, kv, registeredAt(fido2Factor("theirs-reserved", 8, []byte("k5")), base, 4))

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

// TestRoutedListStrict_PerTenantAndSealedFails: through the tenant router a
// user's factors are listed from the user's own tenant only, and a user owned
// by a sealed tenant fails the call with tenant.ErrTenantSealed.
func TestRoutedListStrict_PerTenantAndSealedFails(t *testing.T) {
	h := newFactorTenantHarness(t, "acme", "globex")
	sealed := sealedTenant(t, h, "sealedco")
	owners := ownersFor(t, h)
	claimUser(t, owners, 1, "acme")
	claimUser(t, owners, 2, "globex")
	legacyClaimUser(t, h, 900, sealed)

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
	addUnindexed(t, ctxFor("acme"), h.svc, acmeKV, registeredAt(mtlsFactor("acme-orphan", 1, []byte("c3")), base, 2))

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

// TestListStrict_UncommittedEnrollmentFails: an enrollment that reserved its
// primary record and whose factor-set commit failed is neither listed nor
// skipped; the call fails and names it, while List still answers.
func TestListStrict_UncommittedEnrollmentFails(t *testing.T) {
	svc, store := newSetWriteFailingService(t)
	ctx := context.Background()
	if err := svc.Add(ctx, 7, mtlsFactor("reserved", 7, []byte("k2"))); !errors.Is(err, store.err) {
		t.Fatalf("Add = %v, want the failed factor-set write", err)
	}
	if _, err := store.Get(ctx, primaryKey("reserved")); err != nil {
		t.Fatalf("the failed enrollment left no primary record: %v", err)
	}

	got, err := strictListerFor(t, svc).ListStrict(ctx, 7)
	assertUndecided(t, got, err, 7, "reserved")

	if _, err := svc.List(ctx, 7); err != nil {
		t.Fatalf("List: %v", err)
	}
}

// TestListStrict_FirstEnrollmentUncommittedFails: a user with no factor set
// record has no factor, and with a reserved primary beside that is undecided.
func TestListStrict_FirstEnrollmentUncommittedFails(t *testing.T) {
	kv := kvstore.NewMemoryKVStore()
	lister := strictListerFor(t, newFactorSetService(t, kv))
	if got, err := lister.ListStrict(context.Background(), 7); err != nil || len(got) != 0 {
		t.Fatalf("ListStrict = %v, %v; want no factor and no error", strictIDs(got), err)
	}
	putPrimary(t, kv, fido2Factor("reserved", 7, []byte("k1")))

	got, err := lister.ListStrict(context.Background(), 7)
	assertUndecided(t, got, err, 7, "reserved")
}

// setReadHookKV runs onRead before every read of a factor set record, with the
// number of that read, counted from 1. A nil onRead is no hook.
type setReadHookKV struct {
	*kvstore.MemoryKVStore
	onRead func(n int)
	n      int
}

func (h *setReadHookKV) Get(ctx context.Context, key string) ([]byte, error) {
	if h.onRead != nil && strings.HasPrefix(key, userFactorSetPrefix) {
		h.n++
		h.onRead(h.n)
	}
	return h.MemoryKVStore.Get(ctx, key)
}

// TestListStrict_EnrollmentCommittingDuringTheReadIsListed: an enrollment that
// is undecided on the first read and commits before the second is listed.
func TestListStrict_EnrollmentCommittingDuringTheReadIsListed(t *testing.T) {
	kv := &setReadHookKV{MemoryKVStore: kvstore.NewMemoryKVStore()}
	svc := newFactorSetService(t, kv)
	ctx := context.Background()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i, id := range []string{"f1", "f2"} {
		if err := svc.Add(ctx, 7, registeredAt(fido2Factor(id, 7, []byte("k-"+id)), base, i)); err != nil {
			t.Fatalf("Add(%s): %v", id, err)
		}
	}
	committed, err := kv.MemoryKVStore.Get(ctx, factorSetKey(7))
	if err != nil {
		t.Fatalf("Get factor set: %v", err)
	}
	// Back to the state between f2's reservation and its commit.
	editFactorSet(t, kv.MemoryKVStore, 7, func(set *factorSet) { delete(set.Active, "f2"); set.Version-- })
	// Each attempt reads the set twice, so the third read opens the second.
	kv.onRead = func(n int) {
		if n == 3 {
			if err := kv.MemoryKVStore.Put(ctx, factorSetKey(7), committed); err != nil {
				t.Errorf("commit f2: %v", err)
			}
		}
	}

	got, err := strictListerFor(t, svc).ListStrict(ctx, 7)
	if err != nil {
		t.Fatalf("ListStrict: %v", err)
	}
	assertIDs(t, got, "f1", "f2")
	if kv.n != 4 {
		t.Fatalf("factor set reads = %d, want 4 (two attempts)", kv.n)
	}
}

// TestListStrict_ChangingSetRecordFails: a factor set record that moves between
// the two reads of every attempt fails the call with *FactorListChangingError,
// though the ids of the primary records never change.
func TestListStrict_ChangingSetRecordFails(t *testing.T) {
	kv := &setReadHookKV{MemoryKVStore: kvstore.NewMemoryKVStore()}
	svc := newFactorSetService(t, kv)
	ctx := context.Background()
	if err := svc.Add(ctx, 7, fido2Factor("f1", 7, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	kv.onRead = func(int) {
		editFactorSet(t, kv.MemoryKVStore, 7, func(set *factorSet) { set.Version++ })
	}

	got, err := strictListerFor(t, svc).ListStrict(ctx, 7)
	changing, ok := errors.AsType[*FactorListChangingError](err)
	if !ok {
		t.Fatalf("ListStrict = %v, %v; want *FactorListChangingError", strictIDs(got), err)
	}
	if changing.UserID != 7 || changing.Attempts != listStrictAttempts || kv.n != 2*listStrictAttempts {
		t.Fatalf("changing error = %+v after %d set reads, want user 7 after %d attempts", changing, kv.n, listStrictAttempts)
	}
	if got != nil {
		t.Fatalf("ListStrict returned %v alongside its error", strictIDs(got))
	}
}

// TestListStrict_NamedFactorWithoutRecordFails: a factor the set names whose
// primary record is gone is a factor the listing would miss, so the call fails.
func TestListStrict_NamedFactorWithoutRecordFails(t *testing.T) {
	kv := kvstore.NewMemoryKVStore()
	svc := newFactorSetService(t, kv)
	ctx := context.Background()
	for _, id := range []string{"f1", "f2"} {
		if err := svc.Add(ctx, 7, fido2Factor(id, 7, []byte("k-"+id))); err != nil {
			t.Fatalf("Add(%s): %v", id, err)
		}
	}
	if err := kv.Delete(ctx, primaryKey("f2")); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	got, err := strictListerFor(t, svc).ListStrict(ctx, 7)
	assertUndecided(t, got, err, 7, "f2")
}

// TestListStrict_FactorSetRecordFaultsFail: a factor set record that cannot be
// read or decoded fails the call; membership is never decided without it.
func TestListStrict_FactorSetRecordFaultsFail(t *testing.T) {
	newService := func(t *testing.T) (StrictUserAuthFactorLister, *faultingSetKV) {
		t.Helper()
		kv := &faultingSetKV{MemoryKVStore: kvstore.NewMemoryKVStore()}
		svc := newFactorSetService(t, kv)
		if err := svc.Add(context.Background(), 7, fido2Factor("f1", 7, []byte("k1"))); err != nil {
			t.Fatalf("Add: %v", err)
		}
		return strictListerFor(t, svc), kv
	}

	t.Run("unreadable", func(t *testing.T) {
		lister, kv := newService(t)
		kv.fault = errors.New("transient read failure")
		got, err := lister.ListStrict(context.Background(), 7)
		if !errors.Is(err, kv.fault) || got != nil {
			t.Fatalf("ListStrict = %v, %v; want the read failure alone", strictIDs(got), err)
		}
	})
	t.Run("unreadable on the second read", func(t *testing.T) {
		lister, kv := newService(t)
		kv.fault, kv.passes = errors.New("transient read failure"), 1
		got, err := lister.ListStrict(context.Background(), 7)
		if !errors.Is(err, kv.fault) || got != nil {
			t.Fatalf("ListStrict = %v, %v; want the read failure alone", strictIDs(got), err)
		}
	})
	t.Run("undecodable", func(t *testing.T) {
		lister, kv := newService(t)
		if err := kv.Put(context.Background(), factorSetKey(7), []byte("{not json")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		got, err := lister.ListStrict(context.Background(), 7)
		decodeErr, ok := errors.AsType[*FactorSetDecodeError](err)
		if !ok || got != nil {
			t.Fatalf("ListStrict = %v, %v; want *FactorSetDecodeError alone", strictIDs(got), err)
		}
		if decodeErr.Key != factorSetKey(7) {
			t.Fatalf("decode error key = %q, want %q", decodeErr.Key, factorSetKey(7))
		}
	})
}

// faultingSetKV fails every read of a factor set record with fault, once set
// and after passes more reads have succeeded.
type faultingSetKV struct {
	*kvstore.MemoryKVStore
	fault  error
	passes int
}

func (f *faultingSetKV) Get(ctx context.Context, key string) ([]byte, error) {
	if f.fault != nil && strings.HasPrefix(key, userFactorSetPrefix) {
		if f.passes == 0 {
			return nil, f.fault
		}
		f.passes--
	}
	return f.MemoryKVStore.Get(ctx, key)
}

// TestRoutedListStrict_UnreachableOwnerRefused: a caller whose tenant may not
// reach the tenant that owns the user is refused; an empty list would say the
// user has no factor.
func TestRoutedListStrict_UnreachableOwnerRefused(t *testing.T) {
	h := newFactorTenantHarness(t, "acme", "globex")
	claimUser(t, ownersFor(t, h), 1, "acme")
	if err := h.svc.Add(ctxFor("acme"), 1, mtlsFactor("acme-1", 1, []byte("c1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}

	got, err := strictListerFor(t, h.svc).ListStrict(ctxFor("globex"), 1)
	if _, ok := errors.AsType[*tenant.CrossTenantDeniedError](err); !ok {
		t.Fatalf("ListStrict = %v, %v; want *tenant.CrossTenantDeniedError", strictIDs(got), err)
	}
	if got != nil {
		t.Fatalf("ListStrict returned %v alongside its error", strictIDs(got))
	}
}

// TestRoutedListStrict_UncommittedEnrollmentFails: the router hands on the
// owning tenant's refusal to decide a factor's membership.
func TestRoutedListStrict_UncommittedEnrollmentFails(t *testing.T) {
	h := newFactorTenantHarness(t, "acme")
	claimUser(t, ownersFor(t, h), 1, "acme")
	if err := h.svc.Add(ctxFor("acme"), 1, mtlsFactor("acme-1", 1, []byte("c1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	acmeKV, err := h.res.Resolve(context.Background(), "acme")
	if err != nil {
		t.Fatalf("Resolve acme: %v", err)
	}
	putPrimary(t, acmeKV, mtlsFactor("acme-reserved", 1, []byte("c2")))

	got, err := strictListerFor(t, h.svc).ListStrict(ctxFor("acme"), 1)
	assertUndecided(t, got, err, 1, "acme-reserved")
}
