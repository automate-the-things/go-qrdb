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
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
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
	if undecided.UserID != userID || undecided.FactorID != factorID {
		t.Fatalf("undecided error = %+v, want user %d, factor %q", undecided, userID, factorID)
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

// listHookKV runs onList after every listing of the primary records, with the
// number of that listing, counted from 1: what it changes happens between the
// listing of the keys and the reads of the records.
type listHookKV struct {
	*kvstoretest.GuardedMemoryStore
	onList func(n int)
	n      int
}

func (h *listHookKV) List(ctx context.Context, prefix string) ([]string, error) {
	keys, err := h.GuardedMemoryStore.List(ctx, prefix)
	if h.onList != nil && prefix == userFactorPrimaryPrefix {
		h.n++
		h.onList(h.n)
	}
	return keys, err
}

// TestListStrict_ChangeBetweenListAndGetIsSeen: another writer enrolls a factor
// and deletes the user's only other one between the listing of the primary keys
// and the reads, so every listed key reads as absent. The user has a factor
// throughout, and the call never answers that it has none.
func TestListStrict_ChangeBetweenListAndGetIsSeen(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		changes int // the first listings the other writer follows
		want    string
	}{
		{"in one pass", 1, "f1"},
		{"in both passes", 2, "f2"},
		{"in every pass", listStrictAttempts, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kv := &listHookKV{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
			svc := newFactorSetService(t, kv)
			other := newFactorSetService(t, kv.GuardedMemoryStore)
			if err := svc.Add(ctx, 7, fido2Factor("f0", 7, []byte("k0"))); err != nil {
				t.Fatalf("Add: %v", err)
			}
			kv.onList = func(n int) {
				if n > tc.changes {
					return
				}
				id := "f" + strconv.Itoa(n)
				if err := other.Add(ctx, 7, fido2Factor(id, 7, []byte("k-"+id))); err != nil {
					t.Errorf("Add(%s): %v", id, err)
				}
				if err := other.Delete(ctx, "f"+strconv.Itoa(n-1), false); err != nil {
					t.Errorf("Delete(f%d): %v", n-1, err)
				}
			}

			got, err := strictListerFor(t, svc).ListStrict(ctx, 7)
			if tc.want != "" {
				if err != nil {
					t.Fatalf("ListStrict: %v", err)
				}
				assertIDs(t, got, tc.want)
				return
			}
			if _, ok := errors.AsType[*FactorListChangingError](err); !ok || got != nil {
				t.Fatalf("ListStrict = %v, %v; want *FactorListChangingError alone", strictIDs(got), err)
			}
		})
	}
}

// TestListStrict_EmptyRecordFails: a record that is present and empty is not an
// absent one. It names nobody, so it may be the user's, and fails the call.
func TestListStrict_EmptyRecordFails(t *testing.T) {
	for name, key := range map[string]string{
		"primary record":    primaryKey("empty"),
		"factor set record": factorSetKey(7),
	} {
		t.Run(name, func(t *testing.T) {
			kv := kvstore.NewMemoryKVStore()
			if err := kv.Put(context.Background(), key, []byte{}); err != nil {
				t.Fatalf("Put: %v", err)
			}
			got, err := strictListerFor(t, newFactorSetService(t, kv)).ListStrict(context.Background(), 7)
			decodeErr, ok := errors.AsType[*FactorSetDecodeError](err)
			if !ok || got != nil {
				t.Fatalf("ListStrict = %v, %v; want *FactorSetDecodeError alone", strictIDs(got), err)
			}
			if decodeErr.Key != key {
				t.Fatalf("decode error key = %q, want %q", decodeErr.Key, key)
			}
		})
	}
}

// TestListStrict_StoreWithoutGuardedWriteFails: a store that cannot perform a
// guarded write keeps no factor set record, so the call is refused whether or
// not the user has a factor there.
func TestListStrict_StoreWithoutGuardedWriteFails(t *testing.T) {
	svc := newFactorSetService(t, plainFactorKV{AuthFactorKV: kvstore.NewMemoryKVStore()})
	ctx := context.Background()
	if err := svc.Add(ctx, 7, fido2Factor("f1", 7, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	for _, userID := range []uint64{7, 8} {
		got, err := strictListerFor(t, svc).ListStrict(ctx, userID)
		if !errors.Is(err, ErrUserAuthFactorAtomicStoreRequired) || got != nil {
			t.Fatalf("ListStrict(%d) = %v, %v; want ErrUserAuthFactorAtomicStoreRequired alone", userID, strictIDs(got), err)
		}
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

// commitHookKV runs onCommit once, before the first batch that writes a factor
// set record: an enrollment has its primary record then and is not committed.
type commitHookKV struct {
	*kvstoretest.GuardedMemoryStore
	onCommit func()
}

func (h *commitHookKV) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if hook := h.onCommit; hook != nil && slices.ContainsFunc(writes, func(w kvstore.KV) bool {
		return strings.HasPrefix(w.Key, userFactorSetPrefix)
	}) {
		h.onCommit = nil
		hook()
	}
	return h.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

// TestListStrict_UncommittedReservationFails: a primary record whose enrollment
// has not committed is neither listed nor skipped; the call fails and names it.
// The factor is listed once the enrollment commits and absent once it is
// refused.
func TestListStrict_UncommittedReservationFails(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	t.Run("then committed", func(t *testing.T) {
		kv := &commitHookKV{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
		lister := strictListerFor(t, newFactorSetService(t, kv.GuardedMemoryStore))
		if got, err := lister.ListStrict(ctx, 7); err != nil || len(got) != 0 {
			t.Fatalf("ListStrict = %v, %v; want no factor and no error", strictIDs(got), err)
		}
		reserved := false
		kv.onCommit = func() {
			reserved = true
			got, err := lister.ListStrict(ctx, 7)
			assertUndecided(t, got, err, 7, "f1")
		}
		if err := newFactorSetService(t, kv).Add(ctx, 7, mtlsFactor("f1", 7, []byte("k1"))); err != nil {
			t.Fatalf("Add: %v", err)
		}
		if !reserved {
			t.Fatal("the enrollment committed without a guarded batch; nothing was listed between its two writes")
		}
		got, err := lister.ListStrict(ctx, 7)
		if err != nil {
			t.Fatalf("ListStrict: %v", err)
		}
		assertIDs(t, got, "f1")
	})

	t.Run("then refused", func(t *testing.T) {
		kv := &commitHookKV{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
		other := newFactorSetService(t, kv.GuardedMemoryStore)
		lister := strictListerFor(t, other)
		kv.onCommit = func() {
			got, err := lister.ListStrict(ctx, 7)
			assertUndecided(t, got, err, 7, "loser")
			if err := other.Add(ctx, 7, registeredAt(mtlsFactor("winner", 7, []byte("k1")), base, 0)); err != nil {
				t.Errorf("Add(winner): %v", err)
			}
		}
		_, err := newFactorSetService(t, kv).AddConditional(ctx, 7, registeredAt(mtlsFactor("loser", 7, []byte("k2")), base, 1), noActive)
		if !errors.Is(err, auth.ErrFactorConditionFailed) {
			t.Fatalf("AddConditional = %v, want auth.ErrFactorConditionFailed", err)
		}
		got, err := lister.ListStrict(ctx, 7)
		if err != nil {
			t.Fatalf("ListStrict: %v", err)
		}
		assertIDs(t, got, "winner")
	})

	t.Run("commit failed", func(t *testing.T) {
		svc, store := newSetWriteFailingService(t)
		if err := svc.Add(ctx, 7, mtlsFactor("reserved", 7, []byte("k2"))); !errors.Is(err, store.err) {
			t.Fatalf("Add = %v, want the failed factor-set write", err)
		}
		got, err := strictListerFor(t, svc).ListStrict(ctx, 7)
		assertUndecided(t, got, err, 7, "reserved")
		if _, err := svc.List(ctx, 7); err != nil {
			t.Fatalf("List: %v", err)
		}
	})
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
// the two reads of every attempt fails the call with *FactorListChangingError
// after the bounded retries, though the primary records never change.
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
	if !errors.Is(err, ErrFactorListChanging) {
		t.Fatalf("err %v does not unwrap to ErrFactorListChanging", err)
	}
	if changing.UserID != 7 || changing.Attempts != listStrictAttempts || kv.n != 2*listStrictAttempts {
		t.Fatalf("changing error = %+v after %d set reads, want user 7 after %d attempts", changing, kv.n, listStrictAttempts)
	}
	if got != nil {
		t.Fatalf("ListStrict returned %v alongside its error", strictIDs(got))
	}
}

// TestListStrict_FactorNamedByTheSetWithNoRecordFails: a factor the set names
// whose primary record is gone is a factor the listing would miss, so the call
// fails.
func TestListStrict_FactorNamedByTheSetWithNoRecordFails(t *testing.T) {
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

// putAccount writes the account record of userID into the store of tenantID and
// no claim in the identity index, as a composition that records none does.
func putAccount(t *testing.T, h *factorTenantHarness, tenantID string, userID uint64) {
	t.Helper()
	kv, err := h.res.Resolve(context.Background(), tenantID)
	if err != nil {
		t.Fatalf("Resolve(%s): %v", tenantID, err)
	}
	if err := kv.Put(context.Background(), user.PrimaryRecordKey(userID), []byte("{}")); err != nil {
		t.Fatalf("Put account of user %d: %v", userID, err)
	}
}

// TestRoutedListStrict_UnresolvedOwnerFails: a user the index claims for
// another tenant, and one it does not claim and the caller's tenant holds no
// account of, fail the call with the same *FactorOwnerUnresolvedError. An empty
// list would say the user has no factor, and a difference between the two would
// say which ids live in another tenant.
func TestRoutedListStrict_UnresolvedOwnerFails(t *testing.T) {
	// unresolved asks for user 1 from globex and returns the error text.
	unresolved := func(t *testing.T, h *factorTenantHarness) string {
		t.Helper()
		got, err := strictListerFor(t, h.svc).ListStrict(ctxFor("globex"), 1)
		owner, ok := errors.AsType[*FactorOwnerUnresolvedError](err)
		if !ok || got != nil {
			t.Fatalf("ListStrict = %v, %v; want *FactorOwnerUnresolvedError alone", strictIDs(got), err)
		}
		if !errors.Is(err, ErrFactorOwnerUnresolved) {
			t.Fatalf("err %v does not unwrap to ErrFactorOwnerUnresolved", err)
		}
		if _, denied := errors.AsType[*tenant.CrossTenantDeniedError](err); denied {
			t.Fatalf("err %v says the user lives in another tenant", err)
		}
		if owner.UserID != 1 {
			t.Fatalf("unresolved user = %d, want 1", owner.UserID)
		}
		return err.Error()
	}

	claimed := newFactorTenantHarness(t, "acme", "globex")
	claimUser(t, ownersFor(t, claimed), 1, "acme")
	if err := claimed.svc.Add(ctxFor("acme"), 1, mtlsFactor("acme-1", 1, []byte("c1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	elsewhere := unresolved(t, claimed)

	unclaimed := newFactorTenantHarness(t, "acme", "globex")
	putAccount(t, unclaimed, "acme", 1)
	if nowhere := unresolved(t, unclaimed); nowhere != elsewhere {
		t.Fatalf("error of an unclaimed user = %q, of another tenant's user = %q; want the same text", nowhere, elsewhere)
	}

	// The tenant that holds the account answers without a claim.
	got, err := strictListerFor(t, unclaimed.svc).ListStrict(ctxFor("acme"), 1)
	if err != nil || len(got) != 0 {
		t.Fatalf("ListStrict = %v, %v; want no factor and no error", strictIDs(got), err)
	}
	if err := unclaimed.svc.Add(ctxFor("acme"), 1, mtlsFactor("acme-1", 1, []byte("c1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if got, err = strictListerFor(t, unclaimed.svc).ListStrict(ctxFor("acme"), 1); err != nil {
		t.Fatalf("ListStrict: %v", err)
	}
	assertIDs(t, got, "acme-1")

	if _, err := strictListerFor(t, unclaimed.svc).ListStrict(ctxFor("acme"), 0); !errors.Is(err, auth.ErrInvalidFactor) {
		t.Fatalf("ListStrict(0) = %v, want auth.ErrInvalidFactor", err)
	}
}

// TestRoutedListStrict_LeftBehindRecordFails: a factor record the routing
// migration left in the shared keyspace fails the call for the user it names,
// and for every user when it cannot be read. One that names another user does
// not.
func TestRoutedListStrict_LeftBehindRecordFails(t *testing.T) {
	setup := func(t *testing.T) (*factorTenantHarness, StrictUserAuthFactorLister) {
		t.Helper()
		h := newFactorTenantHarness(t, "acme")
		claimUser(t, ownersFor(t, h), 1, "acme")
		putAccount(t, h, "acme", 2)
		svc, err := NewRoutingUserAuthFactorService(RoutingUserAuthFactorServiceConfig{
			Resolver: h.res, LegacyStore: h.shared, Logger: discardLogger(),
		})
		if err != nil {
			t.Fatalf("NewRoutingUserAuthFactorService: %v", err)
		}
		if err := svc.Add(ctxFor("acme"), 1, mtlsFactor("acme-1", 1, []byte("c1"))); err != nil {
			t.Fatalf("Add: %v", err)
		}
		return h, strictListerFor(t, svc)
	}
	assertRefused := func(t *testing.T, lister StrictUserAuthFactorLister, userID uint64, want FactorMigrationRefusal) {
		t.Helper()
		got, err := lister.ListStrict(ctxFor("acme"), userID)
		refused, ok := errors.AsType[*FactorMigrationRefusedError](err)
		if !ok || got != nil {
			t.Fatalf("ListStrict(%d) = %v, %v; want *FactorMigrationRefusedError alone", userID, strictIDs(got), err)
		}
		if !slices.Equal(refused.Refusals, []FactorMigrationRefusal{want}) {
			t.Fatalf("refusals = %+v, want only %+v", refused.Refusals, want)
		}
	}
	assertListed := func(t *testing.T, lister StrictUserAuthFactorLister) {
		t.Helper()
		got, err := lister.ListStrict(ctxFor("acme"), 1)
		if err != nil {
			t.Fatalf("ListStrict: %v", err)
		}
		assertIDs(t, got, "acme-1")
	}

	t.Run("names the user", func(t *testing.T) {
		h, lister := setup(t)
		writeLegacyFactor(t, h.shared, mtlsFactor("left", 2, []byte("c2")))
		want := FactorMigrationRefusal{Key: primaryKey("left"), FactorID: "left", UserID: 2, Err: ErrFactorOwnerUnindexed}
		assertRefused(t, lister, 2, want)
		// A claim made after the migration settled does not move the record.
		claimUser(t, ownersFor(t, h), 2, "acme")
		assertRefused(t, lister, 2, want)
		assertListed(t, lister)
	})
	for name, value := range map[string][]byte{"cannot be decoded": []byte("{not json"), "is empty": {}} {
		t.Run(name, func(t *testing.T) {
			h, lister := setup(t)
			if err := h.shared.Put(context.Background(), primaryKey("bad"), value); err != nil {
				t.Fatalf("Put: %v", err)
			}
			assertRefused(t, lister, 1, FactorMigrationRefusal{Key: primaryKey("bad"), Err: ErrFactorRecordUnreadable})
		})
	}
	t.Run("keyspace cannot be read", func(t *testing.T) {
		h, _ := setup(t)
		legacy := &faultingLegacyKV{GuardedMemoryStore: h.shared}
		svc, err := NewRoutingUserAuthFactorService(RoutingUserAuthFactorServiceConfig{
			Resolver: h.res, LegacyStore: legacy, Logger: discardLogger(),
		})
		if err != nil {
			t.Fatalf("NewRoutingUserAuthFactorService: %v", err)
		}
		lister := strictListerFor(t, svc)
		assertListed(t, lister)
		writeLegacyFactor(t, h.shared, mtlsFactor("left", 3, []byte("c3")))
		legacy.get = errors.New("transient read failure")
		assertRefused(t, lister, 1, FactorMigrationRefusal{Key: primaryKey("left"), Err: ErrFactorRecordUnreadable})
		gone, cancel := context.WithCancel(ctxFor("acme"))
		cancel()
		if got, err := lister.ListStrict(gone, 1); !errors.Is(err, context.Canceled) || got != nil {
			t.Fatalf("ListStrict = %v, %v; want the caller's cancellation alone", strictIDs(got), err)
		}
		legacy.list = errors.New("transient list failure")
		if got, err := lister.ListStrict(ctxFor("acme"), 1); !errors.Is(err, legacy.list) || got != nil {
			t.Fatalf("ListStrict = %v, %v; want the list failure alone", strictIDs(got), err)
		}
	})
}

// faultingResolver fails the resolution of the tenants fail names, and the
// existence reads of every store it resolves once exists is set.
type faultingResolver struct {
	tenant.StoreResolver
	fail   func(tenantID string) error
	exists error
}

func (r *faultingResolver) Resolve(ctx context.Context, tenantID string) (kvstore.KVStore, error) {
	if r.fail != nil {
		if err := r.fail(tenantID); err != nil {
			return nil, err
		}
	}
	kv, err := r.StoreResolver.Resolve(ctx, tenantID)
	if err != nil || r.exists == nil {
		return kv, err
	}
	return &faultingExistsKV{KVStore: kv, err: r.exists}, nil
}

// faultingExistsKV fails every existence read.
type faultingExistsKV struct {
	kvstore.KVStore
	err error
}

func (f *faultingExistsKV) Exists(context.Context, string) (bool, error) { return false, f.err }

// TestRoutedListStrict_OwnerReadFailureFails: a failure to read who owns the
// user is that failure, not an unresolved owner and not an empty list.
func TestRoutedListStrict_OwnerReadFailureFails(t *testing.T) {
	fault := errors.New("transient read failure")
	for name, arm := range map[string]func(*faultingResolver){
		"identity index": func(r *faultingResolver) {
			r.fail = func(id string) error {
				if id == "acme" {
					return nil
				}
				return fault
			}
		},
		"tenant store": func(r *faultingResolver) {
			r.fail = func(id string) error {
				if id == "acme" {
					return fault
				}
				return nil
			}
		},
		"account record": func(r *faultingResolver) { r.exists = fault },
	} {
		t.Run(name, func(t *testing.T) {
			h := newFactorTenantHarness(t, "acme")
			putAccount(t, h, "acme", 1)
			res := &faultingResolver{StoreResolver: h.res}
			svc, err := NewRoutingUserAuthFactorService(RoutingUserAuthFactorServiceConfig{Resolver: res})
			if err != nil {
				t.Fatalf("NewRoutingUserAuthFactorService: %v", err)
			}
			lister := strictListerFor(t, svc)
			if _, err := lister.ListStrict(ctxFor("acme"), 1); err != nil {
				t.Fatalf("ListStrict before the fault: %v", err)
			}
			arm(res)
			got, err := lister.ListStrict(ctxFor("acme"), 1)
			if !errors.Is(err, fault) || got != nil {
				t.Fatalf("ListStrict = %v, %v; want the read failure alone", strictIDs(got), err)
			}
		})
	}
}

// faultingLegacyKV fails the reads, or the listings, of the shared keyspace's
// factor records once get, or list, is set.
type faultingLegacyKV struct {
	*kvstoretest.GuardedMemoryStore
	get, list error
}

func (f *faultingLegacyKV) Get(ctx context.Context, key string) ([]byte, error) {
	if f.get != nil {
		return nil, f.get
	}
	return f.GuardedMemoryStore.Get(ctx, key)
}

func (f *faultingLegacyKV) List(ctx context.Context, prefix string) ([]string, error) {
	if f.list != nil {
		return nil, f.list
	}
	return f.GuardedMemoryStore.List(ctx, prefix)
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
