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

package factorrecord_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/factorrecord"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

var bindingNow = time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)

// bindingKey returns the digest and the thumbprint of a named key.
func bindingKey(name string) (digest []byte, thumbprint string) {
	sum := sha256.Sum256([]byte(name))
	return sum[:], base64.RawURLEncoding.EncodeToString(sum[:])
}

func thumb(name string) string {
	_, thumbprint := bindingKey(name)
	return thumbprint
}

func bindingID(name string) string { return "mtls-" + thumb(name) }

// forever is a binding without an expiry for each named key.
func forever(names ...string) []factorrecord.MTLSBinding {
	out := make([]factorrecord.MTLSBinding, 0, len(names))
	for _, name := range names {
		out = append(out, factorrecord.MTLSBinding{Thumbprint: thumb(name)})
	}
	return out
}

func planBindings(t *testing.T, r factorrecord.Reader, ensure []factorrecord.MTLSBinding, withdraw ...string) *factorrecord.BindingsPlan {
	t.Helper()
	plan, err := factorrecord.PlanMTLSBindings(context.Background(), r, userID, ensure, withdraw, bindingNow)
	if err != nil {
		t.Fatalf("PlanMTLSBindings: %v", err)
	}
	return plan
}

// commitBindings commits plan, which must guard and write no key twice.
func commitBindings(t *testing.T, kv *kvstoretest.GuardedMemoryStore, plan *factorrecord.BindingsPlan) {
	t.Helper()
	for _, keys := range [][]string{guardKeys(plan), writeKeys(plan)} {
		if n := len(keys); n != len(slices.Compact(keys)) {
			t.Fatalf("a key is named twice in %v", keys)
		}
	}
	applied, err := kv.PutAllIfAllUnchanged(context.Background(), plan.Guards, plan.Writes)
	if err != nil || !applied {
		t.Fatalf("commit = %v, %v; want applied", applied, err)
	}
}

func bind(t *testing.T, kv *kvstoretest.GuardedMemoryStore, ensure []factorrecord.MTLSBinding, withdraw ...string) {
	t.Helper()
	commitBindings(t, kv, planBindings(t, kv, ensure, withdraw...))
}

func guardKeys(plan *factorrecord.BindingsPlan) []string {
	keys := make([]string, 0, len(plan.Guards))
	for _, g := range plan.Guards {
		keys = append(keys, g.Key)
	}
	slices.Sort(keys)
	return keys
}

func writeKeys(plan *factorrecord.BindingsPlan) []string {
	keys := make([]string, 0, len(plan.Writes))
	for _, w := range plan.Writes {
		keys = append(keys, w.Key)
	}
	slices.Sort(keys)
	return keys
}

// bindingKeys returns the primary, user index and lookup key of a named key's
// factor and the factor set's key, sorted.
func bindingKeys(name string) []string {
	digest, _ := bindingKey(name)
	id := bindingID(name)
	keys := []string{
		factorrecord.PrimaryKey(id),
		factorrecord.UserIndexKey(userID, id),
		factorrecord.LookupKey(auth.AuthFactorMTLS, digest),
		factorrecord.SetKey(userID),
	}
	slices.Sort(keys)
	return keys
}

func storedFactor(t *testing.T, kv *kvstoretest.GuardedMemoryStore, id string) *auth.AuthFactor {
	t.Helper()
	raw, err := kv.Get(context.Background(), factorrecord.PrimaryKey(id))
	if err != nil {
		t.Fatalf("Get %s: %v", id, err)
	}
	if raw == nil {
		return nil
	}
	f := &auth.AuthFactor{}
	if err := json.Unmarshal(raw, f); err != nil {
		t.Fatalf("decode %s: %v", id, err)
	}
	return f
}

func TestPlanMTLSBindings_Enrolls(t *testing.T) {
	kv := kvstoretest.NewGuardedMemoryStore()
	if plan := planBindings(t, kv, nil); plan != nil {
		t.Fatalf("plan of no change = %+v, want nil", plan)
	}
	if plan := planBindings(t, kv, nil, thumb("a")); plan != nil {
		t.Fatalf("withdrawal of a key without a factor = %+v, want nil", plan)
	}

	notAfter := bindingNow.Add(time.Hour).In(time.FixedZone("east", 3600))
	plan := planBindings(t, kv, []factorrecord.MTLSBinding{{Thumbprint: thumb("a"), NotAfter: notAfter}})
	if got, want := guardKeys(plan), bindingKeys("a"); !slices.Equal(got, want) {
		t.Errorf("guards = %v, want %v", got, want)
	}
	if got, want := writeKeys(plan), bindingKeys("a"); !slices.Equal(got, want) {
		t.Errorf("writes = %v, want %v", got, want)
	}
	for _, g := range plan.Guards {
		if g.Value != nil {
			t.Errorf("guard %s = %q, want absent", g.Key, g.Value)
		}
	}
	if len(plan.Enrolled) != 1 || len(plan.Removed) != 0 {
		t.Errorf("%d enrolled and %d removed, want one enrolled", len(plan.Enrolled), len(plan.Removed))
	}
	commitBindings(t, kv, plan)

	digest, _ := bindingKey("a")
	f := storedFactor(t, kv, bindingID("a"))
	if f == nil || f.UserID != userID || f.Type != auth.AuthFactorMTLS || !f.IsActive() ||
		!slices.Equal(f.Credential, digest) || !slices.Equal(f.SPKICredential, digest) || !f.RegisteredAt.Equal(bindingNow) {
		t.Fatalf("stored factor = %+v", f)
	}
	if f.ExpiresAt == nil || !f.ExpiresAt.Equal(notAfter) {
		t.Errorf("ExpiresAt = %v, want %v", f.ExpiresAt, notAfter)
	}

	bind(t, kv, forever("b"))
	if f := storedFactor(t, kv, bindingID("b")); f == nil || f.ExpiresAt != nil {
		t.Errorf("factor of a binding without NotAfter = %+v, want no ExpiresAt", f)
	}
	set := storedSet(t, kv)
	if want := slices.Sorted(slices.Values([]string{bindingID("a"), bindingID("b")})); set.Version != 2 || !slices.Equal(activeIDs(set), want) {
		t.Errorf("set = %+v, want version 2 naming %v", set, want)
	}
}

func TestPlanMTLSBindings_Renews(t *testing.T) {
	ctx := context.Background()
	kv := kvstoretest.NewGuardedMemoryStore()
	at := func(d time.Duration) []factorrecord.MTLSBinding {
		return []factorrecord.MTLSBinding{{Thumbprint: thumb("a"), NotAfter: bindingNow.Add(d)}}
	}
	primary := factorrecord.PrimaryKey(bindingID("a"))
	set := factorrecord.SetKey(userID)
	// The first binding expired an hour before bindingNow, unswept.
	bind(t, kv, at(-time.Hour))
	first, err := kv.Get(ctx, primary)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	same := planBindings(t, kv, at(-time.Hour))
	if want := []string{primary, set}; !slices.Equal(guardKeys(same), want) || len(same.Writes) != 0 || len(same.Enrolled) != 0 {
		t.Fatalf("plan of an unchanged expiry guards %v and writes %v, want %v and nothing", guardKeys(same), writeKeys(same), want)
	}

	plan := planBindings(t, kv, at(time.Hour))
	if got, want := guardKeys(plan), bindingKeys("a"); !slices.Equal(got, want) {
		t.Errorf("guards = %v, want %v", got, want)
	}
	if got, want := writeKeys(plan), []string{primary, set}; !slices.Equal(got, want) {
		t.Errorf("writes = %v, want %v", got, want)
	}
	for _, g := range plan.Guards {
		if g.Key == primary && string(g.Value) != string(first) {
			t.Errorf("primary guarded on %q, want the bytes as read", g.Value)
		}
	}
	commitBindings(t, kv, plan)

	var want auth.AuthFactor
	if err := json.Unmarshal(first, &want); err != nil {
		t.Fatalf("decode: %v", err)
	}
	later := bindingNow.Add(time.Hour)
	want.ExpiresAt = &later
	if got := marshal(t, storedFactor(t, kv, bindingID("a"))); string(got) != string(marshal(t, &want)) {
		t.Errorf("renewed factor = %s, want only a new ExpiresAt on %s", got, first)
	}
	if got := storedSet(t, kv); got.Version != 2 || !slices.Equal(activeIDs(got), []string{bindingID("a")}) {
		t.Errorf("set = %+v, want version 2 naming the factor", got)
	}

	bind(t, kv, forever("a"))
	if f := storedFactor(t, kv, bindingID("a")); f.ExpiresAt != nil {
		t.Errorf("ExpiresAt = %v, want none", f.ExpiresAt)
	}
}

// A factor the account enrolled itself for the bound key is the binding's: it
// takes the binding's expiry and goes with it.
func TestPlanMTLSBindings_AdoptsTheAccountsOwnFactor(t *testing.T) {
	kv := kvstoretest.NewGuardedMemoryStore()
	digest, _ := bindingKey("a")
	own := newFactor("own")
	own.SPKICredential = digest
	other := newFactor("other")
	enroll(t, kv, own, other)

	bind(t, kv, []factorrecord.MTLSBinding{{Thumbprint: thumb("a"), NotAfter: bindingNow.Add(time.Hour)}})
	if f := storedFactor(t, kv, "own"); f.ExpiresAt == nil {
		t.Error("the account's own factor did not take the binding's expiry")
	}
	if storedFactor(t, kv, bindingID("a")) != nil {
		t.Error("a second factor was written for the key")
	}

	plan := planBindings(t, kv, nil, thumb("a"))
	if len(plan.Removed) != 1 || plan.Removed[0].ID != "own" {
		t.Fatalf("removed = %v, want own", plan.Removed)
	}
	commitBindings(t, kv, plan)
	for _, key := range append(factorrecord.IndexKeys(own), factorrecord.PrimaryKey("own")) {
		if raw, err := kv.Get(context.Background(), key); err != nil || raw != nil {
			t.Errorf("%s = %q, %v after the withdrawal, want absent", key, raw, err)
		}
	}
	if got := activeIDs(storedSet(t, kv)); !slices.Equal(got, []string{"other"}) {
		t.Errorf("active = %v, want other", got)
	}
}

func TestPlanMTLSBindings_ReplacesInOneSetWrite(t *testing.T) {
	kv := kvstoretest.NewGuardedMemoryStore()
	bind(t, kv, forever("a", "b", "c"))
	plan := planBindings(t, kv, forever("d", "e"), thumb("a"), thumb("c"))
	commitBindings(t, kv, plan)

	want := []string{bindingID("b"), bindingID("d"), bindingID("e")}
	slices.Sort(want)
	if set := storedSet(t, kv); set.Version != 2 || !slices.Equal(activeIDs(set), want) {
		t.Errorf("set = %+v, want version 2 naming %v", set, want)
	}
	if slices.Contains(writeKeys(plan), factorrecord.PrimaryKey(bindingID("b"))) {
		t.Error("the kept factor was written")
	}
}

// A withdrawal deletes the factor in any state, and is no last-factor case.
func TestPlanMTLSBindings_WithdrawsAnyState(t *testing.T) {
	revokedAt := bindingNow.Add(-time.Hour)
	for name, change := range map[string]func(f *auth.AuthFactor){
		"active":  func(*auth.AuthFactor) {},
		"expired": func(f *auth.AuthFactor) { f.ExpiresAt = &revokedAt },
		"revoked": func(f *auth.AuthFactor) { f.RevokedAt = &revokedAt },
	} {
		t.Run(name, func(t *testing.T) {
			kv := kvstoretest.NewGuardedMemoryStore()
			bind(t, kv, forever("a"))
			f := storedFactor(t, kv, bindingID("a"))
			change(f)
			reserve(t, kv, f)
			// An entry that no longer names the factor is guarded and kept.
			foreign := factorrecord.UserIndexKey(userID, f.ID)
			put(t, kv, foreign, []byte("other"))

			bind(t, kv, nil, thumb("a"))
			keys, err := kv.List(context.Background(), "")
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			slices.Sort(keys)
			if want := []string{factorrecord.SetKey(userID), foreign}; !slices.Equal(keys, want) {
				t.Errorf("keys = %v, want %v", keys, want)
			}
			if set := storedSet(t, kv); set.Version != 2 || len(set.Active) != 0 {
				t.Errorf("set = %+v, want version 2 naming none", set)
			}
		})
	}
}

func TestPlanMTLSBindings_Refused(t *testing.T) {
	ctx := context.Background()
	digest, thumbprint := bindingKey("a")
	lookup := factorrecord.LookupKey(auth.AuthFactorMTLS, digest)
	past := bindingNow.Add(-time.Hour)

	for name, tc := range map[string]struct {
		seed func(t *testing.T, kv *kvstoretest.GuardedMemoryStore)
		want string
	}{
		"another account's factor": {func(t *testing.T, kv *kvstoretest.GuardedMemoryStore) {
			f := newFactor("theirs")
			f.UserID, f.Credential, f.SPKICredential = userID+1, digest, digest
			enroll(t, kv, f)
		}, "theirs"},
		"a revoked factor": {func(t *testing.T, kv *kvstoretest.GuardedMemoryStore) {
			f := newFactor("revoked")
			f.Credential, f.SPKICredential, f.RevokedAt = digest, digest, &past
			reserve(t, kv, f)
			put(t, kv, lookup, []byte("revoked"))
		}, "revoked"},
		"a lookup entry without a factor": {func(t *testing.T, kv *kvstoretest.GuardedMemoryStore) {
			put(t, kv, lookup, []byte("gone"))
		}, "gone"},
		"a primary without a lookup entry": {func(t *testing.T, kv *kvstoretest.GuardedMemoryStore) {
			reserve(t, kv, newFactor(bindingID("a")))
		}, bindingID("a")},
	} {
		t.Run(name, func(t *testing.T) {
			kv := kvstoretest.NewGuardedMemoryStore()
			tc.seed(t, kv)
			plan, err := factorrecord.PlanMTLSBindings(ctx, kv, userID, forever("b", "a"), nil, bindingNow)
			if exists, ok := errors.AsType[*auth.FactorAlreadyExistsError](err); !ok || exists.FactorID != tc.want || plan != nil {
				t.Errorf("PlanMTLSBindings = %v, %v; want FactorAlreadyExistsError naming %s", plan, err, tc.want)
			}
		})
	}

	t.Run("withdrawal of another account's factor", func(t *testing.T) {
		kv := kvstoretest.NewGuardedMemoryStore()
		f := newFactor("theirs")
		f.UserID, f.SPKICredential = userID+1, digest
		enroll(t, kv, f)
		if plan := planBindings(t, kv, nil, thumbprint); plan != nil {
			t.Errorf("plan = %+v, want nil", plan)
		}
	})

	t.Run("thumbprint", func(t *testing.T) {
		kv := kvstoretest.NewGuardedMemoryStore()
		for _, bad := range []string{"", "!", "c2hvcnQ", base64.URLEncoding.EncodeToString(digest), thumbprint + "\n"} {
			if _, err := factorrecord.PlanMTLSBindings(ctx, kv, userID, []factorrecord.MTLSBinding{{Thumbprint: bad}}, nil, bindingNow); !errors.Is(err, auth.ErrInvalidFactor) {
				t.Errorf("ensure %q = %v, want ErrInvalidFactor", bad, err)
			}
			if _, err := factorrecord.PlanMTLSBindings(ctx, kv, userID, nil, []string{bad}, bindingNow); !errors.Is(err, auth.ErrInvalidFactor) {
				t.Errorf("withdraw %q = %v, want ErrInvalidFactor", bad, err)
			}
		}
	})

	t.Run("sealed set", func(t *testing.T) {
		kv := kvstoretest.NewGuardedMemoryStore()
		bind(t, kv, forever("a"))
		seal(t, kv)
		_, err := factorrecord.PlanMTLSBindings(ctx, kv, userID, forever("b"), nil, bindingNow)
		if sealed, ok := errors.AsType[*factorrecord.SetSealedError](err); !ok || sealed.UserID != userID {
			t.Errorf("enrollment = %v, want SetSealedError", err)
		}
		if plan := planBindings(t, kv, forever("a")); len(plan.Writes) != 0 || len(plan.Guards) != 2 {
			t.Errorf("plan that writes nothing = %+v, want the factor and the set guarded", plan)
		}
	})
}

func TestPlanMTLSBindings_FailedRead(t *testing.T) {
	ctx := context.Background()
	kv := kvstoretest.NewGuardedMemoryStore()
	bind(t, kv, forever("a"))
	digest, thumbprint := bindingKey("a")
	freshDigest, _ := bindingKey("b")
	renewed := []factorrecord.MTLSBinding{{Thumbprint: thumbprint, NotAfter: bindingNow.Add(time.Hour)}}
	lookup, index := factorrecord.LookupKey(auth.AuthFactorMTLS, digest), factorrecord.UserIndexKey(userID, bindingID("a"))
	set, primary := factorrecord.SetKey(userID), factorrecord.PrimaryKey(bindingID("a"))

	for name, tc := range map[string]struct {
		ensure   []factorrecord.MTLSBinding
		withdraw []string
		keys     []string
	}{
		"withdraw": {nil, []string{thumbprint}, []string{lookup, primary, index, set}},
		"renew":    {renewed, nil, []string{lookup, primary, index, set}},
		"enroll": {forever("b"), nil, []string{
			factorrecord.LookupKey(auth.AuthFactorMTLS, freshDigest), factorrecord.PrimaryKey(bindingID("b")), set, primary,
		}},
	} {
		for _, key := range tc.keys {
			r := faultReader{Reader: kv, getKey: key}
			if _, err := factorrecord.PlanMTLSBindings(ctx, r, userID, tc.ensure, tc.withdraw, bindingNow); !errors.Is(err, errRead) {
				t.Errorf("%s with a failed read of %s = %v, want it returned", name, key, err)
			}
		}
	}

	put(t, kv, primary, []byte("{not json"))
	for name, err := range map[string]error{
		"withdraw": func() error {
			_, err := factorrecord.PlanMTLSBindings(ctx, kv, userID, nil, []string{thumbprint}, bindingNow)
			return err
		}(),
		"ensure": func() error {
			_, err := factorrecord.PlanMTLSBindings(ctx, kv, userID, renewed, nil, bindingNow)
			return err
		}(),
	} {
		if decode, ok := errors.AsType[*factorrecord.SetDecodeError](err); !ok || decode.Key != primary {
			t.Errorf("%s over an undecodable primary = %v, want a SetDecodeError naming it", name, err)
		}
	}
}

// A guard the plan holds refuses the whole batch when another writer moved the
// key first.
func TestPlanMTLSBindings_LosesToAnotherWriter(t *testing.T) {
	kv := kvstoretest.NewGuardedMemoryStore()
	plan := planBindings(t, kv, forever("a"))
	enroll(t, kv, newFactor("between"))
	applied, err := kv.PutAllIfAllUnchanged(context.Background(), plan.Guards, append(plan.Writes, kvstore.KV{Key: "record", Value: []byte("x")}))
	if err != nil || applied {
		t.Fatalf("commit = %v, %v; want a missed guard", applied, err)
	}
	if storedFactor(t, kv, bindingID("a")) != nil {
		t.Error("the refused batch wrote the factor")
	}
}

// commitAfterReader runs commit once, after the reads-th Get.
type commitAfterReader struct {
	*kvstoretest.GuardedMemoryStore
	reads  int
	commit func()
}

func (r *commitAfterReader) Get(ctx context.Context, key string) ([]byte, error) {
	value, err := r.GuardedMemoryStore.Get(ctx, key)
	if r.reads--; r.reads == 0 {
		r.commit()
	}
	return value, err
}

// Two writers bind one key to one account. Wherever the other's batch lands
// between this one's reads, the plan is no refusal: it either finds the factor
// or holds a guard that fails.
func TestPlanMTLSBindings_SameBindingCommittedBetweenReads(t *testing.T) {
	landed := 0
	for reads := 1; ; reads++ {
		kv := kvstoretest.NewGuardedMemoryStore()
		committed := false
		r := &commitAfterReader{GuardedMemoryStore: kv, reads: reads, commit: func() {
			bind(t, kv, forever("a"))
			committed = true
		}}
		plan := planBindings(t, r, forever("a"))
		if !committed {
			break
		}
		landed++
		applied, err := kv.PutAllIfAllUnchanged(context.Background(), plan.Guards, plan.Writes)
		if err != nil || (applied && len(plan.Writes) != 0) {
			t.Fatalf("commit after read %d: the second enrollment = %v, %v; want it refused or nothing to write", reads, applied, err)
		}
	}
	if landed < 3 {
		t.Fatalf("the other commit landed after %d reads, want one per key at least", landed)
	}
}
