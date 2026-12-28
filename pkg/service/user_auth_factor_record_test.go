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
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/factorrecord"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

const recordUser = uint64(7)

// setCommitHookStore runs hook once, before the next batch that writes a
// factor-set record, and counts the batches a guard refused. The batch that
// reserves a primary only guards the set, so the hook lands on the commit.
type setCommitHookStore struct {
	*kvstoretest.GuardedMemoryStore
	hook   func()
	missed int
}

func (s *setCommitHookStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	commits := slices.ContainsFunc(writes, func(w kvstore.KV) bool {
		return w.Key == factorrecord.SetKey(recordUser)
	})
	if hook := s.hook; hook != nil && commits {
		s.hook = nil
		hook()
	}
	applied, err := s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
	if err == nil && !applied {
		s.missed++
	}
	return applied, err
}

type userStateCall struct {
	userID uint64
	active bool
}

type recordingUserState struct{ calls []userStateCall }

func (r *recordingUserState) SetUserActive(_ context.Context, id uint64, active bool) error {
	r.calls = append(r.calls, userStateCall{userID: id, active: active})
	return nil
}

// recordHarness is two factor services over one store: first commits through
// the hook, second commits past it.
type recordHarness struct {
	kv     *kvstoretest.GuardedMemoryStore
	store  *setCommitHookStore
	users  *recordingUserState
	first  UserAuthFactorServicer
	second UserAuthFactorServicer
}

func newRecordHarness(t *testing.T) *recordHarness {
	t.Helper()
	h := &recordHarness{kv: kvstoretest.NewGuardedMemoryStore(), users: &recordingUserState{}}
	h.store = &setCommitHookStore{GuardedMemoryStore: h.kv}
	first, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{KV: h.store, UserStateUpdater: h.users})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	h.first = first
	h.second = newFactorSetService(t, h.kv)
	return h
}

func (h *recordHarness) add(t *testing.T, factors ...*auth.AuthFactor) {
	t.Helper()
	for _, f := range factors {
		if err := h.second.Add(context.Background(), f.UserID, f); err != nil {
			t.Fatalf("Add %s: %v", f.ID, err)
		}
	}
}

// keys returns every key in the store, sorted.
func (h *recordHarness) keys(t *testing.T) []string {
	t.Helper()
	keys, err := h.kv.List(context.Background(), "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	slices.Sort(keys)
	return keys
}

// set returns the stored factor set of the account and its bytes.
func (h *recordHarness) set(t *testing.T) (*factorrecord.Set, []byte) {
	t.Helper()
	set, raw, err := factorrecord.ReadSet(context.Background(), h.kv, recordUser)
	if err != nil {
		t.Fatalf("ReadSet: %v", err)
	}
	return set, raw
}

func (h *recordHarness) wantActive(t *testing.T, ids ...string) {
	t.Helper()
	set, _ := h.set(t)
	if len(set.Active) != len(ids) {
		t.Fatalf("active = %v, want %v", set.Active, ids)
	}
	for _, id := range ids {
		if _, ok := set.Active[id]; !ok {
			t.Fatalf("active = %v, want %v", set.Active, ids)
		}
	}
}

func (h *recordHarness) wantStored(t *testing.T, key string, want bool) {
	t.Helper()
	raw, err := h.kv.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("Get %s: %v", key, err)
	}
	if got := len(raw) > 0; got != want {
		t.Fatalf("%s stored = %v, want %v", key, got, want)
	}
}

func (h *recordHarness) wantUserStateCalls(t *testing.T, want ...userStateCall) {
	t.Helper()
	if !slices.Equal(h.users.calls, want) {
		t.Fatalf("SetUserActive calls = %v, want %v", h.users.calls, want)
	}
}

func recordFactor(id string) *auth.AuthFactor {
	f := mtlsFactor(id, recordUser, []byte("cert-"+id))
	f.SPKICredential = []byte("spki-" + id)
	return f
}

// The prefixes the service scans are cut out of the keys the record package
// builds; a scan under any other prefix would find nothing and report success.
func TestFactorRecord_ScanPrefixes(t *testing.T) {
	for want, got := range map[string]string{
		"__sys:auth/factors/":    userFactorPrimaryPrefix,
		"__sys:auth/users/":      userFactorByUserPrefix,
		"__sys:auth/lookup/":     userFactorLookupPrefix,
		"__sys:auth/factorsets/": userFactorSetPrefix,
	} {
		if got != want {
			t.Errorf("prefix = %q, want %q", got, want)
		}
	}
}

func TestFactorRecord_ServiceCommitsPlannedKeys(t *testing.T) {
	ctx := context.Background()
	h := newRecordHarness(t)
	f := recordFactor("f")
	if err := h.first.Add(ctx, recordUser, f); err != nil {
		t.Fatalf("Add: %v", err)
	}
	want := append(factorrecord.IndexKeys(f), factorrecord.PrimaryKey("f"), factorrecord.SetKey(recordUser))
	slices.Sort(want)
	if len(want) != 5 {
		t.Fatalf("planned keys = %v, want five distinct ones", want)
	}
	if got := h.keys(t); !slices.Equal(got, want) {
		t.Fatalf("stored keys = %v, want %v", got, want)
	}

	if err := h.first.Delete(ctx, "f", true); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if got := h.keys(t); !slices.Equal(got, []string{factorrecord.SetKey(recordUser)}) {
		t.Fatalf("keys after Delete = %v, want the factor set only", got)
	}
	h.wantActive(t)

	if _, err := h.first.(UserAuthFactorPurger).Purge(ctx, recordUser); err != nil {
		t.Fatalf("Purge: %v", err)
	}
	err := h.first.Add(ctx, recordUser, recordFactor("late"))
	if !errors.Is(err, ErrFactorSetSealed) || !errors.Is(err, factorrecord.ErrSetSealed) {
		t.Fatalf("Add to a sealed set = %v, want both sealed sentinels", err)
	}
	if got := h.keys(t); !slices.Equal(got, []string{factorrecord.SetKey(recordUser)}) {
		t.Fatalf("keys after a sealed refusal = %v, want the factor set only", got)
	}
}

func TestFactorRecord_ConditionDecidedOnGuardedSet(t *testing.T) {
	ctx := context.Background()
	version := func(v uint64) *uint64 { return &v }
	for name, tc := range map[string]struct {
		cond auth.FactorAddCondition
		want auth.FactorConditionKind
	}{
		"no active factor of the type": {
			cond: auth.FactorAddCondition{NoActiveOfType: true},
			want: auth.FactorConditionNoActiveOfType,
		},
		"expected version": {
			cond: auth.FactorAddCondition{ExpectedVersion: version(0)},
			want: auth.FactorConditionExpectedVersion,
		},
	} {
		t.Run(name+" made stale by another commit", func(t *testing.T) {
			h := newRecordHarness(t)
			h.store.hook = func() { h.add(t, fido2Factor("other", recordUser, []byte("k-other"))) }

			_, err := h.first.AddConditional(ctx, recordUser, fido2Factor("mine", recordUser, []byte("k-mine")), tc.cond)
			refused, ok := errors.AsType[*auth.FactorConditionFailedError](err)
			if !ok || refused.Condition != tc.want || refused.CurrentVersion != 1 {
				t.Fatalf("AddConditional = %v, want %s refused at version 1", err, tc.want)
			}
			if h.store.hook != nil || h.store.missed != 1 {
				t.Fatalf("hook pending = %v, missed batches = %d; want the first commit to miss its guard", h.store.hook != nil, h.store.missed)
			}
			h.wantActive(t, "other")
			h.wantStored(t, factorrecord.PrimaryKey("mine"), false)
		})
		t.Run(name+" held", func(t *testing.T) {
			h := newRecordHarness(t)
			got, err := h.first.AddConditional(ctx, recordUser, fido2Factor("mine", recordUser, []byte("k-mine")), tc.cond)
			if err != nil {
				t.Fatalf("AddConditional: %v", err)
			}
			if set, _ := h.set(t); got != set.Version || got != 1 {
				t.Fatalf("returned version %d, stored version %d, want 1", got, set.Version)
			}
			h.wantActive(t, "mine")
		})
	}

	t.Run("planned directly", func(t *testing.T) {
		h := newRecordHarness(t)
		h.add(t, fido2Factor("held", recordUser, []byte("k-held")))
		set, raw := h.set(t)

		f := fido2Factor("next", recordUser, []byte("k-next"))
		data := []byte(`{"id":"next"}`)
		if err := h.kv.Put(ctx, factorrecord.PrimaryKey("next"), data); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if _, err := factorrecord.PlanEnrollment(ctx, h.kv, f, data, &auth.FactorAddCondition{NoActiveOfType: true}, time.Now()); !errors.Is(err, auth.ErrFactorConditionFailed) {
			t.Fatalf("PlanEnrollment with a failing condition = %v, want ErrFactorConditionFailed", err)
		}
		plan, err := factorrecord.PlanEnrollment(ctx, h.kv, f, data, &auth.FactorAddCondition{ExpectedVersion: version(set.Version)}, time.Now())
		if err != nil {
			t.Fatalf("PlanEnrollment: %v", err)
		}
		if plan.SetVersion != set.Version+1 {
			t.Fatalf("SetVersion = %d, want %d", plan.SetVersion, set.Version+1)
		}
		wantGuard(t, plan, factorrecord.SetKey(recordUser), raw)
	})
}

// wantGuard checks that plan guards key once, on exactly value.
func wantGuard(t *testing.T, plan *factorrecord.Plan, key string, value []byte) {
	t.Helper()
	var guards []kvstore.Guard
	for _, g := range plan.Guards {
		if g.Key == key {
			guards = append(guards, g)
		}
	}
	if len(guards) != 1 || !bytes.Equal(guards[0].Value, value) {
		t.Fatalf("guards on %s = %v, want one on the stored bytes", key, guards)
	}
}

func TestFactorRecord_RemovalDecidedOnGuardedSet(t *testing.T) {
	ctx := context.Background()
	deactivated := userStateCall{userID: recordUser, active: false}

	t.Run("delete finds the factor became the last", func(t *testing.T) {
		h := newRecordHarness(t)
		one, two := recordFactor("one"), recordFactor("two")
		h.add(t, one, two)
		h.store.hook = func() {
			if err := h.second.Delete(ctx, "two", false); err != nil {
				t.Errorf("Delete two: %v", err)
			}
		}

		if err := h.first.Delete(ctx, "one", false); !errors.Is(err, auth.ErrLastFactor) {
			t.Fatalf("Delete = %v, want ErrLastFactor", err)
		}
		if h.store.hook != nil || h.store.missed != 1 {
			t.Fatalf("hook pending = %v, missed batches = %d; want the first commit to miss its guard", h.store.hook != nil, h.store.missed)
		}
		h.wantStored(t, factorrecord.PrimaryKey("one"), true)
		h.wantActive(t, "one")
		h.wantUserStateCalls(t)

		if err := h.first.Delete(ctx, "one", true); err != nil {
			t.Fatalf("Delete with force: %v", err)
		}
		if got := h.keys(t); !slices.Equal(got, []string{factorrecord.SetKey(recordUser)}) {
			t.Fatalf("keys after Delete = %v, want the factor set only", got)
		}
		h.wantUserStateCalls(t, deactivated)
	})

	t.Run("remove and delete of a revoked factor", func(t *testing.T) {
		h := newRecordHarness(t)
		h.add(t, recordFactor("only"))
		if err := h.first.Remove(ctx, "only", false); !errors.Is(err, auth.ErrLastFactor) {
			t.Fatalf("Remove = %v, want ErrLastFactor", err)
		}
		h.wantUserStateCalls(t)
		if err := h.first.Remove(ctx, "only", true); err != nil {
			t.Fatalf("Remove with force: %v", err)
		}
		h.wantUserStateCalls(t, deactivated)
		h.wantActive(t)
		if f, err := h.first.Get(ctx, "only"); err != nil || f.RevokedAt == nil {
			t.Fatalf("Get after Remove = %v, %v; want a revoked factor", f, err)
		}
		if err := h.first.Delete(ctx, "only", true); !errors.Is(err, auth.ErrFactorRevoked) {
			t.Fatalf("Delete of a revoked factor = %v, want ErrFactorRevoked", err)
		}
	})

	t.Run("purge", func(t *testing.T) {
		h := newRecordHarness(t)
		h.add(t, recordFactor("active"), recordFactor("revoked"))
		if err := h.first.Remove(ctx, "revoked", false); err != nil {
			t.Fatalf("Remove: %v", err)
		}
		if n, err := h.first.(UserAuthFactorPurger).Purge(ctx, recordUser); err != nil || n != 2 {
			t.Fatalf("Purge = %d, %v; want 2", n, err)
		}
		if got := h.keys(t); !slices.Equal(got, []string{factorrecord.SetKey(recordUser)}) {
			t.Fatalf("keys after Purge = %v, want the factor set only", got)
		}
		h.wantUserStateCalls(t)
	})

	t.Run("planned directly", func(t *testing.T) {
		h := newRecordHarness(t)
		h.add(t, recordFactor("only"))
		if _, err := factorrecord.PlanDelete(ctx, h.kv, "only", true, recordUser+1, time.Now()); !errors.Is(err, auth.ErrFactorNotFound) {
			t.Fatalf("PlanDelete for another account = %v, want ErrFactorNotFound", err)
		}
		plan, err := factorrecord.PlanRemoval(ctx, h.kv, "only", true, 0, time.Now())
		if err != nil {
			t.Fatalf("PlanRemoval: %v", err)
		}
		if !plan.Last || len(plan.Guards) != 2 {
			t.Fatalf("Last = %v with %d guards, want the last factor under two guards", plan.Last, len(plan.Guards))
		}
		primary, err := h.kv.Get(ctx, factorrecord.PrimaryKey("only"))
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		_, raw := h.set(t)
		wantGuard(t, plan, factorrecord.PrimaryKey("only"), primary)
		wantGuard(t, plan, factorrecord.SetKey(recordUser), raw)
	})
}

var errRecordRead = errors.New("read failed")

// failNthReadStore fails the read, Get or List, that brings left to zero.
type failNthReadStore struct {
	*kvstoretest.GuardedMemoryStore
	left int
}

func (s *failNthReadStore) fail() bool {
	s.left--
	return s.left == 0
}

func (s *failNthReadStore) Get(ctx context.Context, key string) ([]byte, error) {
	if s.fail() {
		return nil, errRecordRead
	}
	return s.GuardedMemoryStore.Get(ctx, key)
}

func (s *failNthReadStore) List(ctx context.Context, prefix string) ([]string, error) {
	if s.fail() {
		return nil, errRecordRead
	}
	return s.GuardedMemoryStore.List(ctx, prefix)
}

// A decision about a factor is taken on records that were read. Whichever read
// fails, the call fails: Delete, Remove and Rotate then leave the factor as it
// was, and a Purge that is called again finishes the account.
func TestFactorRecord_FailedReadFailsTheCall(t *testing.T) {
	ctx := context.Background()
	for name, op := range map[string]func(svc UserAuthFactorServicer) error{
		"delete": func(svc UserAuthFactorServicer) error { return svc.Delete(ctx, "one", false) },
		"remove": func(svc UserAuthFactorServicer) error { return svc.Remove(ctx, "one", false) },
		"rotate": func(svc UserAuthFactorServicer) error { return svc.Rotate(ctx, "one", recordFactor("three")) },
		"purge": func(svc UserAuthFactorServicer) error {
			_, err := svc.(UserAuthFactorPurger).Purge(ctx, recordUser)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			const maxReads = 100
			first := 1
			if name == "rotate" {
				// The old factor and the two lookup entries are read once
				// before the batch is planned; the plan reads them again.
				first = 4
			}
			for n := first; n <= maxReads; n++ {
				h := newRecordHarness(t)
				h.add(t, recordFactor("one"), recordFactor("two"))
				before := h.keys(t)
				_, setBefore := h.set(t)

				store := &failNthReadStore{GuardedMemoryStore: h.kv, left: n}
				err := op(newFactorSetService(t, store))
				if err == nil {
					if store.left <= 0 {
						t.Fatalf("the call succeeded with read %d failed", n)
					}
					return // the call makes fewer than n reads
				}
				if !errors.Is(err, errRecordRead) {
					t.Fatalf("read %d failed: %v, want the read error", n, err)
				}
				if name == "purge" {
					if err := op(h.second); err != nil {
						t.Fatalf("purge again after read %d failed: %v", n, err)
					}
					if got := h.keys(t); !slices.Equal(got, []string{factorrecord.SetKey(recordUser)}) {
						t.Fatalf("keys after the second purge = %v, want the factor set only", got)
					}
					continue
				}
				if got := h.keys(t); !slices.Equal(got, before) {
					t.Fatalf("read %d failed: keys = %v, want %v", n, got, before)
				}
				if _, set := h.set(t); !bytes.Equal(set, setBefore) {
					t.Fatalf("read %d failed: set = %s, want %s", n, set, setBefore)
				}
			}
			t.Fatalf("the call still failed after %d reads", maxReads)
		})
	}
}

// A user-index entry can outlive its factor. A purge finds the entry, has no
// record to delete for it, and drops the entry all the same.
func TestFactorRecord_PurgeDropsStaleIndexEntry(t *testing.T) {
	ctx := context.Background()
	h := newRecordHarness(t)
	h.add(t, recordFactor("one"))
	if err := h.kv.Put(ctx, factorrecord.UserIndexKey(recordUser, "ghost"), []byte("ghost")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if n, err := h.first.(UserAuthFactorPurger).Purge(ctx, recordUser); err != nil || n != 1 {
		t.Fatalf("Purge = %d, %v; want the one stored factor", n, err)
	}
	if got := h.keys(t); !slices.Equal(got, []string{factorrecord.SetKey(recordUser)}) {
		t.Fatalf("keys after Purge = %v, want the factor set only", got)
	}
}
