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
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/factorrecord"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

const userID = uint64(7)

var errRead = errors.New("read failed")

// faultReader fails the read of one key, or every List.
type faultReader struct {
	factorrecord.Reader
	getKey   string
	failList bool
}

func (r faultReader) Get(ctx context.Context, key string) ([]byte, error) {
	if key == r.getKey {
		return nil, errRead
	}
	return r.Reader.Get(ctx, key)
}

func (r faultReader) List(ctx context.Context, prefix string) ([]string, error) {
	if r.failList {
		return nil, errRead
	}
	return r.Reader.List(ctx, prefix)
}

func newFactor(id string) *auth.AuthFactor {
	return &auth.AuthFactor{
		ID:             id,
		UserID:         userID,
		Type:           auth.AuthFactorMTLS,
		Credential:     []byte("cert-" + id),
		SPKICredential: []byte("spki-" + id),
	}
}

func put(t *testing.T, kv *kvstoretest.GuardedMemoryStore, key string, value []byte) {
	t.Helper()
	if err := kv.Put(context.Background(), key, value); err != nil {
		t.Fatalf("Put %s: %v", key, err)
	}
}

func marshal(t *testing.T, v any) []byte {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return data
}

// reserve writes f's primary record alone and returns its bytes.
func reserve(t *testing.T, kv *kvstoretest.GuardedMemoryStore, f *auth.AuthFactor) []byte {
	t.Helper()
	data := marshal(t, f)
	put(t, kv, factorrecord.PrimaryKey(f.ID), data)
	return data
}

func commit(t *testing.T, kv *kvstoretest.GuardedMemoryStore, plan *factorrecord.Plan) {
	t.Helper()
	applied, err := kv.PutAllIfAllUnchanged(context.Background(), plan.Guards, plan.Writes)
	if err != nil || !applied {
		t.Fatalf("commit = %v, %v; want applied", applied, err)
	}
}

// enroll plans and commits each factor.
func enroll(t *testing.T, kv *kvstoretest.GuardedMemoryStore, factors ...*auth.AuthFactor) {
	t.Helper()
	for _, f := range factors {
		plan, err := factorrecord.PlanEnrollment(context.Background(), kv, f, reserve(t, kv, f), nil, time.Now())
		if err != nil {
			t.Fatalf("PlanEnrollment %s: %v", f.ID, err)
		}
		commit(t, kv, plan)
	}
}

func seal(t *testing.T, kv *kvstoretest.GuardedMemoryStore) {
	t.Helper()
	set, _, err := factorrecord.ReadSet(context.Background(), kv, userID)
	if err != nil {
		t.Fatalf("ReadSet: %v", err)
	}
	set.Sealed = true
	put(t, kv, factorrecord.SetKey(userID), marshal(t, set))
}

func storedSet(t *testing.T, kv *kvstoretest.GuardedMemoryStore) *factorrecord.Set {
	t.Helper()
	set, _, err := factorrecord.ReadSet(context.Background(), kv, userID)
	if err != nil {
		t.Fatalf("ReadSet: %v", err)
	}
	return set
}

func activeIDs(set *factorrecord.Set) []string {
	return slices.Sorted(maps.Keys(set.Active))
}

func TestKeys(t *testing.T) {
	f := newFactor("f")
	user, credential, spki := "__sys:auth/users/7/factors/f",
		"__sys:auth/lookup/mtls/"+auth.CredentialKeyHex(f.Credential),
		"__sys:auth/lookup/mtls/"+auth.CredentialKeyHex(f.SPKICredential)

	for want, got := range map[string]string{
		"__sys:auth/factors/f":        factorrecord.PrimaryKey("f"),
		"__sys:auth/factorsets/7":     factorrecord.SetKey(userID),
		"__sys:auth/users/7/factors/": factorrecord.UserIndexPrefix(userID),
		user:                          factorrecord.UserIndexKey(userID, "f"),
		credential:                    factorrecord.LookupKey(f.Type, f.Credential),
	} {
		if got != want {
			t.Errorf("key = %q, want %q", got, want)
		}
	}

	if got, want := factorrecord.IndexKeys(f), []string{user, credential, spki}; !slices.Equal(got, want) {
		t.Errorf("IndexKeys = %v, want %v", got, want)
	}
	f.SPKICredential = f.Credential
	if got, want := factorrecord.IndexKeys(f), []string{user, credential}; !slices.Equal(got, want) {
		t.Errorf("IndexKeys with one digest = %v, want %v", got, want)
	}
	f.SPKICredential = nil
	if got, want := factorrecord.IndexKeys(f), []string{user, credential}; !slices.Equal(got, want) {
		t.Errorf("IndexKeys without an SPKI = %v, want %v", got, want)
	}
}

func TestSetErrors(t *testing.T) {
	sealed := &factorrecord.SetSealedError{UserID: userID}
	if !errors.Is(sealed, factorrecord.ErrSetSealed) ||
		sealed.Error() != "service: factor set of user 7 is sealed: the account is being deleted" {
		t.Errorf("SetSealedError = %q", sealed)
	}
	decode := &factorrecord.SetDecodeError{Key: "k", Err: errRead}
	if !errors.Is(decode, errRead) || decode.Error() != "service: decode k: read failed" {
		t.Errorf("SetDecodeError = %q", decode)
	}
}

func TestReadSet(t *testing.T) {
	ctx := context.Background()
	kv := kvstoretest.NewGuardedMemoryStore()

	set, raw, err := factorrecord.ReadSet(ctx, kv, userID)
	if err != nil || raw != nil || set.Version != 0 || len(set.Active) != 0 {
		t.Fatalf("absent set = %+v, %q, %v; want version 0 and nil bytes", set, raw, err)
	}

	stored := []byte(`{"version":3,"active":{"f":"mtls"},"sealed":true}`)
	put(t, kv, factorrecord.SetKey(userID), stored)
	set, raw, err = factorrecord.ReadSet(ctx, kv, userID)
	if err != nil || string(raw) != string(stored) {
		t.Fatalf("ReadSet = %q, %v; want the stored bytes", raw, err)
	}
	if set.Version != 3 || !set.Sealed || set.Active["f"] != auth.AuthFactorMTLS {
		t.Fatalf("set = %+v", set)
	}

	put(t, kv, factorrecord.SetKey(userID), []byte("{not json"))
	_, _, err = factorrecord.ReadSet(ctx, kv, userID)
	if decode, ok := errors.AsType[*factorrecord.SetDecodeError](err); !ok || decode.Key != factorrecord.SetKey(userID) {
		t.Fatalf("undecodable set = %v, want a SetDecodeError naming it", err)
	}
	if _, _, err := factorrecord.ReadSet(ctx, faultReader{Reader: kv, getKey: factorrecord.SetKey(userID)}, userID); !errors.Is(err, errRead) {
		t.Fatalf("failed read = %v, want it returned", err)
	}
}

func TestLiveSet(t *testing.T) {
	ctx := context.Background()
	kv := kvstoretest.NewGuardedMemoryStore()
	now := time.Now()

	named, indexed, revoked, foreign := newFactor("named"), newFactor("indexed"), newFactor("revoked"), newFactor("foreign")
	revoked.RevokedAt = &now
	foreign.UserID = userID + 1
	for _, f := range []*auth.AuthFactor{named, indexed, revoked, foreign} {
		reserve(t, kv, f)
	}
	for _, id := range []string{"indexed", "revoked", "foreign"} {
		put(t, kv, factorrecord.UserIndexKey(userID, id), []byte(id))
	}
	set := &factorrecord.Set{Active: map[string]auth.AuthFactorType{"named": named.Type, "gone": named.Type}}
	if err := factorrecord.LiveSet(ctx, kv, userID, set, time.Now()); err != nil {
		t.Fatalf("LiveSet: %v", err)
	}
	if got := activeIDs(set); !slices.Equal(got, []string{"indexed", "named"}) {
		t.Fatalf("active = %v, want the named and the indexed factor", got)
	}

	if err := factorrecord.LiveSet(ctx, faultReader{Reader: kv, failList: true}, userID, set, time.Now()); !errors.Is(err, errRead) {
		t.Fatalf("failed list = %v, want it returned", err)
	}
	if err := factorrecord.LiveSet(ctx, faultReader{Reader: kv, getKey: factorrecord.PrimaryKey("named")}, userID, set, time.Now()); !errors.Is(err, errRead) {
		t.Fatalf("failed primary read = %v, want it returned", err)
	}
	put(t, kv, factorrecord.PrimaryKey("named"), []byte("{not json"))
	err := factorrecord.LiveSet(ctx, kv, userID, set, time.Now())
	if decode, ok := errors.AsType[*factorrecord.SetDecodeError](err); !ok || decode.Key != factorrecord.PrimaryKey("named") {
		t.Fatalf("undecodable primary = %v, want a SetDecodeError naming it", err)
	}
}

func TestCheckCondition(t *testing.T) {
	set := &factorrecord.Set{Version: 4, Active: map[string]auth.AuthFactorType{
		"b": auth.AuthFactorMTLS, "a": auth.AuthFactorMTLS, "c": auth.AuthFactorPIV,
	}}
	three, four := uint64(3), uint64(4)

	for name, cond := range map[string]auth.FactorAddCondition{
		"none":            {},
		"current version": {ExpectedVersion: &four},
	} {
		if err := factorrecord.CheckCondition(set, userID, auth.AuthFactorMTLS, cond); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := factorrecord.CheckCondition(set, userID, auth.AuthFactorFIDO2, auth.FactorAddCondition{NoActiveOfType: true}); err != nil {
		t.Errorf("no active fido2: %v", err)
	}

	err := factorrecord.CheckCondition(set, userID, auth.AuthFactorMTLS, auth.FactorAddCondition{ExpectedVersion: &three, NoActiveOfType: true})
	failed, ok := errors.AsType[*auth.FactorConditionFailedError](err)
	if !ok || failed.Condition != auth.FactorConditionExpectedVersion || failed.ExpectedVersion != 3 || failed.CurrentVersion != 4 {
		t.Errorf("stale version = %+v", err)
	}
	err = factorrecord.CheckCondition(set, userID, auth.AuthFactorMTLS, auth.FactorAddCondition{NoActiveOfType: true})
	failed, ok = errors.AsType[*auth.FactorConditionFailedError](err)
	if !ok || failed.Condition != auth.FactorConditionNoActiveOfType || failed.ExistingFactorID != "a" || failed.UserID != userID {
		t.Errorf("held type = %+v, want the first held factor named", err)
	}
}

func TestPlanEnrollment(t *testing.T) {
	ctx := context.Background()
	kv := kvstoretest.NewGuardedMemoryStore()
	f := newFactor("f")
	data := reserve(t, kv, f)

	plan, err := factorrecord.PlanEnrollment(ctx, kv, f, data, &auth.FactorAddCondition{NoActiveOfType: true}, time.Now())
	if err != nil {
		t.Fatalf("PlanEnrollment: %v", err)
	}
	if plan.Factor != f || plan.SetVersion != 1 || plan.Last {
		t.Fatalf("plan = %+v", plan)
	}
	absent := append([]string{factorrecord.SetKey(userID)}, factorrecord.IndexKeys(f)...)
	if len(plan.Guards) != len(absent)+1 || len(plan.Writes) != len(absent) {
		t.Fatalf("%d guards and %d writes, want %d and %d", len(plan.Guards), len(plan.Writes), len(absent)+1, len(absent))
	}
	for _, g := range plan.Guards {
		if g.Key == factorrecord.PrimaryKey("f") {
			if string(g.Value) != string(data) {
				t.Errorf("primary guarded on %q, want the reserved bytes", g.Value)
			}
		} else if !slices.Contains(absent, g.Key) || g.Value != nil {
			t.Errorf("guard %s = %q, want an absent planned key", g.Key, g.Value)
		}
	}
	commit(t, kv, plan)
	if set := storedSet(t, kv); set.Version != 1 || !slices.Equal(activeIDs(set), []string{"f"}) {
		t.Fatalf("stored set = %+v", set)
	}
	if applied, err := kv.PutAllIfAllUnchanged(ctx, plan.Guards, plan.Writes); err != nil || applied {
		t.Fatalf("second commit of one plan = %v, %v; want a missed guard", applied, err)
	}
}

func TestPlanEnrollment_Refused(t *testing.T) {
	ctx := context.Background()
	kv := kvstoretest.NewGuardedMemoryStore()
	enroll(t, kv, newFactor("held"))
	f := newFactor("f")
	data := reserve(t, kv, f)
	plan := func(r factorrecord.Reader, f *auth.AuthFactor, data []byte, cond *auth.FactorAddCondition) error {
		t.Helper()
		got, err := factorrecord.PlanEnrollment(ctx, r, f, data, cond, time.Now())
		if (got == nil) != (err != nil) {
			t.Fatalf("PlanEnrollment = %v, %v; want a plan or an error", got, err)
		}
		return err
	}

	if err := plan(kv, f, []byte("other"), nil); !errors.Is(err, auth.ErrFactorNotFound) {
		t.Errorf("changed primary = %v, want ErrFactorNotFound", err)
	}
	if err := plan(kv, f, data, &auth.FactorAddCondition{NoActiveOfType: true}); !errors.Is(err, auth.ErrFactorConditionFailed) {
		t.Errorf("held type = %v, want ErrFactorConditionFailed", err)
	}
	for name, r := range map[string]factorrecord.Reader{
		"primary":    faultReader{Reader: kv, getKey: factorrecord.PrimaryKey("f")},
		"index":      faultReader{Reader: kv, getKey: factorrecord.UserIndexKey(userID, "f")},
		"set":        faultReader{Reader: kv, getKey: factorrecord.SetKey(userID)},
		"membership": faultReader{Reader: kv, failList: true},
	} {
		if err := plan(r, f, data, nil); !errors.Is(err, errRead) {
			t.Errorf("failed %s read = %v, want it returned", name, err)
		}
	}

	taken := newFactor("taken")
	taken.SPKICredential = newFactor("held").SPKICredential
	err := plan(kv, taken, reserve(t, kv, taken), nil)
	if exists, ok := errors.AsType[*auth.FactorAlreadyExistsError](err); !ok || exists.FactorID != "held" {
		t.Errorf("claimed index = %v, want FactorAlreadyExistsError naming held", err)
	}

	seal(t, kv)
	err = plan(kv, f, data, nil)
	if sealed, ok := errors.AsType[*factorrecord.SetSealedError](err); !ok || sealed.UserID != userID {
		t.Errorf("sealed set = %v, want SetSealedError", err)
	}
}

func TestPlanRemoval(t *testing.T) {
	ctx := context.Background()
	kv := kvstoretest.NewGuardedMemoryStore()
	enroll(t, kv, newFactor("one"), newFactor("two"))

	plan, err := factorrecord.PlanRemoval(ctx, kv, "one", false, 0, time.Now())
	if err != nil {
		t.Fatalf("PlanRemoval: %v", err)
	}
	if plan.Last || plan.SetVersion != 3 || plan.Factor.ID != "one" || len(plan.Guards) != 2 || len(plan.Writes) != 1 {
		t.Fatalf("plan = %+v", plan)
	}
	now := time.Now()
	plan.Factor.RevokedAt = &now
	plan.Writes = append(plan.Writes, kvstore.KV{Key: factorrecord.PrimaryKey("one"), Value: marshal(t, plan.Factor)})
	commit(t, kv, plan)
	if got := activeIDs(storedSet(t, kv)); !slices.Equal(got, []string{"two"}) {
		t.Fatalf("active = %v, want two", got)
	}

	if _, err := factorrecord.PlanRemoval(ctx, kv, "one", true, 0, time.Now()); !errors.Is(err, auth.ErrFactorRevoked) {
		t.Errorf("revoked factor = %v, want ErrFactorRevoked", err)
	}
	if _, err := factorrecord.PlanRemoval(ctx, kv, "gone", true, 0, time.Now()); !errors.Is(err, auth.ErrFactorNotFound) {
		t.Errorf("absent factor = %v, want ErrFactorNotFound", err)
	}
	if _, err := factorrecord.PlanRemoval(ctx, kv, "two", false, 0, time.Now()); !errors.Is(err, auth.ErrLastFactor) {
		t.Errorf("last factor = %v, want ErrLastFactor", err)
	}
	if plan, err := factorrecord.PlanRemoval(ctx, kv, "two", true, 0, time.Now()); err != nil || !plan.Last {
		t.Errorf("last factor with force = %+v, %v; want Last", plan, err)
	}

	seal(t, kv)
	for _, id := range []string{"one", "two"} {
		if plan, err := factorrecord.PlanRemoval(ctx, kv, id, false, userID, time.Now()); err != nil || plan.Last {
			t.Errorf("purge of %s = %+v, %v; want a plan that is not Last", id, plan, err)
		}
	}
	if _, err := factorrecord.PlanRemoval(ctx, kv, "two", true, userID+1, time.Now()); !errors.Is(err, auth.ErrFactorNotFound) {
		t.Errorf("another account's factor = %v, want ErrFactorNotFound", err)
	}

	for name, r := range map[string]factorrecord.Reader{
		"primary":    faultReader{Reader: kv, getKey: factorrecord.PrimaryKey("two")},
		"set":        faultReader{Reader: kv, getKey: factorrecord.SetKey(userID)},
		"membership": faultReader{Reader: kv, failList: true},
	} {
		if _, err := factorrecord.PlanRemoval(ctx, r, "two", true, 0, time.Now()); !errors.Is(err, errRead) {
			t.Errorf("failed %s read = %v, want it returned", name, err)
		}
	}
	put(t, kv, factorrecord.PrimaryKey("bad"), []byte("{not json"))
	if _, err := factorrecord.PlanRemoval(ctx, kv, "bad", true, 0, time.Now()); !errors.Is(err, auth.ErrInvalidFactor) {
		t.Errorf("undecodable primary = %v, want ErrInvalidFactor", err)
	}
}

func TestPlanDelete(t *testing.T) {
	ctx := context.Background()
	kv := kvstoretest.NewGuardedMemoryStore()
	f := newFactor("f")
	enroll(t, kv, f)

	if _, err := factorrecord.PlanDelete(ctx, kv, "f", false, 0, time.Now()); !errors.Is(err, auth.ErrLastFactor) {
		t.Fatalf("last factor = %v, want ErrLastFactor", err)
	}
	spki := factorrecord.LookupKey(f.Type, f.SPKICredential)
	if _, err := factorrecord.PlanDelete(ctx, faultReader{Reader: kv, getKey: spki}, "f", true, 0, time.Now()); !errors.Is(err, errRead) {
		t.Fatalf("failed index read = %v, want it returned", err)
	}

	// An index entry another factor owns is guarded and kept, and one that is
	// already gone is guarded absent.
	put(t, kv, spki, []byte("other"))
	if err := kv.Delete(ctx, factorrecord.UserIndexKey(userID, "f")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	plan, err := factorrecord.PlanDelete(ctx, kv, "f", true, 0, time.Now())
	if err != nil {
		t.Fatalf("PlanDelete: %v", err)
	}
	if !plan.Last || len(plan.Guards) != 5 {
		t.Fatalf("Last = %v with %d guards, want the last factor under five", plan.Last, len(plan.Guards))
	}
	commit(t, kv, plan)
	keys, err := kv.List(ctx, "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	slices.Sort(keys)
	if want := []string{factorrecord.SetKey(userID), spki}; !slices.Equal(keys, want) {
		t.Fatalf("keys after the delete = %v, want %v", keys, want)
	}
}
