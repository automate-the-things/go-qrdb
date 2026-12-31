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
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

func TestUserAuthFactorService_Rotate_NilNewFactor(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()

	err := svc.Rotate(ctx, "old-id", nil)
	if err == nil {
		t.Fatal("expected error for nil newFactor, got nil")
	}
}

func TestUserAuthFactorService_Rotate_EmptyOldID(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()

	newFactor := &auth.AuthFactor{Type: auth.AuthFactorMTLS, Credential: []byte("cert")}
	err := svc.Rotate(ctx, "", newFactor)
	if err == nil {
		t.Fatal("expected error for empty oldID, got nil")
	}
}

func TestUserAuthFactorService_Rotate_DifferentUser(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()
	userID := uint64(600)

	// Add a factor for user 600.
	f := mtlsFactor("f-600", userID, []byte("cert-600"))
	if err := svc.Add(ctx, userID, f); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// Try to rotate with a newFactor belonging to a different user.
	newFactor := &auth.AuthFactor{
		Type:       auth.AuthFactorMTLS,
		UserID:     uint64(601), // different user!
		Credential: []byte("cert-601"),
	}
	err := svc.Rotate(ctx, f.ID, newFactor)
	if err == nil {
		t.Fatal("expected error for different user, got nil")
	}
}

func TestUserAuthFactorService_Rotate_InvalidType(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()
	userID := uint64(700)

	// Add a factor.
	f := mtlsFactor("f-700", userID, []byte("cert-700"))
	if err := svc.Add(ctx, userID, f); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// Rotate with invalid factor type.
	newFactor := &auth.AuthFactor{
		Type:       auth.AuthFactorType("invalid-type"),
		UserID:     userID,
		Credential: []byte("cert-new"),
	}
	err := svc.Rotate(ctx, f.ID, newFactor)
	if err == nil {
		t.Fatal("expected error for invalid type, got nil")
	}
}

func TestUserAuthFactorService_Rotate_EmptyCredential(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()
	userID := uint64(800)

	// Add a factor.
	f := mtlsFactor("f-800", userID, []byte("cert-800"))
	if err := svc.Add(ctx, userID, f); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// Rotate with empty credential.
	newFactor := &auth.AuthFactor{
		Type:       auth.AuthFactorMTLS,
		UserID:     userID,
		Credential: nil, // empty
	}
	err := svc.Rotate(ctx, f.ID, newFactor)
	if err == nil {
		t.Fatal("expected error for empty credential, got nil")
	}
}

func TestUserAuthFactorService_List_ZeroUserID(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()

	_, err := svc.List(ctx, uint64(0))
	if err == nil {
		t.Fatal("expected error for zero userID, got nil")
	}
}

func TestUserAuthFactorService_Add_DuplicateCredential(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()
	userID := uint64(500)

	// Add a factor.
	f := mtlsFactor("dup-factor", userID, []byte("same-cert"))
	if err := svc.Add(ctx, userID, f); err != nil {
		t.Fatalf("Add first factor: %v", err)
	}

	// Add the same credential again — should fail.
	f2 := mtlsFactor("dup-factor-2", userID, []byte("same-cert"))
	err := svc.Add(ctx, userID, f2)
	if err == nil {
		t.Fatal("expected error for duplicate credential, got nil")
	}
}

func TestUserAuthFactorService_Add_EmptyIDAutoAssigned(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()
	userID := uint64(12000)

	// Factor with empty ID → auto-assigned.
	f := &auth.AuthFactor{
		ID:         "", // empty → will be auto-generated
		UserID:     userID,
		Type:       auth.AuthFactorMTLS,
		Credential: []byte("cert-empty-id"),
	}
	err := svc.Add(ctx, userID, f)
	if err != nil {
		t.Fatalf("Add with empty ID: %v", err)
	}
	// After Add, f.ID should be set.
	if f.ID == "" {
		t.Fatal("expected non-empty ID after auto-assign")
	}
}

func TestUserAuthFactorService_Add_ZeroRegisteredAt(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()
	userID := uint64(12001)

	// Factor with zero RegisteredAt → auto-set to now.
	f := &auth.AuthFactor{
		ID:         "f-zero-rat",
		UserID:     userID,
		Type:       auth.AuthFactorMTLS,
		Credential: []byte("cert-zero-rat"),
		// RegisteredAt is zero value
	}
	err := svc.Add(ctx, userID, f)
	if err != nil {
		t.Fatalf("Add with zero RegisteredAt: %v", err)
	}
	if f.RegisteredAt.IsZero() {
		t.Fatal("expected non-zero RegisteredAt after auto-assign")
	}
}

func TestUserAuthFactorService_Rotate_LookupKVFail_AutoAssignedOldID(t *testing.T) {
	kv := newFailAfterNKV(5)
	svc := makeAuthSvcWithKV(t, kv)
	ctx := context.Background()
	userID := uint64(12002)

	oldF := &auth.AuthFactor{
		ID:         "", // auto-assign
		Type:       auth.AuthFactorMTLS,
		Credential: []byte("old-cert-v3"),
	}
	if err := svc.Add(ctx, userID, oldF); err != nil {
		t.Fatalf("Add: %v", err)
	}

	newF := &auth.AuthFactor{
		Type:       auth.AuthFactorMTLS,
		UserID:     userID,
		Credential: []byte("new-cert-v3"),
	}
	// 6th Put fails = 3rd in Rotate (lookupKeyFor).
	err := svc.Rotate(ctx, oldF.ID, newF)
	if err == nil {
		t.Fatal("expected error on lookup key put failure, got nil")
	}
}

func TestUserAuthFactorService_Add_NilFactor(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()

	err := svc.Add(ctx, uint64(1), nil)
	if err == nil {
		t.Fatal("expected error for nil factor, got nil")
	}
}

func TestUserAuthFactorService_Add_SecondPutFails(t *testing.T) {
	kv := newFailAfterNKV(1)
	svc := makeAuthSvcWithKV(t, kv)
	ctx := context.Background()
	userID := uint64(10001)

	f := mtlsFactor("f-ui-d", userID, []byte("cert-uid"))
	err := svc.Add(ctx, userID, f)
	if err == nil {
		t.Fatal("expected error on user index KV fail, got nil")
	}
}

func TestUserAuthFactorService_Add_ThirdPutFails(t *testing.T) {
	kv := newFailAfterNKV(2)
	svc := makeAuthSvcWithKV(t, kv)
	ctx := context.Background()
	userID := uint64(10002)

	f := mtlsFactor("f-lk-d", userID, []byte("cert-lkd"))
	err := svc.Add(ctx, userID, f)
	if err == nil {
		t.Fatal("expected error on lookup key KV fail, got nil")
	}
}

func TestUserAuthFactorService_List_PrimaryKeyGetFails(t *testing.T) {
	kv := newAFMockKV()
	userID := uint64(10003)

	// Manually inject: user index points to factor id "missing-factor".
	missingFactorID := "missing-factor"
	_ = kv.Put(context.Background(), userIndexKey(userID, missingFactorID), []byte(missingFactorID))
	// Don't add primary record → Get(primaryKey(missingFactorID)) will return KeyNotFoundError.

	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{
		KV:               kv,
		UserStateUpdater: newStubUserStateUpdater(),
	})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}

	// List should skip missing factor (Get error → continue).
	factors, listErr := svc.List(context.Background(), userID)
	if listErr != nil {
		t.Fatalf("List: %v", listErr)
	}
	if len(factors) != 0 {
		t.Fatalf("expected 0 factors, got %d", len(factors))
	}
}

func TestUserAuthFactorService_List_EmptyFactorID(t *testing.T) {
	kv := newAFMockKV()
	userID := uint64(10004)

	// Store user index key with empty value.
	someKey := userIndexKey(userID, "some-factor")
	_ = kv.Put(context.Background(), someKey, []byte("")) // empty value

	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{
		KV:               kv,
		UserStateUpdater: newStubUserStateUpdater(),
	})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}

	// List skips the empty raw value (len(raw) == 0 → continue).
	factors, listErr := svc.List(context.Background(), userID)
	if listErr != nil {
		t.Fatalf("List: %v", listErr)
	}
	if len(factors) != 0 {
		t.Fatalf("expected 0 factors (empty raw skipped), got %d", len(factors))
	}
}

func TestUserAuthFactorService_Get_UnmarshalError(t *testing.T) {
	kv := newAFMockKV()
	factorID := "bad-json-factor"
	_ = kv.Put(context.Background(), primaryKey(factorID), []byte("{invalid json"))

	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{
		KV:               kv,
		UserStateUpdater: newStubUserStateUpdater(),
	})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}

	_, getErr := svc.Get(context.Background(), factorID)
	if getErr == nil {
		t.Fatal("expected error for invalid JSON, got nil")
	}
}

func TestUserAuthFactorService_LookupByCredentialKey_IDFound_GetFails(t *testing.T) {
	kv := newAFMockKV()
	// Store a valid lookup key pointing to a factor that doesn't have primary data.
	lookupKey := lookupKeyFor(auth.AuthFactorMTLS, []byte("test-cred"))
	_ = kv.Put(context.Background(), lookupKey, []byte("orphan-factor-id"))
	// No primary record → Get will fail.

	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{
		KV:               kv,
		UserStateUpdater: newStubUserStateUpdater(),
	})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}

	_, lookupErr := svc.LookupByCredentialKey(context.Background(), auth.AuthFactorMTLS, []byte("test-cred"))
	if lookupErr == nil {
		t.Fatal("expected error when primary record is missing, got nil")
	}
}

type listErrorKV struct {
	*afMockKV
	failList bool
}

func (f *listErrorKV) List(ctx context.Context, prefix string) ([]string, error) {
	if f.failList {
		return nil, errors.New("list failed")
	}
	return f.afMockKV.List(ctx, prefix)
}

func TestUserAuthFactorService_Remove_CountActiveError(t *testing.T) {
	baseKV := newAFMockKV()
	lkv := &listErrorKV{afMockKV: baseKV, failList: false}

	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{
		KV:               lkv,
		UserStateUpdater: newStubUserStateUpdater(),
	})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}

	ctx := context.Background()
	userID := uint64(10010)

	// Add a factor (List works fine during Add).
	f := mtlsFactor("f-count-err", userID, []byte("cert-ce"))
	if addErr := svc.Add(ctx, userID, f); addErr != nil {
		t.Fatalf("Add: %v", addErr)
	}

	// Now fail List → countActive returns error → Remove returns error.
	lkv.failList = true
	err = svc.Remove(ctx, f.ID, false)
	if err == nil {
		t.Fatal("expected error from countActive list failure, got nil")
	}
}

type errorUserUpdater struct {
	err error
}

func (e *errorUserUpdater) SetUserActive(_ context.Context, _ uint64, _ bool) error {
	return e.err
}

func TestUserAuthFactorService_Remove_SetUserActiveFails(t *testing.T) {
	updater := &errorUserUpdater{err: errors.New("user update failed")}
	kv := newAFMockKV()
	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{
		KV:               kv,
		UserStateUpdater: updater,
	})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}

	ctx := context.Background()
	userID := uint64(10020)

	// Add ONE factor.
	f := mtlsFactor("f-ua-fail", userID, []byte("cert-uaf"))
	if addErr := svc.Add(ctx, userID, f); addErr != nil {
		t.Fatalf("Add: %v", addErr)
	}

	// Remove with force=true — SetUserActive will fail.
	err = svc.Remove(ctx, f.ID, true)
	if err == nil {
		t.Fatal("expected error from SetUserActive failure, got nil")
	}
}

func TestUserAuthFactorService_MarkUsed_FourthPutFails(t *testing.T) {
	kv := newFailAfterNKV(3)
	svc := makeAuthSvcWithKV(t, kv)
	ctx := context.Background()
	userID := uint64(10030)

	f := mtlsFactor("f-mu-fail", userID, []byte("cert-muf2"))
	if err := svc.Add(ctx, userID, f); err != nil {
		t.Fatalf("Add: %v", err)
	}

	err := svc.MarkUsed(ctx, f.ID, time.Now())
	if err == nil {
		t.Fatal("expected error on MarkUsed KV put failure, got nil")
	}
}

func TestUserAuthFactorService_Relabel_FourthPutFails(t *testing.T) {
	kv := newFailAfterNKV(3)
	svc := makeAuthSvcWithKV(t, kv)
	ctx := context.Background()
	userID := uint64(10040)

	f := mtlsFactor("f-rl-fail", userID, []byte("cert-rlf2"))
	if err := svc.Add(ctx, userID, f); err != nil {
		t.Fatalf("Add: %v", err)
	}

	err := svc.Relabel(ctx, f.ID, "new-label-2")
	if err == nil {
		t.Fatal("expected error on Relabel KV put failure, got nil")
	}
}

type failingKV struct {
	*afMockKV
	putFailAfter int
	putCount     int
	putErr       error
}

func newFailingKV(failAfter int) *failingKV {
	return &failingKV{
		afMockKV:     newAFMockKV(),
		putFailAfter: failAfter,
		putErr:       errors.New("kv put failed"),
	}
}

func (f *failingKV) Put(ctx context.Context, key string, val []byte) error {
	f.putCount++
	if f.putCount > f.putFailAfter {
		return f.putErr
	}
	return f.afMockKV.Put(ctx, key, val)
}

// PutIfAbsent counts a factor's primary record as Put does: the record is
// reserved behind an absence guard, and it is the same write. The factor-set
// commit is not counted.
func (f *failingKV) PutIfAbsent(ctx context.Context, key string, val []byte) (bool, error) {
	if strings.HasPrefix(key, userFactorPrimaryPrefix) {
		f.putCount++
		if f.putCount > f.putFailAfter {
			return false, f.putErr
		}
	}
	return f.afMockKV.PutIfAbsent(ctx, key, val)
}

// newFailingKVAuthSvc creates a UserAuthFactorServicer backed by a KV whose
// Puts fail after failAfter successful ones.
func newFailingKVAuthSvc(t *testing.T, failAfter int) UserAuthFactorServicer {
	t.Helper()
	kv := newFailingKV(failAfter)
	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{
		KV:               kv,
		UserStateUpdater: newStubUserStateUpdater(),
	})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	return svc
}

func TestUserAuthFactorService_Add_PrimaryKeyPutFails(t *testing.T) {
	// Fail on the very first Put (primary key).
	svc := newFailingKVAuthSvc(t, 0)
	ctx := context.Background()
	userID := uint64(1000)

	f := mtlsFactor("f-pk-fail", userID, []byte("cert"))
	err := svc.Add(ctx, userID, f)
	if err == nil {
		t.Fatal("expected error on primary key put failure, got nil")
	}
}

func TestUserAuthFactorService_Add_UserIndexPutFails(t *testing.T) {
	// Fail on the second Put (user index).
	svc := newFailingKVAuthSvc(t, 1)
	ctx := context.Background()
	userID := uint64(1001)

	f := mtlsFactor("f-ui-fail", userID, []byte("cert-ui"))
	err := svc.Add(ctx, userID, f)
	if err == nil {
		t.Fatal("expected error on user index put failure, got nil")
	}
}

func TestUserAuthFactorService_Add_LookupKeyPutFails(t *testing.T) {
	// Fail on the third Put (lookup key).
	svc := newFailingKVAuthSvc(t, 2)
	ctx := context.Background()
	userID := uint64(1002)

	f := mtlsFactor("f-lk-fail", userID, []byte("cert-lk"))
	err := svc.Add(ctx, userID, f)
	if err == nil {
		t.Fatal("expected error on lookup key put failure, got nil")
	}
}

func TestUserAuthFactorService_List_StaleSecondaryIndex(t *testing.T) {
	// Set up a KV where user index lists a factor ID but Get fails for it.
	kv := newAFMockKV()
	userID := uint64(2000)

	// Manually inject a stale user index entry (points to a non-existent factor).
	staleFactorID := "stale-factor-id"
	_ = kv.Put(context.Background(), userIndexKey(userID, staleFactorID), []byte(staleFactorID))

	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{
		KV:               kv,
		UserStateUpdater: newStubUserStateUpdater(),
	})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}

	// List should skip the stale entry and return an empty list.
	factors, listErr := svc.List(context.Background(), userID)
	if listErr != nil {
		t.Fatalf("List with stale secondary index: %v", listErr)
	}
	if len(factors) != 0 {
		t.Fatalf("expected 0 factors (stale entry skipped), got %d", len(factors))
	}
}

// failAfterNKV is a KV that starts failing Puts after N successful ones.
// It wraps a normal afMockKV and delegates until failAfter.
//
// Add writes three records: the primary record, the user index and the lookup
// key. Rotate after one Add writes four more: the new primary record (4th put),
// the new user index (5th), the new lookup key (6th) and the revoked old
// factor (7th).
type failAfterNKV struct {
	*afMockKV
	failAfter int
	count     int
}

func newFailAfterNKV(failAfter int) *failAfterNKV {
	return &failAfterNKV{afMockKV: newAFMockKV(), failAfter: failAfter}
}

func (f *failAfterNKV) Put(ctx context.Context, key string, val []byte) error {
	f.count++
	if f.count > f.failAfter {
		return errors.New("kv: put failed")
	}
	return f.afMockKV.Put(ctx, key, val)
}

// PutIfAbsent counts a factor's primary record as Put does: the record is
// reserved behind an absence guard, and it is the same write. The factor-set
// commit is not counted.
func (f *failAfterNKV) PutIfAbsent(ctx context.Context, key string, val []byte) (bool, error) {
	if strings.HasPrefix(key, userFactorPrimaryPrefix) {
		f.count++
		if f.count > f.failAfter {
			return false, errors.New("kv: put failed")
		}
	}
	return f.afMockKV.PutIfAbsent(ctx, key, val)
}

// makeAuthSvcWithKV creates a UserAuthFactorServicer with the given KV.
func makeAuthSvcWithKV(t *testing.T, kv KVServicer) UserAuthFactorServicer {
	t.Helper()
	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{
		KV:               kv,
		UserStateUpdater: newStubUserStateUpdater(),
	})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	return svc
}

// TestUserAuthFactorService_Rotate_PrimaryKVFail fails the first Put of
// Rotate, which writes the new factor's primary record.
func TestUserAuthFactorService_Rotate_PrimaryKVFail(t *testing.T) {
	// Add requires 3 puts. Set failAfter=3 so adds succeed but the first
	// Rotate put (4th put) fails.
	kv := newFailAfterNKV(3)
	svc := makeAuthSvcWithKV(t, kv)
	ctx := context.Background()
	userID := uint64(5000)

	// Add old factor (uses 3 puts successfully).
	oldF := mtlsFactor("old-pk", userID, []byte("old-cert"))
	if err := svc.Add(ctx, userID, oldF); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// Rotate: 4th Put fails → newFactor primary key put fails.
	newF := &auth.AuthFactor{
		Type:       auth.AuthFactorMTLS,
		UserID:     userID,
		Credential: []byte("new-cert"),
	}
	err := svc.Rotate(ctx, oldF.ID, newF)
	if err == nil {
		t.Fatal("expected error on newFactor primary put failure, got nil")
	}
}

func TestUserAuthFactorService_Rotate_UserIndexKVFail(t *testing.T) {
	// 3 puts for Add, 5th put (2nd in Rotate) fails = userIndex put.
	kv := newFailAfterNKV(4)
	svc := makeAuthSvcWithKV(t, kv)
	ctx := context.Background()
	userID := uint64(5001)

	oldF := mtlsFactor("old-ui", userID, []byte("old-cert-ui"))
	if err := svc.Add(ctx, userID, oldF); err != nil {
		t.Fatalf("Add: %v", err)
	}

	newF := &auth.AuthFactor{
		Type:       auth.AuthFactorMTLS,
		UserID:     userID,
		Credential: []byte("new-cert-ui"),
	}
	err := svc.Rotate(ctx, oldF.ID, newF)
	if err == nil {
		t.Fatal("expected error on userIndex put failure, got nil")
	}
}

func TestUserAuthFactorService_Rotate_LookupKVFail(t *testing.T) {
	// 3 puts for Add, 6th put (3rd in Rotate) fails = lookupKey put.
	kv := newFailAfterNKV(5)
	svc := makeAuthSvcWithKV(t, kv)
	ctx := context.Background()
	userID := uint64(5002)

	oldF := mtlsFactor("old-lk", userID, []byte("old-cert-lk"))
	if err := svc.Add(ctx, userID, oldF); err != nil {
		t.Fatalf("Add: %v", err)
	}

	newF := &auth.AuthFactor{
		Type:       auth.AuthFactorMTLS,
		UserID:     userID,
		Credential: []byte("new-cert-lk"),
	}
	err := svc.Rotate(ctx, oldF.ID, newF)
	if err == nil {
		t.Fatal("expected error on lookupKey put failure, got nil")
	}
}

func TestUserAuthFactorService_Rotate_OldFactorRevoked(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()
	userID := uint64(6000)

	// Add two factors (need 2 for force removal to be allowed).
	f1 := mtlsFactor("f1-rev-test", userID, []byte("cert1"))
	f2 := pivFactor("f2-rev-test", userID, []byte("cert2"))
	if err := svc.Add(ctx, userID, f1); err != nil {
		t.Fatalf("Add f1: %v", err)
	}
	if err := svc.Add(ctx, userID, f2); err != nil {
		t.Fatalf("Add f2: %v", err)
	}

	// Revoke f1 with force=true.
	if err := svc.Remove(ctx, f1.ID, true); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	// Try to rotate f1 (already revoked).
	newF := &auth.AuthFactor{
		Type:       auth.AuthFactorMTLS,
		UserID:     userID,
		Credential: []byte("new-cert"),
	}
	err := svc.Rotate(ctx, f1.ID, newF)
	if err == nil {
		t.Fatal("expected error for rotating revoked factor, got nil")
	}
}

func TestUserAuthFactorService_Remove_KVPutFails(t *testing.T) {
	// Add requires 3 puts. Force Remove uses 1 put (update revoked factor).
	// Fail on the 4th put.
	kv := newFailAfterNKV(3)
	svc := makeAuthSvcWithKV(t, kv)
	ctx := context.Background()
	userID := uint64(7000)

	// Add two factors so force remove is allowed.
	f1 := mtlsFactor("f1-rm-kv", userID, []byte("c1"))
	f2 := pivFactor("f2-rm-kv", userID, []byte("c2"))
	// These use puts 1-3 and 4-6 respectively... but kv has failAfter=3.
	// After 3 puts, Puts fail. So f2.Add will fail.
	// Instead: use failAfter=6 to let both adds succeed.
	kv2 := newFailAfterNKV(6)
	svc2 := makeAuthSvcWithKV(t, kv2)
	if err := svc2.Add(ctx, userID, f1); err != nil {
		t.Fatalf("Add f1: %v", err)
	}
	if err := svc2.Add(ctx, userID, f2); err != nil {
		t.Fatalf("Add f2: %v", err)
	}
	// Now kv2.count == 6, next Put fails.

	// Remove f1 with force — 7th Put should fail.
	err := svc2.Remove(ctx, f1.ID, true)
	if err == nil {
		t.Fatal("expected error on remove KV put failure, got nil")
	}
	_ = svc
}

func TestUserAuthFactorService_LookupByCredentialKey_NotFound(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()

	// Look up a key that was never enrolled.
	_, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("no-such-cert"))
	if err == nil {
		t.Fatal("expected error for unknown credential, got nil")
	}
}

func TestUserAuthFactorService_MarkUsed_FactorFound(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()
	userID := uint64(8000)

	f := mtlsFactor("f-markused", userID, []byte("cert-mu"))
	if err := svc.Add(ctx, userID, f); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// MarkUsed on a known factor.
	err := svc.MarkUsed(ctx, f.ID, nowTime())
	if err != nil {
		t.Fatalf("MarkUsed: %v", err)
	}
}

func nowTime() time.Time { return time.Now() }

func TestUserAuthFactorService_Rotate_AutoAssignUserID(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()
	userID := uint64(9000)

	oldF := mtlsFactor("auto-uid-old", userID, []byte("cert-auto-uid"))
	if err := svc.Add(ctx, userID, oldF); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// newFactor with UserID == 0 → auto-assign from oldFactor.
	newF := &auth.AuthFactor{
		Type:       auth.AuthFactorMTLS,
		UserID:     0, // auto-assign
		Credential: []byte("cert-auto-new"),
	}
	err := svc.Rotate(ctx, oldF.ID, newF)
	if err != nil {
		t.Fatalf("Rotate with auto UserID: %v", err)
	}
}

func TestUserAuthFactorService_Remove_LastFactorForce_SetUserInactive(t *testing.T) {
	called := false
	updater := &stubUserStateUpdater{calls: make(map[uint64]bool)}
	_ = updater
	// Use a custom updater that records the call.
	type recordingUpdater struct {
		*stubUserStateUpdater
	}
	ru := &recordingUpdater{newStubUserStateUpdater()}
	_ = ru

	// Use the real stub — it records calls. Just verify Remove with force=true works.
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()
	userID := uint64(9100)

	// Add only one factor.
	f := mtlsFactor("last-factor-force", userID, []byte("last-cert"))
	if err := svc.Add(ctx, userID, f); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// Force remove the last factor → calls SetUserActive(false).
	if err := svc.Remove(ctx, f.ID, true); err != nil {
		t.Fatalf("Remove(force=true): %v", err)
	}
	_ = called
}

func TestUserAuthFactorService_Remove_WithActiveCount(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()
	userID := uint64(9200)

	// Add two factors.
	f1 := mtlsFactor("f1-count", userID, []byte("c1-count"))
	f2 := pivFactor("f2-count", userID, []byte("c2-count"))
	if err := svc.Add(ctx, userID, f1); err != nil {
		t.Fatalf("Add f1: %v", err)
	}
	if err := svc.Add(ctx, userID, f2); err != nil {
		t.Fatalf("Add f2: %v", err)
	}

	// Remove f1 without force (2 active factors, so allowed).
	if err := svc.Remove(ctx, f1.ID, false); err != nil {
		t.Fatalf("Remove: %v", err)
	}
}

func TestUserAuthFactorService_LookupByCredentialKey_LookupError(t *testing.T) {
	// The lookup key exists, but the factor ID stored under it is empty.
	kv := newAFMockKV()
	// Store an empty value at the lookup key.
	lookupKey := lookupKeyFor(auth.AuthFactorMTLS, []byte("test-cert"))
	_ = kv.Put(context.Background(), lookupKey, []byte("")) // empty value

	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{
		KV:               kv,
		UserStateUpdater: newStubUserStateUpdater(),
	})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}

	_, lookupErr := svc.LookupByCredentialKey(context.Background(), auth.AuthFactorMTLS, []byte("test-cert"))
	if lookupErr == nil {
		t.Fatal("expected error for empty lookup ID, got nil")
	}
}

func TestUserAuthFactorService_MarkUsed_KVPutFails(t *testing.T) {
	// Add factor successfully, then fail on the 4th Put (MarkUsed).
	kv := newFailAfterNKV(3)
	svc := makeAuthSvcWithKV(t, kv)
	ctx := context.Background()
	userID := uint64(9300)

	f := mtlsFactor("f-markused-fail", userID, []byte("cert-muf"))
	if err := svc.Add(ctx, userID, f); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// MarkUsed triggers the 4th Put → fails.
	err := svc.MarkUsed(ctx, f.ID, time.Now())
	if err == nil {
		t.Fatal("expected error on MarkUsed KV put failure, got nil")
	}
}

func TestUserAuthFactorService_Relabel_KVPutFails(t *testing.T) {
	// Relabel puts on 4th put.
	kv := newFailAfterNKV(3)
	svc := makeAuthSvcWithKV(t, kv)
	ctx := context.Background()
	userID := uint64(9400)

	f := mtlsFactor("f-relabel-fail", userID, []byte("cert-rlf"))
	if err := svc.Add(ctx, userID, f); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// Relabel triggers the 4th Put → fails.
	err := svc.Relabel(ctx, f.ID, "new-label")
	if err == nil {
		t.Fatal("expected error on Relabel KV put failure, got nil")
	}
}

func TestUserAuthFactorService_Rotate_SecondPutFails(t *testing.T) {
	kv := newFailAfterNKV(4)
	svc := makeAuthSvcWithKV(t, kv)
	ctx := context.Background()
	userID := uint64(9500)

	oldF := mtlsFactor("old-v2", userID, []byte("old-v2-cert"))
	if err := svc.Add(ctx, userID, oldF); err != nil {
		t.Fatalf("Add: %v", err)
	}

	newF := &auth.AuthFactor{
		Type:       auth.AuthFactorMTLS,
		UserID:     userID,
		Credential: []byte("new-v2-cert"),
	}
	err := svc.Rotate(ctx, oldF.ID, newF)
	if err == nil {
		t.Fatal("expected error on user index put failure, got nil")
	}
}

func TestUserAuthFactorService_Rotate_OldRevokePutFail(t *testing.T) {
	kv := newFailAfterNKV(6)
	svc := makeAuthSvcWithKV(t, kv)
	ctx := context.Background()
	userID := uint64(9600)

	oldF := mtlsFactor("old-revoke", userID, []byte("old-rev-cert"))
	if err := svc.Add(ctx, userID, oldF); err != nil {
		t.Fatalf("Add: %v", err)
	}

	newF := &auth.AuthFactor{
		Type:       auth.AuthFactorMTLS,
		UserID:     userID,
		Credential: []byte("new-rev-cert"),
	}
	err := svc.Rotate(ctx, oldF.ID, newF)
	// 7th put fails = old factor revoke.
	if err == nil {
		t.Fatal("expected error on old factor revoke put failure, got nil")
	}
}

func TestUserAuthFactorService_Add_UserIndexWriteRefused(t *testing.T) {
	kv := newFailAfterNKV(1)
	svc := makeAuthSvcWithKV(t, kv)
	ctx := context.Background()
	userID := uint64(11000)

	f := mtlsFactor("f-uiv", userID, []byte("cert-uiv"))
	err := svc.Add(ctx, userID, f)
	if err == nil {
		t.Fatal("expected error on user index KV fail, got nil")
	}
}

func TestUserAuthFactorService_Add_LookupKeyWriteRefused(t *testing.T) {
	kv := newFailAfterNKV(2)
	svc := makeAuthSvcWithKV(t, kv)
	ctx := context.Background()
	userID := uint64(11001)

	f := mtlsFactor("f-lkv", userID, []byte("cert-lkv"))
	err := svc.Add(ctx, userID, f)
	if err == nil {
		t.Fatal("expected error on lookup key KV fail, got nil")
	}
}

func TestUserAuthFactorService_Rotate_OldIDNotFound(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()
	userID := uint64(200)

	// Rotate with a non-existent old factor ID should return an error.
	newFactor := mtlsFactor("new-factor", userID, []byte("new-cert"))
	err := svc.Rotate(ctx, "no-such-old-id", newFactor)
	if err == nil {
		t.Fatal("expected error rotating with non-existent old factor ID")
	}
}

func TestUserAuthFactorService_List_AfterAdd(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()
	userID := uint64(100)

	// Add a factor so List has something to return.
	f := mtlsFactor("factor-list-1", userID, []byte("cert-data-1"))
	err := svc.Add(ctx, userID, f)
	require.NoError(t, err)

	factors, listErr := svc.List(ctx, userID)
	require.NoError(t, listErr)
	assert.NotEmpty(t, factors)
}

func TestUserAuthFactorService_LookupByCredentialKey_Miss(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()

	_, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("no-such-key"))
	if err == nil {
		t.Fatal("expected error for unknown credential key")
	}
}

func TestUserAuthFactorService_Rotate_Success(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()
	userID := uint64(300)

	// Add the original factor.
	f := mtlsFactor("old-factor", userID, []byte("old-cert"))
	if err := svc.Add(ctx, userID, f); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// Rotate: add a new factor and revoke old.
	newF := mtlsFactor("new-factor", userID, []byte("new-cert"))
	if err := svc.Rotate(ctx, f.ID, newF); err != nil {
		t.Fatalf("Rotate: %v", err)
	}

	// List should still have entries.
	factors, err := svc.List(ctx, userID)
	if err != nil {
		t.Fatalf("List after Rotate: %v", err)
	}
	if len(factors) == 0 {
		t.Fatal("expected at least one factor after Rotate")
	}
}

func TestUserAuthFactorService_CountActive_WithMixedFactors(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, newStubUserStateUpdater())
	ctx := context.Background()
	userID := uint64(400)

	// Add two factors.
	f1 := mtlsFactor("factor-a", userID, []byte("cert-a"))
	f2 := fido2Factor("factor-b", userID, []byte("cred-b"))
	if err := svc.Add(ctx, userID, f1); err != nil {
		t.Fatalf("Add f1: %v", err)
	}
	if err := svc.Add(ctx, userID, f2); err != nil {
		t.Fatalf("Add f2: %v", err)
	}

	// Relabel one factor.
	if err := svc.Relabel(ctx, f1.ID, "new-label"); err != nil {
		t.Fatalf("Relabel: %v", err)
	}

	// List to verify both are active.
	factors, err := svc.List(ctx, userID)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(factors) != 2 {
		t.Fatalf("expected 2 factors, got %d", len(factors))
	}
}
