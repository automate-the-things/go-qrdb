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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/authfactors"
	"github.com/jeremyhahn/go-qrdb/pkg/authfactors/authfactorstest"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// ---------------------------------------------------------------------------
// In-memory KVServicer for authfactor service tests
// ---------------------------------------------------------------------------

type afMockKV struct {
	store map[string][]byte
}

var _ KVServicer = (*afMockKV)(nil)

func newAFMockKV() *afMockKV {
	return &afMockKV{store: make(map[string][]byte)}
}

func (m *afMockKV) Put(_ context.Context, key string, val []byte) error {
	m.store[key] = val
	return nil
}

// PutIfAbsent stores only when the key is absent, matching the real engines.
// The map lookup is the same check they perform; this mock is single-threaded,
// so it needs no further synchronisation.
func (m *afMockKV) PutIfAbsent(_ context.Context, key string, val []byte) (bool, error) {
	if _, exists := m.store[key]; exists {
		return false, nil
	}
	m.store[key] = val
	return true, nil
}

// CompareAndDelete mirrors PutIfAbsent's guard on the release side:
// it removes the key only when the stored value still equals expected.
func (m *afMockKV) CompareAndDelete(_ context.Context, key string, expected []byte) (bool, error) {
	current, ok := m.store[key]
	if !ok {
		return false, nil
	}
	if !bytes.Equal(current, expected) {
		return false, nil
	}
	delete(m.store, key)
	return true, nil
}

func (m *afMockKV) Get(_ context.Context, key string) ([]byte, error) {
	v, ok := m.store[key]
	if !ok {
		return nil, &KeyNotFoundError{Key: key}
	}
	return v, nil
}

func (m *afMockKV) Delete(_ context.Context, key string) error {
	delete(m.store, key)
	return nil
}

func (m *afMockKV) List(_ context.Context, prefix string) ([]string, error) {
	keys := make([]string, 0)
	for k := range m.store {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	return keys, nil
}

func (m *afMockKV) Scan(_ context.Context, prefix string) (map[string][]byte, error) {
	result := make(map[string][]byte)
	for k, v := range m.store {
		if strings.HasPrefix(k, prefix) {
			result[k] = v
		}
	}
	return result, nil
}

func (m *afMockKV) GetStale(_ context.Context, _ string) ([]byte, error)    { return nil, nil }
func (m *afMockKV) ListStale(_ context.Context, _ string) ([]string, error) { return nil, nil }
func (m *afMockKV) ScanStale(_ context.Context, _ string) (map[string][]byte, error) {
	return nil, nil
}
func (m *afMockKV) PutWithMode(_ context.Context, _ string, _ []byte, _ writemode.Mode) error {
	return nil
}
func (m *afMockKV) DeleteWithMode(_ context.Context, _ string, _ writemode.Mode) error {
	return nil
}
func (m *afMockKV) GetWithConsistency(_ context.Context, _ string, _ consistency.ReadOptions) ([]byte, error) {
	return nil, nil
}
func (m *afMockKV) ListWithConsistency(_ context.Context, _ string, _ consistency.ReadOptions) ([]string, error) {
	return nil, nil
}
func (m *afMockKV) ScanWithConsistency(_ context.Context, _ string, _ consistency.ReadOptions) (map[string][]byte, error) {
	return nil, nil
}
func (m *afMockKV) ExistsWithConsistency(_ context.Context, _ string, _ consistency.ReadOptions) (bool, error) {
	return false, nil
}
func (m *afMockKV) PutEntity(_ context.Context, _ *PutEntityRequest) (*PutEntityResponse, error) {
	return &PutEntityResponse{}, nil
}
func (m *afMockKV) GetEntity(_ context.Context, _ *GetEntityRequest) (*GetEntityResponse, error) {
	return &GetEntityResponse{}, nil
}
func (m *afMockKV) DeleteEntity(_ context.Context, _ *DeleteEntityRequest) (*DeleteEntityResponse, error) {
	return &DeleteEntityResponse{}, nil
}
func (m *afMockKV) ListEntities(_ context.Context, _ *ListEntitiesRequest) (*ListEntitiesResponse, error) {
	return &ListEntitiesResponse{}, nil
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func newPIVAuthFactorService(t *testing.T) (AuthFactorServicer, *signingMockFactor) {
	t.Helper()
	f := newSigningMockFactor(t, "piv")
	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{f},
		KV:      newAFMockKV(),
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}
	return svc, f
}

// ---------------------------------------------------------------------------
// NewAuthFactorService tests
// ---------------------------------------------------------------------------

func TestNewAuthFactorService_empty(t *testing.T) {
	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		KV: newAFMockKV(),
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}
	if svc == nil {
		t.Fatal("NewAuthFactorService: returned nil service")
	}
}

func TestNewAuthFactorService_nilKV(t *testing.T) {
	// nil KV is allowed; Enroll/List will degrade gracefully.
	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: nil,
		KV:      nil,
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService(nil KV): %v", err)
	}
	if svc == nil {
		t.Fatal("NewAuthFactorService: returned nil service")
	}
}

// ---------------------------------------------------------------------------
// EnrollFactor tests
// ---------------------------------------------------------------------------

func TestAuthFactorService_EnrollFactor_success(t *testing.T) {
	svc, _ := newPIVAuthFactorService(t)

	enrollment, err := svc.EnrollFactor(context.Background(), "piv", "custodian_01", authfactors.EnrollParams{})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}
	if enrollment.EnrollmentID == "" {
		t.Error("EnrollFactor: EnrollmentID is empty")
	}
	if enrollment.FactorName != "piv" {
		t.Errorf("EnrollFactor: FactorName = %q, want \"piv\"", enrollment.FactorName)
	}
	if enrollment.UserID != "custodian_01" {
		t.Errorf("EnrollFactor: UserID = %q, want \"custodian_01\"", enrollment.UserID)
	}
}

func TestAuthFactorService_EnrollFactor_unknownFactor(t *testing.T) {
	svc, _ := newPIVAuthFactorService(t)

	_, err := svc.EnrollFactor(context.Background(), "unknown_factor", "u1", authfactors.EnrollParams{})
	if err == nil {
		t.Fatal("EnrollFactor(unknown): expected error, got nil")
	}
	var notFound *authfactors.FactorNotFoundError
	if !errors.As(err, &notFound) {
		t.Errorf("EnrollFactor(unknown): expected FactorNotFoundError, got %T: %v", err, err)
	}
}

func TestAuthFactorService_EnrollFactor_persists(t *testing.T) {
	kv := newAFMockKV()
	f := newSigningMockFactor(t, "piv")
	svc, _ := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{f},
		KV:      kv,
	})

	enrollment, err := svc.EnrollFactor(context.Background(), "piv", "custodian_02", authfactors.EnrollParams{})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}

	// Verify it was persisted.
	key := sysEnrollmentPrefix + enrollment.EnrollmentID
	data, err := kv.Get(context.Background(), key)
	if err != nil {
		t.Errorf("EnrollFactor: not persisted at %q: %v", key, err)
	}
	if len(data) == 0 {
		t.Error("EnrollFactor: persisted empty data")
	}
}

func TestAuthFactorService_EnrollFactor_nilKV_doesNotPanic(t *testing.T) {
	f := newSigningMockFactor(t, "piv")
	svc, _ := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{f},
		KV:      nil,
	})

	enrollment, err := svc.EnrollFactor(context.Background(), "piv", "custodian_03", authfactors.EnrollParams{})
	if err != nil {
		t.Fatalf("EnrollFactor(nil KV): %v", err)
	}
	if enrollment.EnrollmentID == "" {
		t.Error("EnrollFactor(nil KV): EnrollmentID is empty")
	}
}

// ---------------------------------------------------------------------------
// ChallengeFactor tests
// ---------------------------------------------------------------------------

func TestAuthFactorService_ChallengeFactor_success(t *testing.T) {
	svc, _ := newPIVAuthFactorService(t)
	ctx := context.Background()

	enrollment, err := svc.EnrollFactor(ctx, "piv", "custodian_04", authfactors.EnrollParams{})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}

	challenge, err := svc.ChallengeFactor(ctx, enrollment.EnrollmentID)
	if err != nil {
		t.Fatalf("ChallengeFactor: %v", err)
	}
	if challenge.ChallengeID == "" {
		t.Error("ChallengeFactor: ChallengeID is empty")
	}
	if len(challenge.Nonce) == 0 {
		t.Error("ChallengeFactor: Nonce is empty")
	}
	if challenge.Expired() {
		t.Error("ChallengeFactor: newly issued challenge must not be expired")
	}
}

func TestAuthFactorService_ChallengeFactor_notFound(t *testing.T) {
	svc, _ := newPIVAuthFactorService(t)

	_, err := svc.ChallengeFactor(context.Background(), "nonexistent-id")
	if err == nil {
		t.Fatal("ChallengeFactor(notfound): expected error, got nil")
	}
}

func TestAuthFactorService_ChallengeFactor_revoked(t *testing.T) {
	svc, _ := newPIVAuthFactorService(t)
	ctx := context.Background()

	enrollment, err := svc.EnrollFactor(ctx, "piv", "custodian_05", authfactors.EnrollParams{})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}
	if err := svc.RevokeFactor(ctx, enrollment.EnrollmentID); err != nil {
		t.Fatalf("RevokeFactor: %v", err)
	}

	_, err = svc.ChallengeFactor(ctx, enrollment.EnrollmentID)
	if err == nil {
		t.Fatal("ChallengeFactor(revoked): expected error, got nil")
	}
	var revoked *authfactors.EnrollmentRevokedError
	if !errors.As(err, &revoked) {
		t.Errorf("ChallengeFactor(revoked): expected EnrollmentRevokedError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// VerifyFactor tests
// ---------------------------------------------------------------------------

func TestAuthFactorService_VerifyFactor_success(t *testing.T) {
	f := newSigningMockFactor(t, "piv")
	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{f},
		KV:      newAFMockKV(),
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}

	ctx := context.Background()
	enrollment, err := svc.EnrollFactor(ctx, "piv", "custodian_06", authfactors.EnrollParams{})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}

	challenge, err := svc.ChallengeFactor(ctx, enrollment.EnrollmentID)
	if err != nil {
		t.Fatalf("ChallengeFactor: %v", err)
	}

	slot := enrollment.Metadata["slot"]
	sig, err := f.SignNonce(ctx, slot, challenge.Nonce)
	if err != nil {
		t.Fatalf("SignNonce: %v", err)
	}

	response := &authfactors.Response{
		Value: sig,
		Metadata: map[string]string{
			"public_key_pem": string(enrollment.PublicKey),
		},
	}

	if err := svc.VerifyFactor(ctx, "piv", challenge.ChallengeID, response); err != nil {
		t.Errorf("VerifyFactor: %v", err)
	}
}

func TestAuthFactorService_VerifyFactor_challengeNotFound(t *testing.T) {
	svc, _ := newPIVAuthFactorService(t)

	_, err := svc.EnrollFactor(context.Background(), "piv", "custodian_07", authfactors.EnrollParams{})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}

	err = svc.VerifyFactor(context.Background(), "piv", "nonexistent-challenge", &authfactors.Response{})
	if err == nil {
		t.Fatal("VerifyFactor(missing challenge): expected error, got nil")
	}
}

func TestAuthFactorService_VerifyFactor_badSignature(t *testing.T) {
	svc, _ := newPIVAuthFactorService(t)
	ctx := context.Background()

	enrollment, err := svc.EnrollFactor(ctx, "piv", "custodian_08", authfactors.EnrollParams{})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}

	challenge, err := svc.ChallengeFactor(ctx, enrollment.EnrollmentID)
	if err != nil {
		t.Fatalf("ChallengeFactor: %v", err)
	}

	response := &authfactors.Response{
		Value:    []byte("invalid-signature"),
		Metadata: map[string]string{"public_key_pem": string(enrollment.PublicKey)},
	}

	err = svc.VerifyFactor(ctx, "piv", challenge.ChallengeID, response)
	if err == nil {
		t.Error("VerifyFactor(bad sig): expected error, got nil")
	}
}

func TestAuthFactorService_VerifyFactor_infersFactor(t *testing.T) {
	// Passing empty factorName: service should infer from enrollment.FactorName.
	f := newSigningMockFactor(t, "piv")
	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{f},
		KV:      newAFMockKV(),
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}

	ctx := context.Background()
	enrollment, err := svc.EnrollFactor(ctx, "piv", "custodian_09", authfactors.EnrollParams{})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}

	challenge, err := svc.ChallengeFactor(ctx, enrollment.EnrollmentID)
	if err != nil {
		t.Fatalf("ChallengeFactor: %v", err)
	}

	slot := enrollment.Metadata["slot"]
	sig, err := f.SignNonce(ctx, slot, challenge.Nonce)
	if err != nil {
		t.Fatalf("SignNonce: %v", err)
	}

	response := &authfactors.Response{
		Value:    sig,
		Metadata: map[string]string{"public_key_pem": string(enrollment.PublicKey)},
	}

	// Empty factorName — should infer "piv" from the enrollment record.
	if err := svc.VerifyFactor(ctx, "", challenge.ChallengeID, response); err != nil {
		t.Errorf("VerifyFactor(empty factorName): %v", err)
	}
}

func TestAuthFactorService_VerifyFactor_preventReplay(t *testing.T) {
	f := newSigningMockFactor(t, "piv")
	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{f},
		KV:      newAFMockKV(),
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}

	ctx := context.Background()
	enrollment, err := svc.EnrollFactor(ctx, "piv", "custodian_10", authfactors.EnrollParams{})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}

	challenge, err := svc.ChallengeFactor(ctx, enrollment.EnrollmentID)
	if err != nil {
		t.Fatalf("ChallengeFactor: %v", err)
	}

	slot := enrollment.Metadata["slot"]
	sig, err := f.SignNonce(ctx, slot, challenge.Nonce)
	if err != nil {
		t.Fatalf("SignNonce: %v", err)
	}

	response := &authfactors.Response{
		Value:    sig,
		Metadata: map[string]string{"public_key_pem": string(enrollment.PublicKey)},
	}

	// First verify must succeed.
	if err := svc.VerifyFactor(ctx, "piv", challenge.ChallengeID, response); err != nil {
		t.Fatalf("VerifyFactor #1: %v", err)
	}

	// Second verify with the same challenge ID must fail (replay prevention).
	err = svc.VerifyFactor(ctx, "piv", challenge.ChallengeID, response)
	if err == nil {
		t.Error("VerifyFactor(replay): expected error, got nil")
	}
}

// TestAuthFactorService_VerifyFactor_ConcurrentReplayExactlyOneWins covers
// the review finding a SEQUENTIAL replay test cannot: a Get followed by an
// unconditional Put lets two concurrent VerifyFactor calls both observe the
// same pending challenge before either clears it, so both would invoke
// Factor.Verify and the challenge would be replayed. consumeChallenge now
// clears the record with CompareAndDelete(key, data), guarded on the exact
// bytes just read, so of N concurrent callers racing the same expected
// value the store's atomicity guarantees exactly one wins the delete.
//
// This uses kvstore.NewMemoryKVStore rather than afMockKV: afMockKV's
// CompareAndDelete is a plain, unsynchronized map access, correct only under
// the single-threaded use every OTHER test in this file makes of it, and
// would not exercise the property this test exists to prove. MemoryKVStore's
// CompareAndDelete is mutex-guarded and implements kvstore.AtomicKVStore for
// real, which is what makes the race meaningful to run under -race.
func TestAuthFactorService_VerifyFactor_ConcurrentReplayExactlyOneWins(t *testing.T) {
	f := newSigningMockFactor(t, "piv")
	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{f},
		KV:      kvstore.NewMemoryKVStore(),
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}

	ctx := context.Background()
	enrollment, err := svc.EnrollFactor(ctx, "piv", "custodian_concurrent", authfactors.EnrollParams{})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}

	challenge, err := svc.ChallengeFactor(ctx, enrollment.EnrollmentID)
	if err != nil {
		t.Fatalf("ChallengeFactor: %v", err)
	}

	sig, err := f.SignNonce(ctx, enrollment.Metadata["slot"], challenge.Nonce)
	if err != nil {
		t.Fatalf("SignNonce: %v", err)
	}
	response := &authfactors.Response{
		Value:    sig,
		Metadata: map[string]string{"public_key_pem": string(enrollment.PublicKey)},
	}

	const concurrency = 32
	var (
		wg        sync.WaitGroup
		successes atomic.Int32
	)
	wg.Add(concurrency)
	for range concurrency {
		go func() {
			defer wg.Done()
			if err := svc.VerifyFactor(ctx, "piv", challenge.ChallengeID, response); err == nil {
				successes.Add(1)
			}
		}()
	}
	wg.Wait()

	if got := successes.Load(); got != 1 {
		t.Fatalf("concurrent VerifyFactor: %d of %d calls succeeded, want exactly 1 (replay)", got, concurrency)
	}
}

// putGetListOnlyKV implements exactly AuthFactorKV's three verbs and nothing
// else — no CompareAndDelete — over a plain map. It exists to exercise the
// fail-closed path when a configured store cannot guarantee exactly-once
// challenge consumption: production stores (KVServicer, and a
// kvstore.KVStore backed by kvstore.AtomicKVStore) always can, so this
// double represents a store that does not, rather than one this service is
// actually deployed over.
type putGetListOnlyKV struct{ store map[string][]byte }

func newPutGetListOnlyKV() *putGetListOnlyKV { return &putGetListOnlyKV{store: map[string][]byte{}} }

func (k *putGetListOnlyKV) Put(_ context.Context, key string, value []byte) error {
	k.store[key] = value
	return nil
}

func (k *putGetListOnlyKV) Get(_ context.Context, key string) ([]byte, error) {
	return k.store[key], nil
}

func (k *putGetListOnlyKV) List(_ context.Context, prefix string) ([]string, error) {
	var keys []string
	for key := range k.store {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	return keys, nil
}

// TestAuthFactorService_VerifyFactor_FailsClosedWithoutAtomicStore asserts
// VerifyFactor refuses rather than degrading to a racy Get+Put when the
// configured store cannot perform an atomic conditional delete.
func TestAuthFactorService_VerifyFactor_FailsClosedWithoutAtomicStore(t *testing.T) {
	f := newSigningMockFactor(t, "piv")
	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{f},
		KV:      newPutGetListOnlyKV(),
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}

	ctx := context.Background()
	enrollment, err := svc.EnrollFactor(ctx, "piv", "custodian_noatomic", authfactors.EnrollParams{})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}
	challenge, err := svc.ChallengeFactor(ctx, enrollment.EnrollmentID)
	if err != nil {
		t.Fatalf("ChallengeFactor: %v", err)
	}

	err = svc.VerifyFactor(ctx, "piv", challenge.ChallengeID, &authfactors.Response{})
	if !errors.Is(err, ErrAuthFactorAtomicStoreRequired) {
		t.Fatalf("VerifyFactor over a non-atomic store = %v, want ErrAuthFactorAtomicStoreRequired", err)
	}
}

// TestAuthFactorService_ChallengeMethodData_StringValuesRoundTrip pins the
// documented contract on authfactors.Challenge.MethodData: string values, as
// every factor in this repository and in go-xkms actually uses, survive the
// persist/consume round trip the service now performs between
// ChallengeFactor and VerifyFactor unchanged.
func TestAuthFactorService_ChallengeMethodData_StringValuesRoundTrip(t *testing.T) {
	kv := kvstore.NewMemoryKVStore()
	svc, err := NewAuthFactorService(AuthFactorServiceConfig{KV: kv})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}
	impl := svc.(*authFactorService)
	ctx := context.Background()

	original := &authfactors.Challenge{
		ChallengeID: "md-roundtrip",
		ExpiresAt:   time.Now().UTC().Add(time.Hour),
		MethodData: map[string]any{
			"slot":      "9a",
			"algorithm": "ecdsap256",
		},
	}
	id, err := impl.persistChallenge(ctx, original)
	if err != nil {
		t.Fatalf("persistChallenge: %v", err)
	}

	got, err := impl.consumeChallenge(ctx, id)
	if err != nil {
		t.Fatalf("consumeChallenge: %v", err)
	}
	if got.MethodData["slot"] != "9a" || got.MethodData["algorithm"] != "ecdsap256" {
		t.Errorf("MethodData after round trip = %#v, want the original string values unchanged", got.MethodData)
	}
}

// TestAuthFactorService_ChallengeMethodData_NonStringValueRefused covers a
// review finding: MethodData's contract was originally documented as
// "JSON-stable" (string, bool, float64, nil, ...), but
// pkg/api/grpc/proto's ChallengeFactorResponse.method_data is a fixed
// map<string, string> wire schema -- a bool or float value would arrive over
// gRPC/Unix stringified (e.g. "true") while every other transport carried
// the native JSON type, a six-transport contract violation. The contract is
// now string-only, and persistChallenge -- the one call site every
// challenge from any factor over any transport passes through -- refuses a
// non-string value outright rather than let it ship silently divergent.
func TestAuthFactorService_ChallengeMethodData_NonStringValueRefused(t *testing.T) {
	kv := kvstore.NewMemoryKVStore()
	svc, err := NewAuthFactorService(AuthFactorServiceConfig{KV: kv})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}
	impl := svc.(*authFactorService)
	ctx := context.Background()

	original := &authfactors.Challenge{
		ChallengeID: "md-non-string",
		ExpiresAt:   time.Now().UTC().Add(time.Hour),
		MethodData:  map[string]any{"user_verification": true}, // bool, not a string
	}
	_, err = impl.persistChallenge(ctx, original)
	var invalid *authfactors.EnrollmentInvalidError
	if !errors.As(err, &invalid) {
		t.Fatalf("persistChallenge(non-string MethodData) = %v, want *authfactors.EnrollmentInvalidError", err)
	}

	// Refused before ever reaching the store: nothing was persisted.
	if keys, _ := kv.List(ctx, sysChallengePrefix); len(keys) != 0 {
		t.Errorf("persistChallenge wrote %v despite refusing the challenge", keys)
	}
}

// ---------------------------------------------------------------------------
// ListFactors tests
// ---------------------------------------------------------------------------

func TestAuthFactorService_ListFactors_empty(t *testing.T) {
	svc, _ := newPIVAuthFactorService(t)

	list, err := svc.ListFactors(context.Background(), "")
	if err != nil {
		t.Fatalf("ListFactors: %v", err)
	}
	// No enrollments yet; list must be empty (not nil).
	if list == nil {
		list = []*authfactors.Enrollment{}
	}
	if len(list) != 0 {
		t.Errorf("ListFactors(empty): expected 0, got %d", len(list))
	}
}

func TestAuthFactorService_ListFactors_allSubjects(t *testing.T) {
	svc, _ := newPIVAuthFactorService(t)
	ctx := context.Background()

	for _, uid := range []string{"user_a", "user_b", "user_c"} {
		if _, err := svc.EnrollFactor(ctx, "piv", uid, authfactors.EnrollParams{}); err != nil {
			t.Fatalf("EnrollFactor(%s): %v", uid, err)
		}
	}

	list, err := svc.ListFactors(ctx, "")
	if err != nil {
		t.Fatalf("ListFactors: %v", err)
	}
	if len(list) != 3 {
		t.Errorf("ListFactors(all): expected 3, got %d", len(list))
	}
}

func TestAuthFactorService_ListFactors_filterBySubject(t *testing.T) {
	svc, _ := newPIVAuthFactorService(t)
	ctx := context.Background()

	if _, err := svc.EnrollFactor(ctx, "piv", "user_x", authfactors.EnrollParams{}); err != nil {
		t.Fatalf("EnrollFactor(user_x): %v", err)
	}
	if _, err := svc.EnrollFactor(ctx, "piv", "user_y", authfactors.EnrollParams{}); err != nil {
		t.Fatalf("EnrollFactor(user_y): %v", err)
	}

	list, err := svc.ListFactors(ctx, "user_x")
	if err != nil {
		t.Fatalf("ListFactors(user_x): %v", err)
	}
	if len(list) != 1 {
		t.Errorf("ListFactors(user_x): expected 1, got %d", len(list))
	}
	if list[0].UserID != "user_x" {
		t.Errorf("ListFactors(user_x): UserID = %q, want \"user_x\"", list[0].UserID)
	}
}

func TestAuthFactorService_ListFactors_nilKV(t *testing.T) {
	f := newSigningMockFactor(t, "piv")
	svc, _ := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{f},
		KV:      nil,
	})

	list, err := svc.ListFactors(context.Background(), "")
	if err != nil {
		t.Fatalf("ListFactors(nil KV): %v", err)
	}
	if len(list) != 0 {
		t.Errorf("ListFactors(nil KV): expected empty list, got %d entries", len(list))
	}
}

// ---------------------------------------------------------------------------
// RevokeFactor tests
// ---------------------------------------------------------------------------

func TestAuthFactorService_RevokeFactor_success(t *testing.T) {
	svc, _ := newPIVAuthFactorService(t)
	ctx := context.Background()

	enrollment, err := svc.EnrollFactor(ctx, "piv", "custodian_11", authfactors.EnrollParams{})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}

	if err := svc.RevokeFactor(ctx, enrollment.EnrollmentID); err != nil {
		t.Fatalf("RevokeFactor: %v", err)
	}
}

func TestAuthFactorService_RevokeFactor_notFound(t *testing.T) {
	svc, _ := newPIVAuthFactorService(t)

	err := svc.RevokeFactor(context.Background(), "nonexistent-id")
	if err == nil {
		t.Fatal("RevokeFactor(notfound): expected error, got nil")
	}
}

func TestAuthFactorService_RevokeFactor_alreadyRevoked(t *testing.T) {
	svc, _ := newPIVAuthFactorService(t)
	ctx := context.Background()

	enrollment, err := svc.EnrollFactor(ctx, "piv", "custodian_12", authfactors.EnrollParams{})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}

	if err := svc.RevokeFactor(ctx, enrollment.EnrollmentID); err != nil {
		t.Fatalf("RevokeFactor #1: %v", err)
	}

	// Second revocation must fail with EnrollmentRevokedError.
	err = svc.RevokeFactor(ctx, enrollment.EnrollmentID)
	if err == nil {
		t.Fatal("RevokeFactor(already revoked): expected error, got nil")
	}
	var revoked *authfactors.EnrollmentRevokedError
	if !errors.As(err, &revoked) {
		t.Errorf("RevokeFactor(already revoked): expected EnrollmentRevokedError, got %T: %v", err, err)
	}
}

// CompareAndSwap replaces the value only when the stored value still equals
// expected, matching the real engines: an absent key is left absent. The user
// auth-factor service commits its factor-set record through it, so a stub
// that always refused would make every second membership change contend.
func (m *afMockKV) CompareAndSwap(_ context.Context, key string, expected, next []byte) (bool, error) {
	current, ok := m.store[key]
	if !ok || !bytes.Equal(current, expected) {
		return false, nil
	}
	m.store[key] = next
	return true, nil
}

// ListAll mirrors List on this double: it applies no internal-key guard,
// so the filtered and unfiltered enumerations are the same call.
func (m *afMockKV) ListAll(a0 context.Context, prefix string) ([]string, error) {
	return m.List(a0, prefix)
}

// ---------------------------------------------------------------------------
// go-qrdb#577: the enrollment's factor is authoritative
//
// An enrollment is made with a strict factor ("piv"). A second, permissive
// factor ("presence") is registered beside it, and accepts any non-empty
// response. VerifyFactor used to dispatch to whatever factor name the caller
// supplied, so naming the permissive factor satisfied the strict enrollment's
// challenge with a junk response.
// ---------------------------------------------------------------------------

type confusionFixture struct {
	svc    AuthFactorServicer
	strict *authfactorstest.Factor
	weak   *authfactorstest.Factor
}

func newConfusionFixture(t *testing.T) *confusionFixture {
	t.Helper()
	strict := authfactorstest.New("piv")
	weak := authfactorstest.NewPermissive("presence")
	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{strict, weak},
		KV:      kvstore.NewMemoryKVStore(),
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}
	return &confusionFixture{svc: svc, strict: strict, weak: weak}
}

// challenge enrols a subject with the strict factor and issues a challenge.
func (f *confusionFixture) challenge(t *testing.T) (*authfactors.Enrollment, *authfactors.Challenge) {
	t.Helper()
	ctx := context.Background()
	e, err := f.svc.EnrollFactor(ctx, "piv", "custodian", authfactors.EnrollParams{})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}
	c, err := f.svc.ChallengeFactor(ctx, e.EnrollmentID)
	if err != nil {
		t.Fatalf("ChallengeFactor: %v", err)
	}
	return e, c
}

func TestVerifyFactor_CallerFactorNameCannotOverrideEnrollment(t *testing.T) {
	f := newConfusionFixture(t)
	e, c := f.challenge(t)

	err := f.svc.VerifyFactor(context.Background(), "presence", c.ChallengeID,
		&authfactors.Response{Value: []byte("anything")})
	if err == nil {
		t.Fatal("a piv enrollment was satisfied through the permissive factor")
	}
	if f.weak.Verifies() != 0 {
		t.Fatalf("the caller-named factor's Verify ran %d times; it must never be consulted", f.weak.Verifies())
	}
	assertFactorMismatch(t, err, e.EnrollmentID, "piv", "presence")
}

// assertFactorMismatch requires err to be the typed mismatch naming both
// factors.
func assertFactorMismatch(t *testing.T, err error, enrollmentID, enrolled, requested string) {
	t.Helper()
	var mm *authfactors.FactorMismatchError
	if !errors.As(err, &mm) {
		t.Fatalf("err = %T %v, want *authfactors.FactorMismatchError", err, err)
	}
	if mm.EnrollmentID != enrollmentID || mm.Enrolled != enrolled || mm.Requested != requested {
		t.Fatalf("mismatch = %+v, want enrollment %s enrolled %s requested %s", mm, enrollmentID, enrolled, requested)
	}
	if mm.Error() == "" {
		t.Fatal("empty error message")
	}
}

// TestVerifyFactor_MismatchConsumesChallenge: the refused attempt burns the
// challenge, so a caller cannot probe factor names against one challenge.
func TestVerifyFactor_MismatchConsumesChallenge(t *testing.T) {
	f := newConfusionFixture(t)
	_, c := f.challenge(t)
	ctx := context.Background()

	if err := f.svc.VerifyFactor(ctx, "presence", c.ChallengeID, &authfactors.Response{Value: []byte("x")}); err == nil {
		t.Fatal("mismatch accepted")
	}
	err := f.svc.VerifyFactor(ctx, "piv", c.ChallengeID, &authfactors.Response{Value: f.strict.Respond(c.Nonce)})
	var nf *authfactors.EnrollmentNotFoundError
	if !errors.As(err, &nf) {
		t.Fatalf("second attempt err = %v, want the consumed challenge refused as not found", err)
	}
}

// TestVerifyFactor_EnrolledFactorNameVerifies: naming the enrollment's own
// factor, with a valid proof, still verifies.
func TestVerifyFactor_EnrolledFactorNameVerifies(t *testing.T) {
	f := newConfusionFixture(t)
	_, c := f.challenge(t)
	if err := f.svc.VerifyFactor(context.Background(), "piv", c.ChallengeID,
		&authfactors.Response{Value: f.strict.Respond(c.Nonce)}); err != nil {
		t.Fatalf("VerifyFactor(piv, valid proof) = %v", err)
	}
}

// TestVerifyFactor_EmptyNameDispatchesToEnrollment: an empty name asserts
// nothing and dispatches to the enrollment's factor, which still checks the
// proof.
func TestVerifyFactor_EmptyNameDispatchesToEnrollment(t *testing.T) {
	f := newConfusionFixture(t)
	_, good := f.challenge(t)
	if err := f.svc.VerifyFactor(context.Background(), "", good.ChallengeID,
		&authfactors.Response{Value: f.strict.Respond(good.Nonce)}); err != nil {
		t.Fatalf("VerifyFactor(\"\", valid proof) = %v", err)
	}
	_, bad := f.challenge(t)
	err := f.svc.VerifyFactor(context.Background(), "", bad.ChallengeID, &authfactors.Response{Value: []byte("junk")})
	var vf *authfactors.VerificationFailedError
	if !errors.As(err, &vf) {
		t.Fatalf("VerifyFactor(\"\", junk) = %v, want *authfactors.VerificationFailedError", err)
	}
	if f.weak.Verifies() != 0 {
		t.Fatal("the permissive factor was consulted for a piv enrollment")
	}
}

// TestVerifyFactor_RevokedAfterChallengeIsRefused: revoking an enrollment
// voids the challenges already issued for it.
func TestVerifyFactor_RevokedAfterChallengeIsRefused(t *testing.T) {
	f := newConfusionFixture(t)
	e, c := f.challenge(t)
	ctx := context.Background()
	if err := f.svc.RevokeFactor(ctx, e.EnrollmentID); err != nil {
		t.Fatalf("RevokeFactor: %v", err)
	}
	err := f.svc.VerifyFactor(ctx, "piv", c.ChallengeID, &authfactors.Response{Value: f.strict.Respond(c.Nonce)})
	var rv *authfactors.EnrollmentRevokedError
	if !errors.As(err, &rv) {
		t.Fatalf("VerifyFactor after revoke = %v, want *authfactors.EnrollmentRevokedError", err)
	}
}

// TestNewAuthFactorService_RefusesFactorsThatNormaliseAlike: two factors whose
// names normalise to the same key are one factor name, so the second would
// silently replace the first. The service refuses the configuration instead.
func TestNewAuthFactorService_RefusesFactorsThatNormaliseAlike(t *testing.T) {
	_, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{authfactorstest.New("PIV"), authfactorstest.NewPermissive("piv")},
		KV:      kvstore.NewMemoryKVStore(),
	})
	var dup *authfactors.FactorAlreadyRegisteredError
	if !errors.As(err, &dup) {
		t.Fatalf("err = %v, want *authfactors.FactorAlreadyRegisteredError", err)
	}
	var reg *authfactors.FactorRegisterError
	if _, err := NewAuthFactorService(AuthFactorServiceConfig{Factors: []authfactors.Factor{nil}}); !errors.As(err, &reg) {
		t.Fatalf("nil factor: err = %v, want *authfactors.FactorRegisterError", err)
	}
}

// TestVerifyFactor_RegistrationUsesTheSameNormalisation: a factor whose Name()
// is not lower case is registered under the same key the lookup computes, so
// it can be enrolled and verified at all.
func TestVerifyFactor_RegistrationUsesTheSameNormalisation(t *testing.T) {
	upper := authfactorstest.New("PIV")
	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{upper},
		KV:      kvstore.NewMemoryKVStore(),
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}
	ctx := context.Background()
	e, err := svc.EnrollFactor(ctx, "PIV", "custodian", authfactors.EnrollParams{})
	if err != nil {
		t.Fatalf("EnrollFactor(PIV): %v", err)
	}
	c, err := svc.ChallengeFactor(ctx, e.EnrollmentID)
	if err != nil {
		t.Fatalf("ChallengeFactor: %v", err)
	}
	if err := svc.VerifyFactor(ctx, "piv", c.ChallengeID, &authfactors.Response{Value: upper.Respond(c.Nonce)}); err != nil {
		t.Fatalf("VerifyFactor(piv) for a PIV enrollment = %v", err)
	}
}

// TestVerifyFactor_FactorNameComparedAsFactorLookupDoes: the caller's name is
// normalised exactly as the factor registry lookup normalises it, so the
// enrolled factor named in another case is the same factor, not a mismatch --
// and a different factor in any case is still refused.
func TestVerifyFactor_FactorNameComparedAsFactorLookupDoes(t *testing.T) {
	f := newConfusionFixture(t)
	_, c := f.challenge(t)
	if err := f.svc.VerifyFactor(context.Background(), "PIV", c.ChallengeID,
		&authfactors.Response{Value: f.strict.Respond(c.Nonce)}); err != nil {
		t.Fatalf("VerifyFactor(PIV) for a piv enrollment = %v", err)
	}
	e, c2 := f.challenge(t)
	err := f.svc.VerifyFactor(context.Background(), "Presence", c2.ChallengeID,
		&authfactors.Response{Value: []byte("x")})
	assertFactorMismatch(t, err, e.EnrollmentID, "piv", "Presence")
	if f.weak.Verifies() != 0 {
		t.Fatal("the permissive factor was consulted")
	}
}
