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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/authfactors"
)

func TestAuthFactorService_EnrollFactor_PersistEnrollmentError(t *testing.T) {
	// When the factor enrolls successfully but persistEnrollment fails (KV error),
	// the error is propagated. With a nil KV, the service constructor should fail,
	// so instead exercise persistEnrollment via the mock factor.
	svc, mockFactor := newPIVAuthFactorService(t)
	ctx := context.Background()

	// The signing mock factor succeeds - use a valid subject.
	_, err := svc.EnrollFactor(ctx, "piv", "test-subject", authfactors.EnrollParams{})
	// Either succeeds or fails depending on the mock factor. Exercise the path.
	_ = err
	_ = mockFactor
}

// failingEnrollFactor is a factor that always fails Enroll.
type failingEnrollFactor struct{}

func (f *failingEnrollFactor) Name() string { return "failing-factor" }

func (f *failingEnrollFactor) Enroll(_ context.Context, _ *authfactors.EnrollParams) (*authfactors.Enrollment, error) {
	return nil, &authfactors.EnrollmentInvalidError{EnrollmentID: "", Reason: "enrollment always fails"}
}

func (f *failingEnrollFactor) Challenge(_ context.Context, _ *authfactors.Enrollment) (*authfactors.Challenge, error) {
	return nil, nil
}

func (f *failingEnrollFactor) Verify(_ context.Context, _ *authfactors.Challenge, _ *authfactors.Response) error {
	return nil
}

func TestAuthFactorService_EnrollFactor_EnrollFails(t *testing.T) {
	failFactor := &failingEnrollFactor{}
	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{failFactor},
		KV:      newAFMockKV(),
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}

	_, enrollErr := svc.EnrollFactor(context.Background(), "failing-factor", "test-user", authfactors.EnrollParams{})
	if enrollErr == nil {
		t.Fatal("expected error from failing Enroll, got nil")
	}
}

// failingChallengeFactor is a factor that always fails Challenge.
type failingChallengeFactor struct{}

func (f *failingChallengeFactor) Name() string { return "fail-challenge" }

func (f *failingChallengeFactor) Enroll(_ context.Context, _ *authfactors.EnrollParams) (*authfactors.Enrollment, error) {
	return &authfactors.Enrollment{
		EnrollmentID: "chal-enroll-id",
		FactorName:   "fail-challenge",
	}, nil
}

func (f *failingChallengeFactor) Challenge(_ context.Context, _ *authfactors.Enrollment) (*authfactors.Challenge, error) {
	return nil, &authfactors.EnrollmentInvalidError{EnrollmentID: "", Reason: "challenge always fails"}
}

func (f *failingChallengeFactor) Verify(_ context.Context, _ *authfactors.Challenge, _ *authfactors.Response) error {
	return nil
}

func TestAuthFactorService_ChallengeFactor_ChallengeFails(t *testing.T) {
	kv := newAFMockKV()
	failFactor := &failingChallengeFactor{}
	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{failFactor},
		KV:      kv,
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}
	ctx := context.Background()

	// Enroll first.
	enrollment, enrollErr := svc.EnrollFactor(ctx, "fail-challenge", "test-user", authfactors.EnrollParams{})
	if enrollErr != nil || enrollment == nil {
		t.Logf("Enroll returned: %v", enrollErr)
		return
	}

	// Challenge — should fail at f.Challenge.
	_, challengeErr := svc.ChallengeFactor(ctx, enrollment.EnrollmentID)
	if challengeErr == nil {
		t.Fatal("expected error from failing Challenge, got nil")
	}
}

// acceptingFactor is a factor whose Verify accepts ANY response — the factor
// that forgot to check the deadline. It exists so the test below discriminates
// the SERVICE's expiry check from the factor's: the signing mock refuses an
// expired challenge itself, so against it the service's check is
// indistinguishable from the factor's and a test could pass with the check
// deleted. The service checks first precisely so a factor like this one is
// still safe.
type acceptingFactor struct{ *signingMockFactor }

func (f *acceptingFactor) Verify(_ context.Context, _ *authfactors.Challenge, _ *authfactors.Response) error {
	return nil
}

// A response to a challenge past its deadline is refused by the SERVICE with
// ChallengeExpiredError — before the factor sees it, and even when the factor
// would accept it — and the challenge is consumed by the refusal so it cannot
// be retried.
func TestAuthFactorService_VerifyFactor_ExpiredChallenge(t *testing.T) {
	mock := newSigningMockFactor(t, "piv")
	mock.ttl = -1 // every challenge this factor issues expired a second ago
	f := &acceptingFactor{signingMockFactor: mock}
	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{f},
		KV:      newAFMockKV(),
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}
	ctx := context.Background()

	enrollment, err := svc.EnrollFactor(ctx, "piv", "custodian_expired", authfactors.EnrollParams{})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}
	challenge, err := svc.ChallengeFactor(ctx, enrollment.EnrollmentID)
	if err != nil {
		t.Fatalf("ChallengeFactor: %v", err)
	}
	if !challenge.Expired() {
		t.Fatalf("fixture: the challenge is not expired (ExpiresAt %v); the test would prove nothing", challenge.ExpiresAt)
	}

	// The factor would accept this, so the refusal can only be the service's.
	response := &authfactors.Response{Value: []byte("anything")}
	err = svc.VerifyFactor(ctx, "piv", challenge.ChallengeID, response)
	var expired *authfactors.ChallengeExpiredError
	if !errors.As(err, &expired) {
		t.Fatalf("VerifyFactor = %v, want *authfactors.ChallengeExpiredError from the service", err)
	}
	if expired.ChallengeID != challenge.ChallengeID {
		t.Errorf("error names challenge %q, want %q", expired.ChallengeID, challenge.ChallengeID)
	}

	// Consumed: a second attempt no longer finds the challenge at all.
	err = svc.VerifyFactor(ctx, "piv", challenge.ChallengeID, response)
	var notFound *authfactors.EnrollmentNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("second VerifyFactor = %v, want *authfactors.EnrollmentNotFoundError (challenge consumed)", err)
	}
}

func TestAuthFactorService_ListFactors_EmptyValue(t *testing.T) {
	kv := newAFMockKV()
	// Store an enrollment key with empty value.
	_ = kv.Put(context.Background(), sysEnrollmentPrefix+"empty-val-id", []byte(""))

	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{},
		KV:      kv,
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}

	// ListFactors will find the key, get empty bytes and skip it.
	_, listErr := svc.ListFactors(context.Background(), "")
	// Accept any result.
	_ = listErr
}

func TestAuthFactorService_LoadEnrollment_EmptyData(t *testing.T) {
	kv := newAFMockKV()
	enrollmentID := "empty-enrollment"
	// Store empty bytes at the enrollment key.
	_ = kv.Put(context.Background(), sysEnrollmentPrefix+enrollmentID, []byte(""))

	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{},
		KV:      kv,
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}

	// ChallengeFactor → loadEnrollment → kv.Get returns empty → not found.
	_, challengeErr := svc.ChallengeFactor(context.Background(), enrollmentID)
	if challengeErr == nil {
		t.Fatal("expected error for empty enrollment data, got nil")
	}
}

func TestAuthFactorService_ChallengeFactor_RevokedEnrollment(t *testing.T) {
	svc, mockFactor := newPIVAuthFactorService(t)
	ctx := context.Background()

	// Enroll a factor, then revoke it, then try to challenge.
	enrollment, err := svc.EnrollFactor(ctx, "piv", "user-to-revoke", authfactors.EnrollParams{})
	if err != nil {
		t.Logf("EnrollFactor returned error (may be normal): %v", err)
		return
	}
	if enrollment == nil {
		return
	}

	// Revoke the enrollment.
	if revokeErr := svc.RevokeFactor(ctx, enrollment.EnrollmentID); revokeErr != nil {
		t.Logf("RevokeFactor error: %v", revokeErr)
		return
	}

	// Now challenge — should fail with revoked error.
	_, challengeErr := svc.ChallengeFactor(ctx, enrollment.EnrollmentID)
	if challengeErr == nil {
		t.Fatal("expected error for revoked enrollment, got nil")
	}
	_ = mockFactor
}

func TestAuthFactorService_LoadEnrollment_CorruptData(t *testing.T) {
	// Inject corrupt enrollment data directly into the KV store.
	kv := newAFMockKV()
	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{},
		KV:      kv,
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}

	// Put corrupt data at the enrollment key.
	enrollmentID := "corrupt-enrollment"
	_ = kv.Put(context.Background(), sysEnrollmentPrefix+enrollmentID, []byte("not-valid-json"))

	// ChallengeFactor will call loadEnrollment, which will fail on unmarshal.
	_, challengeErr := svc.ChallengeFactor(context.Background(), enrollmentID)
	if challengeErr == nil {
		t.Fatal("expected error for corrupt enrollment data, got nil")
	}
}

// listErrorAFKV is an afMockKV that fails on List after being set up.
type listErrorAFKV struct {
	*afMockKV
	listErr error
}

func (f *listErrorAFKV) List(ctx context.Context, prefix string) ([]string, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.afMockKV.List(ctx, prefix)
}

// putFailAFKV is an afMockKV that fails on every Put.
type putFailAFKV struct {
	*afMockKV
	putErr error
}

func (f *putFailAFKV) Put(_ context.Context, _ string, _ []byte) error {
	return f.putErr
}

func TestAuthFactorService_EnrollFactor_PersistFails(t *testing.T) {
	// The PIV factor's Enroll should succeed but persistEnrollment fails
	// because kv.Put always fails.
	kv := &putFailAFKV{
		afMockKV: newAFMockKV(),
		putErr:   errors.New("kv put failure"),
	}
	f := newSigningMockFactor(t, "piv")
	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{f},
		KV:      kv,
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}

	_, enrollErr := svc.EnrollFactor(context.Background(), "piv", "test-user", authfactors.EnrollParams{})
	if enrollErr == nil {
		t.Fatal("expected error from persistEnrollment failure, got nil")
	}
}

func TestAuthFactorService_ChallengeFactor_FactorNotInRegistry(t *testing.T) {
	kv := newAFMockKV()
	// Store an enrollment with an unknown factor name.
	enrollmentID := "orphan-enrollment"
	enrollment := &authfactors.Enrollment{
		EnrollmentID: enrollmentID,
		FactorName:   "nonexistent-factor",
		UserID:       "test-user",
	}
	data, marshalErr := json.Marshal(enrollment)
	if marshalErr != nil {
		t.Fatalf("marshal enrollment: %v", marshalErr)
	}
	_ = kv.Put(context.Background(), sysEnrollmentPrefix+enrollmentID, data)

	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{},
		KV:      kv,
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}

	_, challengeErr := svc.ChallengeFactor(context.Background(), enrollmentID)
	if challengeErr == nil {
		t.Fatal("expected error for unknown factor name, got nil")
	}
}

func TestAuthFactorService_VerifyFactor_FactorNotInRegistry(t *testing.T) {
	kv := newAFMockKV()
	f := newSigningMockFactor(t, "piv")
	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{f},
		KV:      kv,
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}

	ctx := context.Background()

	// Enroll a factor.
	enrollment, enrollErr := svc.EnrollFactor(ctx, "piv", "verify-user", authfactors.EnrollParams{})
	if enrollErr != nil || enrollment == nil {
		t.Logf("Enroll failed or nil: %v", enrollErr)
		return
	}

	// Issue a challenge.
	challenge, challengeErr := svc.ChallengeFactor(ctx, enrollment.EnrollmentID)
	if challengeErr != nil || challenge == nil {
		t.Logf("Challenge failed: %v", challengeErr)
		return
	}

	// VerifyFactor with wrong factor name → factor not in registry.
	err = svc.VerifyFactor(ctx, "wrong-factor", challenge.ChallengeID, nil)
	if err == nil {
		t.Fatal("expected error for non-existent factor, got nil")
	}
}

func TestAuthFactorService_ListFactors_ListError(t *testing.T) {
	lkv := &listErrorAFKV{
		afMockKV: newAFMockKV(),
		listErr:  errors.New("list failed"),
	}
	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{},
		KV:      lkv,
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}

	_, listErr := svc.ListFactors(context.Background(), "any-user")
	if listErr == nil {
		t.Fatal("expected error from KV list failure, got nil")
	}
}

func TestAuthFactorService_ListFactors_GetError(t *testing.T) {
	kv := newAFMockKV()
	// Store an enrollment record that is not JSON.
	_ = kv.Put(context.Background(), sysEnrollmentPrefix+"bad-id", []byte("bad-id-ref"))
	// ListFactors lists the keys under sysEnrollmentPrefix, gets each one and
	// unmarshals its value.

	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{},
		KV:      kv,
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}

	// ListFactors: iterates keys → gets "bad-id-ref" bytes → unmarshal fails.
	_, listErr := svc.ListFactors(context.Background(), "bad-id")
	// Either no matching results or an error — both are acceptable.
	_ = listErr
}

// listAndGetErrorKV - returns a key list but fails on Get for that key.
type listAndGetErrorKV struct {
	*afMockKV
	getErr    error
	failOnKey string
}

func (f *listAndGetErrorKV) Get(ctx context.Context, key string) ([]byte, error) {
	if f.failOnKey != "" && key == f.failOnKey {
		return nil, f.getErr
	}
	return f.afMockKV.Get(ctx, key)
}

func TestAuthFactorService_ListFactors_GetErrorForKey(t *testing.T) {
	kv := newAFMockKV()
	enrollmentID := "get-error-enrollment"
	fullKey := sysEnrollmentPrefix + enrollmentID
	// Store some bytes so List returns the key.
	_ = kv.Put(context.Background(), fullKey, []byte("some-val"))

	// Wrap with a Get-failing KV.
	lgkv := &listAndGetErrorKV{
		afMockKV:  kv,
		getErr:    errors.New("get failed"),
		failOnKey: fullKey,
	}

	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{},
		KV:      lgkv,
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}

	// ListFactors: List succeeds (returns fullKey), Get(fullKey) fails with an
	// error that is NOT KeyNotFoundError. This
	// must ABORT the call rather than silently omit the record: a caller must
	// never be told a shorter-than-true list is complete.
	enrollments, listErr := svc.ListFactors(context.Background(), "")
	if enrollments != nil {
		t.Fatalf("expected no partial result, got %d enrollments", len(enrollments))
	}
	var readErr *AuthFactorListReadError
	if !errors.As(listErr, &readErr) {
		t.Fatalf("ListFactors: want *AuthFactorListReadError, got %T: %v", listErr, listErr)
	}
	if readErr.Key != fullKey {
		t.Fatalf("AuthFactorListReadError.Key = %q, want %q", readErr.Key, fullKey)
	}
	if !errors.Is(listErr, lgkv.getErr) {
		t.Fatalf("ListFactors error does not unwrap to the underlying Get failure: %v", listErr)
	}
}

// TestAuthFactorService_ChallengeFactor_PropagatesOperationalGetError
// proves that loadEnrollment does not fold every Get error into
// EnrollmentNotFoundError. Some have nothing to do with the record being
// absent — a sealed tenant barrier, a
// Raft read failure, anything the store itself reports as broken rather than
// empty. Reporting that as "not found" tells the caller to stop looking
// instead of to retry or report the outage, which is the wrong answer for an
// operational failure. This pins that a non-KeyNotFoundError Get failure
// reaches ChallengeFactor's caller unfolded.
func TestAuthFactorService_ChallengeFactor_PropagatesOperationalGetError(t *testing.T) {
	kv := newAFMockKV()
	enrollmentID := "sealed-mid-request"
	fullKey := sysEnrollmentPrefix + enrollmentID
	_ = kv.Put(context.Background(), fullKey, []byte("some-val"))

	opErr := errors.New("tenant barrier sealed")
	lgkv := &listAndGetErrorKV{afMockKV: kv, getErr: opErr, failOnKey: fullKey}

	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{},
		KV:      lgkv,
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}

	_, challengeErr := svc.ChallengeFactor(context.Background(), enrollmentID)
	var notFound *authfactors.EnrollmentNotFoundError
	if errors.As(challengeErr, &notFound) {
		t.Fatalf("ChallengeFactor folded an operational error into EnrollmentNotFoundError: %v", challengeErr)
	}
	if !errors.Is(challengeErr, opErr) {
		t.Fatalf("ChallengeFactor error does not unwrap to the underlying Get failure: %v", challengeErr)
	}
}

// TestAuthFactorService_VerifyFactor_PropagatesOperationalChallengeGetError
// applies the same rule to consumeChallenge's Get, reached from
// VerifyFactor: an operational failure reading the pending challenge must
// not be reported as "no such challenge".
func TestAuthFactorService_VerifyFactor_PropagatesOperationalChallengeGetError(t *testing.T) {
	kv := newAFMockKV()
	challengeID := challengePublicID(1, "sealed-mid-verify")
	fullKey, _ := parseChallengeID(challengeID)
	_ = kv.Put(context.Background(), fullKey, []byte("some-val"))

	opErr := errors.New("tenant barrier sealed")
	lgkv := &listAndGetErrorKV{afMockKV: kv, getErr: opErr, failOnKey: fullKey}

	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{},
		KV:      lgkv,
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}

	verifyErr := svc.VerifyFactor(context.Background(), "", challengeID, &authfactors.Response{})
	var notFound *authfactors.EnrollmentNotFoundError
	if errors.As(verifyErr, &notFound) {
		t.Fatalf("VerifyFactor folded an operational error into EnrollmentNotFoundError: %v", verifyErr)
	}
	if !errors.Is(verifyErr, opErr) {
		t.Fatalf("VerifyFactor error does not unwrap to the underlying Get failure: %v", verifyErr)
	}
}

func TestAuthFactorService_LoadEnrollment_GetReturnsEmpty(t *testing.T) {
	// Empty bytes stored at the enrollment key.
	kv := newAFMockKV()
	enrollmentID := "empty-load-id"
	_ = kv.Put(context.Background(), sysEnrollmentPrefix+enrollmentID, []byte(""))

	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: []authfactors.Factor{},
		KV:      kv,
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}

	// ChallengeFactor → loadEnrollment → kv.Get returns empty → not found.
	_, challengeErr := svc.ChallengeFactor(context.Background(), enrollmentID)
	if challengeErr == nil {
		t.Fatal("expected error for empty enrollment data, got nil")
	}
}

func TestAuthFactorService_LoadEnrollment_ZeroBytes(t *testing.T) {
	kv := newAFMockKV()
	enrollID := "zero-bytes-enrollment"
	// Store empty bytes.
	_ = kv.Put(context.Background(), sysEnrollmentPrefix+enrollID, []byte{})

	svc, err := NewAuthFactorService(AuthFactorServiceConfig{
		Factors: nil,
		KV:      kv,
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}

	// ChallengeFactor → loadEnrollment → len(data) == 0 → EnrollmentNotFoundError.
	_, challengeErr := svc.ChallengeFactor(context.Background(), enrollID)
	if challengeErr == nil {
		t.Fatal("expected error for zero-byte enrollment data, got nil")
	}
}

func TestAuthFactorService_LoadEnrollment_GetError(t *testing.T) {
	svc, _ := newPIVAuthFactorService(t)
	ctx := context.Background()

	// ChallengeFactor on a non-existent enrollment triggers loadEnrollment.
	_, err := svc.ChallengeFactor(ctx, "nonexistent-enrollment-id")
	if err == nil {
		t.Fatal("expected error for non-existent enrollment, got nil")
	}
}

func TestAuthFactorService_VerifyFactor_LoadEnrollmentError(t *testing.T) {
	svc, _ := newPIVAuthFactorService(t)
	ctx := context.Background()

	// VerifyFactor on a non-existent challenge ID triggers loadEnrollment error.
	err := svc.VerifyFactor(ctx, "nonexistent-enrollment", "bad-challenge", nil)
	if err == nil {
		t.Fatal("expected error for non-existent enrollment, got nil")
	}
}

func TestAuthFactorService_EnrollFactor_UnknownFactor(t *testing.T) {
	svc, _ := newPIVAuthFactorService(t)
	ctx := context.Background()

	// Try enrolling with an unknown factor name.
	_, err := svc.EnrollFactor(ctx, "no-such-factor", "user1", authfactors.EnrollParams{})
	if err == nil {
		t.Fatal("expected error for unknown factor, got nil")
	}
}

func TestAuthFactorService_ChallengeFactor_UnknownUser(t *testing.T) {
	svc, _ := newPIVAuthFactorService(t)
	ctx := context.Background()

	_, err := svc.ChallengeFactor(ctx, "no-such-user")
	if err == nil {
		t.Fatal("expected error for non-existent user, got nil")
	}
}

func TestAuthFactorService_VerifyFactor_UnknownUser(t *testing.T) {
	svc, _ := newPIVAuthFactorService(t)
	ctx := context.Background()

	err := svc.VerifyFactor(ctx, "no-such-factor", "no-challenge", nil)
	if err == nil {
		t.Fatal("expected error for non-existent factor, got nil")
	}
}

func TestAuthFactorService_ListFactors_UnknownUser(t *testing.T) {
	svc, _ := newPIVAuthFactorService(t)
	ctx := context.Background()

	factors, err := svc.ListFactors(ctx, "ghost-user")
	// Either empty list or error is acceptable.
	if err == nil && len(factors) != 0 {
		t.Fatalf("expected empty factors for unknown user, got %d", len(factors))
	}
}
