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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

package quic

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/authfactors"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// mockAuthFactorService implements service.AuthFactorServicer for QUIC tests.
// ---------------------------------------------------------------------------

type mockAuthFactorService struct {
	enrollFn    func(ctx context.Context, factorName, subject string, params authfactors.EnrollParams) (*authfactors.Enrollment, error)
	challengeFn func(ctx context.Context, enrollmentID string) (*authfactors.Challenge, error)
	verifyFn    func(ctx context.Context, factorName, challengeID string, response *authfactors.Response) error
	listFn      func(ctx context.Context, subject string) ([]*authfactors.Enrollment, error)
	revokeFn    func(ctx context.Context, enrollmentID string) error
}

var _ service.AuthFactorServicer = (*mockAuthFactorService)(nil)

func newMockAuthFactorService() *mockAuthFactorService { return &mockAuthFactorService{} }

func (m *mockAuthFactorService) EnrollFactor(ctx context.Context, factorName, subject string, params authfactors.EnrollParams) (*authfactors.Enrollment, error) {
	if m.enrollFn != nil {
		return m.enrollFn(ctx, factorName, subject, params)
	}
	return &authfactors.Enrollment{
		EnrollmentID: "enroll-1",
		FactorName:   factorName,
		UserID:       subject,
		TenantID:     params.TenantID,
		EnrolledAt:   time.Now(),
	}, nil
}

func (m *mockAuthFactorService) ChallengeFactor(ctx context.Context, enrollmentID string) (*authfactors.Challenge, error) {
	if m.challengeFn != nil {
		return m.challengeFn(ctx, enrollmentID)
	}
	return &authfactors.Challenge{
		ChallengeID:  "challenge-1",
		EnrollmentID: enrollmentID,
		Nonce:        []byte("nonce"),
		ExpiresAt:    time.Now().Add(5 * time.Minute),
	}, nil
}

func (m *mockAuthFactorService) VerifyFactor(ctx context.Context, factorName, challengeID string, response *authfactors.Response) error {
	if m.verifyFn != nil {
		return m.verifyFn(ctx, factorName, challengeID, response)
	}
	return nil
}

func (m *mockAuthFactorService) ListFactors(ctx context.Context, subject string) ([]*authfactors.Enrollment, error) {
	if m.listFn != nil {
		return m.listFn(ctx, subject)
	}
	return []*authfactors.Enrollment{
		{EnrollmentID: "e1", FactorName: "pkcs11", UserID: subject, EnrolledAt: time.Now()},
	}, nil
}

func (m *mockAuthFactorService) RevokeFactor(ctx context.Context, enrollmentID string) error {
	if m.revokeFn != nil {
		return m.revokeFn(ctx, enrollmentID)
	}
	return nil
}

// ---------------------------------------------------------------------------
// handleAuthFactorEnroll
// ---------------------------------------------------------------------------

func TestHandleAuthFactorEnroll_NilService(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})
	payload, _ := json.Marshal(quicEnrollFactorRequest{FactorName: "pkcs11", Subject: "alice"})

	_, err := srv.handleAuthFactorEnroll(context.Background(), payload)
	if err == nil {
		t.Fatal("expected ServiceNotConfiguredError")
	}
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected *ServiceNotConfiguredError, got %T", err)
	}
}

func TestHandleAuthFactorEnroll_MissingFields(t *testing.T) {
	svc := newMockAuthFactorService()
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithAuthFactorService(svc))
	// Only subject, missing factor_name
	payload, _ := json.Marshal(quicEnrollFactorRequest{Subject: "alice"})

	_, err := srv.handleAuthFactorEnroll(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error for missing factor_name")
	}
	var ue *UnmarshalError
	if !errors.As(err, &ue) {
		t.Fatalf("expected *UnmarshalError, got %T", err)
	}
	var mf *missingFieldTypeError
	if !errors.As(err, &mf) {
		t.Fatalf("expected wrapped *missingFieldTypeError, got %v", err)
	}
	if want := "quic: failed to unmarshal request: factor_name and subject are required"; err.Error() != want {
		t.Errorf("error = %q, want %q", err.Error(), want)
	}
}

func TestHandleAuthFactorEnroll_Success(t *testing.T) {
	svc := newMockAuthFactorService()
	svc.enrollFn = func(_ context.Context, factorName, subject string, params authfactors.EnrollParams) (*authfactors.Enrollment, error) {
		return &authfactors.Enrollment{
			EnrollmentID: "e-42",
			FactorName:   factorName,
			UserID:       subject,
			TenantID:     params.TenantID,
			EnrolledAt:   time.Now(),
		}, nil
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithAuthFactorService(svc))

	payload, _ := json.Marshal(quicEnrollFactorRequest{FactorName: "piv", Subject: "bob", TenantID: "tenant-1"})
	resp, err := srv.handleAuthFactorEnroll(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var out map[string]any
	if err := json.Unmarshal(resp, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if out["enrollment_id"] != "e-42" {
		t.Errorf("expected enrollment_id 'e-42', got %v", out["enrollment_id"])
	}
	if out["factor_name"] != "piv" {
		t.Errorf("expected factor_name 'piv', got %v", out["factor_name"])
	}
}

func TestHandleAuthFactorEnroll_UnmarshalError(t *testing.T) {
	svc := newMockAuthFactorService()
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithAuthFactorService(svc))

	_, err := srv.handleAuthFactorEnroll(context.Background(), []byte(`{bad json`))
	if err == nil {
		t.Fatal("expected error")
	}
	var ue *UnmarshalError
	if !errors.As(err, &ue) {
		t.Fatalf("expected *UnmarshalError, got %T", err)
	}
}

func TestHandleAuthFactorEnroll_ServiceError(t *testing.T) {
	svc := newMockAuthFactorService()
	svc.enrollFn = func(_ context.Context, _, _ string, _ authfactors.EnrollParams) (*authfactors.Enrollment, error) {
		return nil, errors.New("enroll failed")
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithAuthFactorService(svc))
	payload, _ := json.Marshal(quicEnrollFactorRequest{FactorName: "pkcs11", Subject: "alice"})

	_, err := srv.handleAuthFactorEnroll(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error")
	}
	if err.Error() != "enroll failed" {
		t.Errorf("expected 'enroll failed', got %q", err.Error())
	}
}

// ---------------------------------------------------------------------------
// handleAuthFactorChallenge
// ---------------------------------------------------------------------------

func TestHandleAuthFactorChallenge_NilService(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})
	payload, _ := json.Marshal(quicChallengeFactorRequest{EnrollmentID: "e1"})

	_, err := srv.handleAuthFactorChallenge(context.Background(), payload)
	if err == nil {
		t.Fatal("expected ServiceNotConfiguredError")
	}
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected *ServiceNotConfiguredError, got %T", err)
	}
}

func TestHandleAuthFactorChallenge_MissingEnrollmentID(t *testing.T) {
	svc := newMockAuthFactorService()
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithAuthFactorService(svc))
	payload, _ := json.Marshal(quicChallengeFactorRequest{})

	_, err := srv.handleAuthFactorChallenge(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error for missing enrollment_id")
	}
	var ue *UnmarshalError
	if !errors.As(err, &ue) {
		t.Fatalf("expected *UnmarshalError, got %T", err)
	}
}

func TestHandleAuthFactorChallenge_Success(t *testing.T) {
	svc := newMockAuthFactorService()
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithAuthFactorService(svc))

	payload, _ := json.Marshal(quicChallengeFactorRequest{EnrollmentID: "e1"})
	resp, err := srv.handleAuthFactorChallenge(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var out map[string]any
	if err := json.Unmarshal(resp, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if out["challenge_id"] != "challenge-1" {
		t.Errorf("expected challenge_id 'challenge-1', got %v", out["challenge_id"])
	}
}

func TestHandleAuthFactorChallenge_ServiceError(t *testing.T) {
	svc := newMockAuthFactorService()
	svc.challengeFn = func(_ context.Context, _ string) (*authfactors.Challenge, error) {
		return nil, errors.New("not found")
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithAuthFactorService(svc))
	payload, _ := json.Marshal(quicChallengeFactorRequest{EnrollmentID: "e1"})

	_, err := srv.handleAuthFactorChallenge(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error")
	}
}

// TestAuthFactorHandlers_SealedAfterResolve drives every QUIC auth-factor
// frame handler with the error a tenant sealing between Resolve and the store
// operation actually produces — seal.ErrSealed, asserted end to end against a
// real barrier in pkg/service — and asserts the status the dispatcher sends
// for it (mapServiceError) is StatusUnavailable.
func TestAuthFactorHandlers_SealedAfterResolve(t *testing.T) {
	svc := newMockAuthFactorService()
	svc.enrollFn = func(context.Context, string, string, authfactors.EnrollParams) (*authfactors.Enrollment, error) {
		return nil, seal.ErrSealed
	}
	svc.challengeFn = func(context.Context, string) (*authfactors.Challenge, error) { return nil, seal.ErrSealed }
	svc.verifyFn = func(context.Context, string, string, *authfactors.Response) error { return seal.ErrSealed }
	svc.listFn = func(context.Context, string) ([]*authfactors.Enrollment, error) {
		return nil, &service.AuthFactorListReadError{Key: "__sys:authfactor/e1", Err: seal.ErrSealed}
	}
	svc.revokeFn = func(context.Context, string) error { return seal.ErrSealed }
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithAuthFactorService(svc))
	ctx := context.Background()

	mustJSON := func(v any) []byte {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		return b
	}
	tests := []struct {
		name    string
		handler func(context.Context, []byte) ([]byte, error)
		payload []byte
	}{
		{"enroll", srv.handleAuthFactorEnroll, mustJSON(quicEnrollFactorRequest{FactorName: "piv", Subject: "u1"})},
		{"challenge", srv.handleAuthFactorChallenge, mustJSON(quicChallengeFactorRequest{EnrollmentID: "e1"})},
		{"verify", srv.handleAuthFactorVerify, mustJSON(quicVerifyFactorRequest{ChallengeID: "000000000001.c", Value: []byte("sig")})},
		{"list", srv.handleAuthFactorList, mustJSON(quicListFactorsRequest{})},
		{"revoke", srv.handleAuthFactorRevoke, mustJSON(quicRevokeFactorRequest{EnrollmentID: "e1"})},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.handler(ctx, tc.payload)
			if !errors.Is(err, seal.ErrSealed) {
				t.Fatalf("handler error = %v, want it to carry seal.ErrSealed", err)
			}
			if got, _ := mapServiceError(err); got != wire.StatusUnavailable {
				t.Errorf("status = %s, want %s", wire.StatusName(got), wire.StatusName(wire.StatusUnavailable))
			}
		})
	}
}

// ---------------------------------------------------------------------------
// handleAuthFactorVerify
// ---------------------------------------------------------------------------

func TestHandleAuthFactorVerify_NilService(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})
	payload, _ := json.Marshal(quicVerifyFactorRequest{ChallengeID: "c1", Value: []byte("sig")})

	_, err := srv.handleAuthFactorVerify(context.Background(), payload)
	if err == nil {
		t.Fatal("expected ServiceNotConfiguredError")
	}
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected *ServiceNotConfiguredError, got %T", err)
	}
}

func TestHandleAuthFactorVerify_MissingChallengeID(t *testing.T) {
	svc := newMockAuthFactorService()
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithAuthFactorService(svc))
	payload, _ := json.Marshal(quicVerifyFactorRequest{Value: []byte("sig")})

	_, err := srv.handleAuthFactorVerify(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error for missing challenge_id")
	}
}

func TestHandleAuthFactorVerify_Success(t *testing.T) {
	svc := newMockAuthFactorService()
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithAuthFactorService(svc))
	payload, _ := json.Marshal(quicVerifyFactorRequest{ChallengeID: "c1", Value: []byte("sig")})

	resp, err := srv.handleAuthFactorVerify(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var out map[string]string
	if err := json.Unmarshal(resp, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if out["status"] != "verified" {
		t.Errorf("expected status 'verified', got %q", out["status"])
	}
}

func TestHandleAuthFactorVerify_ServiceError(t *testing.T) {
	svc := newMockAuthFactorService()
	svc.verifyFn = func(_ context.Context, _, _ string, _ *authfactors.Response) error {
		return errors.New("sig mismatch")
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithAuthFactorService(svc))
	payload, _ := json.Marshal(quicVerifyFactorRequest{ChallengeID: "c1", Value: []byte("bad")})

	_, err := srv.handleAuthFactorVerify(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error")
	}
}

// ---------------------------------------------------------------------------
// handleAuthFactorList
// ---------------------------------------------------------------------------

func TestHandleAuthFactorList_NilService(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})

	_, err := srv.handleAuthFactorList(context.Background(), []byte(`{}`))
	if err == nil {
		t.Fatal("expected ServiceNotConfiguredError")
	}
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected *ServiceNotConfiguredError, got %T", err)
	}
}

func TestHandleAuthFactorList_Success(t *testing.T) {
	svc := newMockAuthFactorService()
	svc.listFn = func(_ context.Context, subject string) ([]*authfactors.Enrollment, error) {
		return []*authfactors.Enrollment{
			{EnrollmentID: "e1", FactorName: "pkcs11", UserID: subject, EnrolledAt: time.Now()},
			{EnrollmentID: "e2", FactorName: "piv", UserID: subject, EnrolledAt: time.Now(),
				RevokedAt: time.Now().Add(-time.Hour)},
		}, nil
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithAuthFactorService(svc))
	payload, _ := json.Marshal(quicListFactorsRequest{Subject: "alice"})

	resp, err := srv.handleAuthFactorList(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var out map[string]any
	if err := json.Unmarshal(resp, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	total, _ := out["total"].(float64)
	if int(total) != 2 {
		t.Errorf("expected total=2, got %v", out["total"])
	}
}

func TestHandleAuthFactorList_ServiceError(t *testing.T) {
	svc := newMockAuthFactorService()
	svc.listFn = func(_ context.Context, _ string) ([]*authfactors.Enrollment, error) {
		return nil, errors.New("db error")
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithAuthFactorService(svc))

	_, err := srv.handleAuthFactorList(context.Background(), nil)
	if err == nil {
		t.Fatal("expected error")
	}
}

// ---------------------------------------------------------------------------
// handleAuthFactorRevoke
// ---------------------------------------------------------------------------

func TestHandleAuthFactorRevoke_NilService(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})
	payload, _ := json.Marshal(quicRevokeFactorRequest{EnrollmentID: "e1"})

	_, err := srv.handleAuthFactorRevoke(context.Background(), payload)
	if err == nil {
		t.Fatal("expected ServiceNotConfiguredError")
	}
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected *ServiceNotConfiguredError, got %T", err)
	}
}

func TestHandleAuthFactorRevoke_MissingEnrollmentID(t *testing.T) {
	svc := newMockAuthFactorService()
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithAuthFactorService(svc))
	payload, _ := json.Marshal(quicRevokeFactorRequest{})

	_, err := srv.handleAuthFactorRevoke(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error for missing enrollment_id")
	}
}

func TestHandleAuthFactorRevoke_Success(t *testing.T) {
	called := false
	svc := newMockAuthFactorService()
	svc.revokeFn = func(_ context.Context, id string) error {
		called = true
		if id != "e1" {
			return errors.New("unexpected id: " + id)
		}
		return nil
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithAuthFactorService(svc))
	payload, _ := json.Marshal(quicRevokeFactorRequest{EnrollmentID: "e1"})

	resp, err := srv.handleAuthFactorRevoke(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !called {
		t.Error("expected RevokeFactor to be called")
	}
	var out map[string]string
	if err := json.Unmarshal(resp, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if out["status"] != "revoked" {
		t.Errorf("expected status 'revoked', got %q", out["status"])
	}
}

func TestHandleAuthFactorRevoke_ServiceError(t *testing.T) {
	svc := newMockAuthFactorService()
	svc.revokeFn = func(_ context.Context, _ string) error {
		return errors.New("revoke failed")
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithAuthFactorService(svc))
	payload, _ := json.Marshal(quicRevokeFactorRequest{EnrollmentID: "e1"})

	_, err := srv.handleAuthFactorRevoke(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error")
	}
}

// ---------------------------------------------------------------------------
// WithAuthFactorService option
// ---------------------------------------------------------------------------

func TestWithAuthFactorService_SetsField(t *testing.T) {
	svc := newMockAuthFactorService()
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithAuthFactorService(svc))
	if srv.authFactorSvc == nil {
		t.Error("expected authFactorSvc to be set")
	}
}
