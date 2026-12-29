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

package embedded

import (
	"context"
	"errors"
	"maps"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ---------------------------------------------------------------------------
// In-memory user auth factor service
// ---------------------------------------------------------------------------

// memUserAuthFactorService is a tiny in-memory implementation of
// service.UserAuthFactorServicer used to drive the FactorClient tests
// without the full KV backend.
type memUserAuthFactorService struct {
	mu      sync.Mutex
	factors map[string]*auth.AuthFactor
}

func newMemUserAuthFactorService() *memUserAuthFactorService {
	return &memUserAuthFactorService{factors: make(map[string]*auth.AuthFactor)}
}

func (m *memUserAuthFactorService) Add(_ context.Context, userID uint64, factor *auth.AuthFactor) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if userID == 0 {
		return &auth.InvalidFactorError{Reason: "userID zero"}
	}
	if factor == nil {
		return &auth.InvalidFactorError{Reason: "factor nil"}
	}
	if !factor.Type.IsValid() {
		return &auth.FactorTypeUnsupportedError{Type: string(factor.Type)}
	}
	if len(factor.Credential) == 0 {
		return &auth.InvalidFactorError{Reason: "empty credential"}
	}
	for _, existing := range m.factors {
		if existing.Type == factor.Type && string(existing.Credential) == string(factor.Credential) {
			return &auth.FactorAlreadyExistsError{Type: factor.Type, FactorID: existing.ID}
		}
	}
	factor.UserID = userID
	if factor.ID == "" {
		factor.ID = uuid.NewString()
	}
	if factor.RegisteredAt.IsZero() {
		factor.RegisteredAt = time.Now().UTC()
	}
	m.factors[factor.ID] = factor.Clone()
	return nil
}

func (m *memUserAuthFactorService) List(_ context.Context, userID uint64) ([]*auth.AuthFactor, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*auth.AuthFactor, 0, len(m.factors))
	for _, f := range m.factors {
		if f.UserID == userID {
			out = append(out, f.Clone())
		}
	}
	return out, nil
}

func (m *memUserAuthFactorService) Get(_ context.Context, factorID string) (*auth.AuthFactor, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	f, ok := m.factors[factorID]
	if !ok {
		return nil, &auth.FactorNotFoundError{FactorID: factorID}
	}
	return f.Clone(), nil
}

func (m *memUserAuthFactorService) LookupByCredentialKey(_ context.Context, t auth.AuthFactorType, key []byte) (*auth.AuthFactor, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, f := range m.factors {
		if f.Type == t && string(f.Credential) == string(key) {
			if f.RevokedAt != nil {
				return nil, &auth.FactorRevokedError{FactorID: f.ID}
			}
			return f.Clone(), nil
		}
	}
	return nil, &auth.FactorNotFoundError{}
}

func (m *memUserAuthFactorService) Remove(_ context.Context, factorID string, _ bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	f, ok := m.factors[factorID]
	if !ok {
		return &auth.FactorNotFoundError{FactorID: factorID}
	}
	now := time.Now().UTC()
	f.RevokedAt = &now
	return nil
}

func (m *memUserAuthFactorService) Delete(_ context.Context, factorID string, _ bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	f, ok := m.factors[factorID]
	if !ok {
		return &auth.FactorNotFoundError{FactorID: factorID}
	}
	if f.RevokedAt != nil {
		return &auth.FactorRevokedError{FactorID: factorID}
	}
	delete(m.factors, factorID)
	return nil
}

func (m *memUserAuthFactorService) Rotate(_ context.Context, _ string, _ *auth.AuthFactor) error {
	return errors.New("not implemented")
}

func (m *memUserAuthFactorService) Relabel(_ context.Context, _ string, _ string) error {
	return errors.New("not implemented")
}

// AddConditional refuses: this double keeps no guarded factor-set record,
// which is exactly the store the real service refuses a conditional add on.
// Tests of the conditional add build the real service over a memory store.
func (m *memUserAuthFactorService) AddConditional(_ context.Context, _ uint64, _ *auth.AuthFactor, _ auth.FactorAddCondition) (uint64, error) {
	return 0, service.ErrUserAuthFactorAtomicStoreRequired
}

// FactorSetVersion refuses for the same reason AddConditional does.
func (m *memUserAuthFactorService) FactorSetVersion(_ context.Context, _ uint64) (uint64, error) {
	return 0, service.ErrUserAuthFactorAtomicStoreRequired
}

func (m *memUserAuthFactorService) MarkUsed(_ context.Context, factorID string, ts time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	f, ok := m.factors[factorID]
	if !ok {
		return &auth.FactorNotFoundError{FactorID: factorID}
	}
	t := ts
	f.LastUsedAt = &t
	return nil
}

// RecordUsage compares the record it holds with seen as the service does,
// then stores the counter and the last use.
func (m *memUserAuthFactorService) RecordUsage(_ context.Context, seen *auth.AuthFactor, signCount uint32, usedAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	f, ok := m.factors[seen.ID]
	if !ok {
		return &auth.FactorNotFoundError{FactorID: seen.ID}
	}
	same := func(a, b *time.Time) bool {
		return (a == nil) == (b == nil) && (a == nil || a.Equal(*b))
	}
	held, hasHeld := f.Metadata[auth.MetadataPasskeySignCount]
	want, hasWant := seen.Metadata[auth.MetadataPasskeySignCount]
	if hasHeld != hasWant || held != want || !same(f.LastUsedAt, seen.LastUsedAt) || !same(f.RevokedAt, seen.RevokedAt) {
		return &auth.FactorUsageConflictError{FactorID: seen.ID}
	}
	// A new map: callers may hold the record whose metadata this one shares.
	metadata := make(map[string]string, len(f.Metadata)+1)
	maps.Copy(metadata, f.Metadata)
	metadata[auth.MetadataPasskeySignCount] = strconv.FormatUint(uint64(signCount), 10)
	f.Metadata = metadata
	f.LastUsedAt = &usedAt
	return nil
}

// ---------------------------------------------------------------------------
// Mock FactorVerifier
// ---------------------------------------------------------------------------

type mockVerifier struct {
	typ     transport.FactorType
	verifyF func(ctx context.Context, factor *auth.AuthFactor, challenge transport.VerifyChallenge) error
	// signCount is the counter of the usage returned with an accepted proof;
	// noUsage returns none.
	signCount uint32
	noUsage   bool
}

func (v *mockVerifier) Type() transport.FactorType { return v.typ }
func (v *mockVerifier) Verify(ctx context.Context, factor *auth.AuthFactor, challenge transport.VerifyChallenge) (*transport.FactorUsage, error) {
	if v.verifyF != nil {
		if err := v.verifyF(ctx, factor, challenge); err != nil {
			return nil, err
		}
	}
	if v.noUsage {
		return nil, nil
	}
	return &transport.FactorUsage{SignCount: v.signCount}, nil
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func newFactorTransport(t *testing.T, opts ...Option) *Transport {
	t.Helper()
	defaults := []Option{
		WithUserAuthFactorService(newMemUserAuthFactorService()),
	}
	tr, err := New(newMockKVService(), &mockAdminService{}, append(defaults, opts...)...)
	if err != nil {
		t.Fatalf("failed to create transport: %v", err)
	}
	return tr
}

// ---------------------------------------------------------------------------
// Enroll
// ---------------------------------------------------------------------------

func TestFactorClient_Enroll_Happy(t *testing.T) {
	tr := newFactorTransport(t)
	fc := tr.FactorClient()

	err := fc.Enroll(context.Background(), 1, transport.Factor{
		Type:       transport.FactorTypeFIDO2,
		Label:      "yubikey",
		Credential: []byte("cred-1"),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got, err := fc.List(context.Background(), 1)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected 1 factor, got %d", len(got))
	}
	if got[0].Label != "yubikey" {
		t.Errorf("expected label yubikey, got %q", got[0].Label)
	}
}

func TestFactorClient_Enroll_InvalidType(t *testing.T) {
	tr := newFactorTransport(t)
	fc := tr.FactorClient()

	err := fc.Enroll(context.Background(), 1, transport.Factor{
		Type:       transport.FactorType("bogus"),
		Credential: []byte("x"),
	})
	if err == nil {
		t.Fatal("expected FactorTypeUnsupportedError, got nil")
	}
	var typeErr *transport.FactorTypeUnsupportedError
	if !errors.As(err, &typeErr) {
		t.Errorf("expected *transport.FactorTypeUnsupportedError, got %T", err)
	}
}

func TestFactorClient_Enroll_InvalidUserID(t *testing.T) {
	tr := newFactorTransport(t)
	fc := tr.FactorClient()

	err := fc.Enroll(context.Background(), 0, transport.Factor{
		Type:       transport.FactorTypeFIDO2,
		Credential: []byte("c"),
	})
	if err == nil {
		t.Fatal("expected error for zero user id, got nil")
	}
	var nf *transport.FactorNotFoundError
	if !errors.As(err, &nf) {
		t.Errorf("expected *transport.FactorNotFoundError, got %T", err)
	}
}

func TestFactorClient_Enroll_DuplicateCredential(t *testing.T) {
	tr := newFactorTransport(t)
	fc := tr.FactorClient()

	f := transport.Factor{
		Type:       transport.FactorTypePIV,
		Credential: []byte("cred-1"),
	}
	if err := fc.Enroll(context.Background(), 1, f); err != nil {
		t.Fatalf("first enroll: %v", err)
	}

	err := fc.Enroll(context.Background(), 1, f)
	if err == nil {
		t.Fatal("expected FactorAlreadyEnrolledError, got nil")
	}
	var dup *transport.FactorAlreadyEnrolledError
	if !errors.As(err, &dup) {
		t.Errorf("expected *transport.FactorAlreadyEnrolledError, got %T", err)
	}
}

func TestFactorClient_Enroll_MissingService(t *testing.T) {
	tr, err := New(newMockKVService(), &mockAdminService{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	fc := tr.FactorClient()

	err = fc.Enroll(context.Background(), 1, transport.Factor{
		Type:       transport.FactorTypeFIDO2,
		Credential: []byte("c"),
	})
	if err == nil {
		t.Fatal("expected MissingUserAuthFactorServiceError, got nil")
	}
	var miss *MissingUserAuthFactorServiceError
	if !errors.As(err, &miss) {
		t.Errorf("expected *MissingUserAuthFactorServiceError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// List
// ---------------------------------------------------------------------------

func TestFactorClient_List_AfterEnroll(t *testing.T) {
	tr := newFactorTransport(t)
	fc := tr.FactorClient()

	for _, cred := range []string{"a", "b", "c"} {
		if err := fc.Enroll(context.Background(), 1, transport.Factor{
			Type:       transport.FactorTypeFIDO2,
			Credential: []byte(cred),
		}); err != nil {
			t.Fatalf("enroll %s: %v", cred, err)
		}
	}

	got, err := fc.List(context.Background(), 1)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 factors, got %d", len(got))
	}
}

func TestFactorClient_List_InvalidUserID(t *testing.T) {
	tr := newFactorTransport(t)
	fc := tr.FactorClient()

	_, err := fc.List(context.Background(), 0)
	if err == nil {
		t.Fatal("expected error for zero user id, got nil")
	}
	var nf *transport.FactorNotFoundError
	if !errors.As(err, &nf) {
		t.Errorf("expected *transport.FactorNotFoundError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// Remove
// ---------------------------------------------------------------------------

func TestFactorClient_Remove_HidesFromList(t *testing.T) {
	tr := newFactorTransport(t)
	fc := tr.FactorClient()

	// enroll two factors so removing one isn't a "last factor" guard.
	if err := fc.Enroll(context.Background(), 1, transport.Factor{
		Type: transport.FactorTypeFIDO2, Credential: []byte("a"),
	}); err != nil {
		t.Fatalf("enroll: %v", err)
	}
	if err := fc.Enroll(context.Background(), 1, transport.Factor{
		Type: transport.FactorTypeFIDO2, Credential: []byte("b"),
	}); err != nil {
		t.Fatalf("enroll: %v", err)
	}

	listed, err := fc.List(context.Background(), 1)
	if err != nil || len(listed) != 2 {
		t.Fatalf("expected 2, got %d (err=%v)", len(listed), err)
	}
	target := listed[0].ID

	if err := fc.Remove(context.Background(), 1, target); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	after, _ := fc.List(context.Background(), 1)
	for _, f := range after {
		if f.ID == target && f.IsActive() {
			t.Errorf("expected factor %s revoked after remove", target)
		}
	}
}

func TestFactorClient_Remove_NotFound(t *testing.T) {
	tr := newFactorTransport(t)
	fc := tr.FactorClient()

	err := fc.Remove(context.Background(), 1, "missing")
	if err == nil {
		t.Fatal("expected FactorNotFoundError, got nil")
	}
	var nf *transport.FactorNotFoundError
	if !errors.As(err, &nf) {
		t.Errorf("expected *transport.FactorNotFoundError, got %T", err)
	}
}

func TestFactorClient_Remove_EmptyFactorID(t *testing.T) {
	tr := newFactorTransport(t)
	fc := tr.FactorClient()

	err := fc.Remove(context.Background(), 1, "")
	if err == nil {
		t.Fatal("expected FactorNotFoundError for empty id, got nil")
	}
}

// ---------------------------------------------------------------------------
// Verify
// ---------------------------------------------------------------------------

func TestFactorClient_Verify_Happy(t *testing.T) {
	verifier := &mockVerifier{
		typ: transport.FactorTypeFIDO2,
		verifyF: func(_ context.Context, _ *auth.AuthFactor, _ transport.VerifyChallenge) error {
			return nil
		},
	}
	tr := newFactorTransport(t, WithFactorVerifier(verifier))
	fc := tr.FactorClient()

	if err := fc.Enroll(context.Background(), 1, transport.Factor{
		Type: transport.FactorTypeFIDO2, Credential: []byte("c"),
	}); err != nil {
		t.Fatalf("enroll: %v", err)
	}
	listed, _ := fc.List(context.Background(), 1)
	target := listed[0].ID

	got, err := fc.Verify(context.Background(), 1, transport.VerifyChallenge{
		FactorID:  target,
		Type:      transport.FactorTypeFIDO2,
		Nonce:     []byte("n"),
		Signature: []byte("s"),
	})
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if got.FactorID != target {
		t.Errorf("expected FactorID %q, got %q", target, got.FactorID)
	}
	if got.UserID != 1 {
		t.Errorf("expected UserID 1, got %d", got.UserID)
	}
}

func TestFactorClient_Verify_VerifierRejects(t *testing.T) {
	verifier := &mockVerifier{
		typ: transport.FactorTypeFIDO2,
		verifyF: func(_ context.Context, _ *auth.AuthFactor, _ transport.VerifyChallenge) error {
			return errors.New("bad signature")
		},
	}
	tr := newFactorTransport(t, WithFactorVerifier(verifier))
	fc := tr.FactorClient()

	if err := fc.Enroll(context.Background(), 1, transport.Factor{
		Type: transport.FactorTypeFIDO2, Credential: []byte("c"),
	}); err != nil {
		t.Fatalf("enroll: %v", err)
	}
	listed, _ := fc.List(context.Background(), 1)
	target := listed[0].ID

	_, err := fc.Verify(context.Background(), 1, transport.VerifyChallenge{
		FactorID:  target,
		Type:      transport.FactorTypeFIDO2,
		Nonce:     []byte("n"),
		Signature: []byte("s"),
	})
	if err == nil {
		t.Fatal("expected verification failure")
	}
	var ve *transport.FactorVerificationError
	if !errors.As(err, &ve) {
		t.Errorf("expected *transport.FactorVerificationError, got %T", err)
	}
}

func TestFactorClient_Verify_NoVerifier(t *testing.T) {
	tr := newFactorTransport(t)
	fc := tr.FactorClient()

	if err := fc.Enroll(context.Background(), 1, transport.Factor{
		Type: transport.FactorTypeFIDO2, Credential: []byte("c"),
	}); err != nil {
		t.Fatalf("enroll: %v", err)
	}
	listed, _ := fc.List(context.Background(), 1)
	target := listed[0].ID

	_, err := fc.Verify(context.Background(), 1, transport.VerifyChallenge{
		FactorID:  target,
		Type:      transport.FactorTypeFIDO2,
		Nonce:     []byte("n"),
		Signature: []byte("s"),
	})
	if err == nil {
		t.Fatal("expected FactorTypeUnsupportedError, got nil")
	}
	var typeErr *transport.FactorTypeUnsupportedError
	if !errors.As(err, &typeErr) {
		t.Errorf("expected *transport.FactorTypeUnsupportedError, got %T", err)
	}
}

func TestFactorClient_Verify_RevokedFactor(t *testing.T) {
	verifier := &mockVerifier{typ: transport.FactorTypeFIDO2}
	tr := newFactorTransport(t, WithFactorVerifier(verifier))
	fc := tr.FactorClient()

	if err := fc.Enroll(context.Background(), 1, transport.Factor{
		Type: transport.FactorTypeFIDO2, Credential: []byte("a"),
	}); err != nil {
		t.Fatalf("enroll a: %v", err)
	}
	if err := fc.Enroll(context.Background(), 1, transport.Factor{
		Type: transport.FactorTypeFIDO2, Credential: []byte("b"),
	}); err != nil {
		t.Fatalf("enroll b: %v", err)
	}
	listed, _ := fc.List(context.Background(), 1)
	target := listed[0].ID
	if err := fc.Remove(context.Background(), 1, target); err != nil {
		t.Fatalf("remove: %v", err)
	}

	_, err := fc.Verify(context.Background(), 1, transport.VerifyChallenge{
		FactorID:  target,
		Type:      transport.FactorTypeFIDO2,
		Nonce:     []byte("n"),
		Signature: []byte("s"),
	})
	if err == nil {
		t.Fatal("expected verification failure for revoked factor")
	}
	var ve *transport.FactorVerificationError
	if !errors.As(err, &ve) {
		t.Errorf("expected *transport.FactorVerificationError, got %T", err)
	}
}

func TestFactorClient_Verify_CrossUserDenied(t *testing.T) {
	verifier := &mockVerifier{typ: transport.FactorTypeFIDO2}
	tr := newFactorTransport(t, WithFactorVerifier(verifier))
	fc := tr.FactorClient()

	if err := fc.Enroll(context.Background(), 1, transport.Factor{
		Type: transport.FactorTypeFIDO2, Credential: []byte("c"),
	}); err != nil {
		t.Fatalf("enroll: %v", err)
	}
	listed, _ := fc.List(context.Background(), 1)
	target := listed[0].ID

	// Verify under user "2" — must be rejected as not-found.
	_, err := fc.Verify(context.Background(), 2, transport.VerifyChallenge{
		FactorID:  target,
		Type:      transport.FactorTypeFIDO2,
		Nonce:     []byte("n"),
		Signature: []byte("s"),
	})
	if err == nil {
		t.Fatal("expected cross-user verify to be rejected")
	}
	var nf *transport.FactorNotFoundError
	if !errors.As(err, &nf) {
		t.Errorf("expected *transport.FactorNotFoundError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// PKCS#11 factor type — IsValid / round-trip / Enroll / Verify
// ---------------------------------------------------------------------------

func TestFactorType_PKCS11_IsValid(t *testing.T) {
	if !transport.FactorTypePKCS11.IsValid() {
		t.Fatalf("FactorTypePKCS11.IsValid() = false, want true")
	}
	if transport.FactorTypePKCS11.String() != "pkcs11" {
		t.Fatalf("FactorTypePKCS11.String() = %q, want %q", transport.FactorTypePKCS11.String(), "pkcs11")
	}
}

func TestFactorClient_Enroll_PKCS11(t *testing.T) {
	tr := newFactorTransport(t)
	fc := tr.FactorClient()

	err := fc.Enroll(context.Background(), 5, transport.Factor{
		Type:       transport.FactorTypePKCS11,
		Label:      "hsm-slot-0",
		Credential: []byte("pkcs11-spki-sha256-32bytesxxxxxxxxxx"),
		Metadata: map[string]string{
			"public_key_pem": "fake-pem-placeholder",
			"slot":           "0",
		},
	})
	if err != nil {
		t.Fatalf("Enroll pkcs11: %v", err)
	}

	listed, err := fc.List(context.Background(), 5)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(listed) != 1 {
		t.Fatalf("expected 1 factor, got %d", len(listed))
	}
	if listed[0].Type != transport.FactorTypePKCS11 {
		t.Fatalf("expected type pkcs11, got %q", listed[0].Type)
	}
	if listed[0].Label != "hsm-slot-0" {
		t.Fatalf("expected label hsm-slot-0, got %q", listed[0].Label)
	}
}

func TestFactorClient_Verify_PKCS11_Happy(t *testing.T) {
	verifier := &mockVerifier{
		typ: transport.FactorTypePKCS11,
		verifyF: func(_ context.Context, _ *auth.AuthFactor, _ transport.VerifyChallenge) error {
			return nil
		},
	}
	tr := newFactorTransport(t, WithFactorVerifier(verifier))
	fc := tr.FactorClient()

	if err := fc.Enroll(context.Background(), 7, transport.Factor{
		Type:       transport.FactorTypePKCS11,
		Credential: []byte("pkcs11-spki-hash"),
	}); err != nil {
		t.Fatalf("enroll: %v", err)
	}
	listed, _ := fc.List(context.Background(), 7)
	target := listed[0].ID

	got, err := fc.Verify(context.Background(), 7, transport.VerifyChallenge{
		FactorID:  target,
		Type:      transport.FactorTypePKCS11,
		Nonce:     []byte("nonce"),
		Signature: []byte("sig"),
	})
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if got.Type != transport.FactorTypePKCS11 {
		t.Fatalf("expected type pkcs11, got %q", got.Type)
	}
}

func TestFactorClient_Verify_PKCS11_Rejected(t *testing.T) {
	verifier := &mockVerifier{
		typ: transport.FactorTypePKCS11,
		verifyF: func(_ context.Context, _ *auth.AuthFactor, _ transport.VerifyChallenge) error {
			return errors.New("bad signature")
		},
	}
	tr := newFactorTransport(t, WithFactorVerifier(verifier))
	fc := tr.FactorClient()

	if err := fc.Enroll(context.Background(), 8, transport.Factor{
		Type:       transport.FactorTypePKCS11,
		Credential: []byte("pkcs11-cred"),
	}); err != nil {
		t.Fatalf("enroll: %v", err)
	}
	listed, _ := fc.List(context.Background(), 8)
	target := listed[0].ID

	_, err := fc.Verify(context.Background(), 8, transport.VerifyChallenge{
		FactorID:  target,
		Type:      transport.FactorTypePKCS11,
		Nonce:     []byte("n"),
		Signature: []byte("bad"),
	})
	if err == nil {
		t.Fatal("expected verification failure")
	}
	var ve *transport.FactorVerificationError
	if !errors.As(err, &ve) {
		t.Errorf("expected *transport.FactorVerificationError, got %T", err)
	}
}

func TestFactorTypeToDomain_AllBranches(t *testing.T) {
	tests := []struct {
		in   transport.FactorType
		want string
	}{
		{transport.FactorTypeMTLS, "mtls"},
		{transport.FactorTypeFIDO2, "fido2"},
		{transport.FactorTypePIV, "piv"},
		{transport.FactorTypePKCS11, "pkcs11"},
		{transport.FactorType("custom"), "custom"},
	}
	for _, tt := range tests {
		got := factorTypeToDomain(tt.in)
		if string(got) != tt.want {
			t.Errorf("factorTypeToDomain(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestFactorTypeFromDomain_AllBranches(t *testing.T) {
	tests := []struct {
		in   string
		want transport.FactorType
	}{
		{"mtls", transport.FactorTypeMTLS},
		{"fido2", transport.FactorTypeFIDO2},
		{"piv", transport.FactorTypePIV},
		{"pkcs11", transport.FactorTypePKCS11},
		{"custom", transport.FactorType("custom")},
	}
	for _, tt := range tests {
		got := factorTypeFromDomain(auth.AuthFactorType(tt.in))
		if got != tt.want {
			t.Errorf("factorTypeFromDomain(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestFactorToTransport_NonNilWithMetadata(t *testing.T) {
	f := &auth.AuthFactor{
		ID:       "factor-42",
		Type:     auth.AuthFactorType("fido2"),
		Label:    "hw-key",
		Metadata: map[string]string{"key": "value"},
	}
	got := factorToTransport(f)
	if got.ID != "factor-42" {
		t.Errorf("expected ID factor-42, got %q", got.ID)
	}
	if got.Type != transport.FactorTypeFIDO2 {
		t.Errorf("expected type fido2, got %q", got.Type)
	}
	if got.Label != "hw-key" {
		t.Errorf("expected label hw-key, got %q", got.Label)
	}
	if got.Metadata["key"] != "value" {
		t.Errorf("metadata not copied: %v", got.Metadata)
	}
}

func TestFactorToDomain_WithMetadata(t *testing.T) {
	f := transport.Factor{
		ID:       "factor-5",
		Type:     transport.FactorTypeMTLS,
		Label:    "cert",
		Metadata: map[string]string{"env": "prod"},
	}
	got := factorToDomain(10, f)
	if got.UserID != 10 {
		t.Errorf("expected UserID=10, got %d", got.UserID)
	}
	if got.Type != auth.AuthFactorMTLS {
		t.Errorf("expected type mtls, got %q", got.Type)
	}
	if got.Metadata["env"] != "prod" {
		t.Errorf("metadata not copied: %v", got.Metadata)
	}
}

func TestMapFactorError_AllBranches(t *testing.T) {
	if err := mapFactorError(nil); err != nil {
		t.Errorf("expected nil, got %v", err)
	}

	{
		err := mapFactorError(&auth.FactorNotFoundError{FactorID: "fid-7"})
		var te *transport.FactorNotFoundError
		if !errors.As(err, &te) {
			t.Errorf("expected FactorNotFoundError, got %T", err)
		}
	}

	{
		err := mapFactorError(&auth.FactorTypeUnsupportedError{Type: "unknown"})
		var te *transport.FactorTypeUnsupportedError
		if !errors.As(err, &te) {
			t.Errorf("expected FactorTypeUnsupportedError, got %T", err)
		}
	}

	{
		err := mapFactorError(&auth.FactorAlreadyExistsError{Type: auth.AuthFactorType("fido2"), FactorID: "fid-3"})
		var te *transport.FactorAlreadyEnrolledError
		if !errors.As(err, &te) {
			t.Errorf("expected FactorAlreadyEnrolledError, got %T", err)
		}
	}

	plain := errors.New("unexpected")
	if err := mapFactorError(plain); err != plain {
		t.Errorf("expected pass-through, got %T: %v", err, err)
	}
}

// TestFactorClient_Verify_PasskeyWithoutUsageRefused: a standalone passkey
// verification holds the contract of a login, and the other types keep their
// best-effort last use.
func TestFactorClient_Verify_PasskeyWithoutUsageRefused(t *testing.T) {
	for name, tc := range map[string]struct {
		typ          transport.FactorType
		noUsage      bool
		recorderless bool
		refused      bool
		wantCount    string
	}{
		"passkey without usage":    {typ: transport.FactorTypeFIDO2, noUsage: true, refused: true},
		"passkey with usage":       {typ: transport.FactorTypeFIDO2, wantCount: "5"},
		"passkey without recorder": {typ: transport.FactorTypeFIDO2, recorderless: true, refused: true},
		"piv without usage":        {typ: transport.FactorTypePIV, noUsage: true},
	} {
		t.Run(name, func(t *testing.T) {
			factors := newMemUserAuthFactorService()
			if err := factors.Add(context.Background(), 7, &auth.AuthFactor{
				ID: "f", UserID: 7, Type: factorTypeToDomain(tc.typ), Credential: []byte("cred"),
			}); err != nil {
				t.Fatalf("Add: %v", err)
			}
			var svc service.UserAuthFactorServicer = factors
			if tc.recorderless {
				svc = recorderlessFactorService{factors}
			}
			tr := newFactorTransport(t, WithUserAuthFactorService(svc),
				WithFactorVerifier(&mockVerifier{typ: tc.typ, noUsage: tc.noUsage, signCount: 5}))

			result, err := tr.FactorClient().Verify(context.Background(), 7, transport.VerifyChallenge{
				Type: tc.typ, FactorID: "f", Signature: []byte("sig"),
			})
			stored, getErr := factors.Get(context.Background(), "f")
			if getErr != nil {
				t.Fatalf("Get: %v", getErr)
			}
			if got := stored.Metadata[auth.MetadataPasskeySignCount]; got != tc.wantCount {
				t.Errorf("stored sign count = %q, want %q", got, tc.wantCount)
			}
			if tc.refused {
				var refused *transport.FactorVerificationError
				if !errors.As(err, &refused) || refused.FactorID != "f" || result != nil {
					t.Fatalf("Verify = %+v, %v, want FactorVerificationError and no result", result, err)
				}
				if stored.LastUsedAt != nil {
					t.Errorf("a refused verification set LastUsedAt to %v", stored.LastUsedAt)
				}
				return
			}
			if err != nil || result == nil {
				t.Fatalf("Verify = %+v, %v, want a result", result, err)
			}
			if stored.LastUsedAt == nil {
				t.Error("LastUsedAt not set")
			}
		})
	}
}
