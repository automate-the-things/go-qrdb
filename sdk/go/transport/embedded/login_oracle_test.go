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
	"crypto/sha256"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// markRecordingStore is the in-memory factor service, recording every
// MarkUsed it is asked for.
type markRecordingStore struct {
	*memUserAuthFactorService
	calls atomic.Int32
	done  chan string
	// usages counts the RecordUsage calls.
	usages atomic.Int32
}

func (s *markRecordingStore) RecordUsage(ctx context.Context, seen *auth.AuthFactor, signCount uint32, usedAt time.Time) error {
	s.usages.Add(1)
	return s.memUserAuthFactorService.RecordUsage(ctx, seen, signCount, usedAt)
}

// signCount returns the signature counter stored for id, "" for none.
func (s *markRecordingStore) signCount(t *testing.T, id string) string {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	f, ok := s.factors[id]
	if !ok {
		t.Fatalf("factor %q not in the store", id)
	}
	return f.Metadata[auth.MetadataPasskeySignCount]
}

func (s *markRecordingStore) MarkUsed(ctx context.Context, id string, ts time.Time) error {
	err := s.memUserAuthFactorService.MarkUsed(ctx, id, ts)
	s.calls.Add(1)
	select {
	case s.done <- id:
	default:
	}
	return err
}

// lastUsed returns the factor's LastUsedAt as the store holds it.
func (s *markRecordingStore) lastUsed(t *testing.T, id string) *time.Time {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	f, ok := s.factors[id]
	if !ok {
		t.Fatalf("factor %q not in the store", id)
	}
	return f.LastUsedAt
}

// refusingVerifier rejects every proof.
type refusingVerifier struct{ typ transport.FactorType }

func (v refusingVerifier) Type() transport.FactorType { return v.typ }

func (refusingVerifier) Verify(context.Context, *auth.AuthFactor, transport.VerifyChallenge) (*transport.FactorUsage, error) {
	return nil, errors.New("signature does not verify")
}

const markUsedFactorID = "factor-markused"

// newMarkUsedFixture enrols one factor of type typ for user 7 (active or not)
// and registers v as its verifier; a nil v registers none.
func newMarkUsedFixture(t *testing.T, typ auth.AuthFactorType, active bool, v FactorVerifier) (*failClosedFixture, []byte, *markRecordingStore, *auth.LoginResolver) {
	t.Helper()
	cred := sha256.Sum256([]byte("markused-credential"))
	store := &markRecordingStore{memUserAuthFactorService: newMemUserAuthFactorService(), done: make(chan string, 1)}
	if err := store.Add(context.Background(), 7, &auth.AuthFactor{
		ID:         markUsedFactorID,
		UserID:     7,
		Type:       typ,
		Credential: cred[:],
	}); err != nil {
		t.Fatalf("Add factor: %v", err)
	}
	lifecycle := "active"
	if !active {
		lifecycle = "disabled"
	}
	lookup := &memUserLookup{principals: map[uint64]*auth.Principal{
		7: {ID: 7, Username: "alice", Active: active, Lifecycle: lifecycle},
	}}
	issuer := newMemSessionIssuer()
	resolver := auth.NewLoginResolver(store, lookup)
	opts := []Option{
		WithUserAuthFactorService(store),
		WithUserService(lookupUserService(lookup)),
		WithLoginResolver(resolver),
		WithSessionIssuer(issuer),
		WithRoleService(newLoginRoleStore(t)),
	}
	if v != nil {
		opts = append(opts, WithFactorVerifier(v))
	}
	tr, err := New(newMockKVService(), &mockAdminService{}, opts...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return &failClosedFixture{tr: tr, issuer: issuer}, cred[:], store, resolver
}

// TestFinishLogin_NoEnrollmentOracle: a login with no registered verifier
// for its type, or without the signature its type requires, is refused
// before the lookup key is resolved, so an enrolled and an unenrolled key
// get the same error and the ceremony does not reveal which keys are
// enrolled (#1803).
func TestFinishLogin_NoEnrollmentOracle(t *testing.T) {
	unenrolled := sha256.Sum256([]byte("never-enrolled"))
	cases := []struct {
		name     string
		verifier FactorVerifier
		sig      []byte
		want     any
	}{
		{name: "no verifier", sig: testLoginProof, want: new(*transport.FactorTypeUnsupportedError)},
		{name: "no signature", verifier: countingVerifier{typ: transport.FactorTypeFIDO2, calls: &atomic.Int32{}}, want: new(*transport.FactorVerificationError)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, cred, _, _ := newMarkUsedFixture(t, auth.AuthFactorFIDO2, true, tc.verifier)
			finEnrolled, errEnrolled := f.login(t, context.Background(), transport.FactorTypeFIDO2, cred, tc.sig)
			f.requireNoSession(t, finEnrolled, errEnrolled)
			finUnenrolled, errUnenrolled := f.login(t, context.Background(), transport.FactorTypeFIDO2, unenrolled[:], tc.sig)
			f.requireNoSession(t, finUnenrolled, errUnenrolled)
			if !errors.As(errEnrolled, tc.want) {
				t.Fatalf("enrolled key: err = %T %v, want %T", errEnrolled, errEnrolled, reflect.ValueOf(tc.want).Elem().Interface())
			}
			if reflect.TypeOf(errEnrolled) != reflect.TypeOf(errUnenrolled) || errEnrolled.Error() != errUnenrolled.Error() {
				t.Fatalf("enrolled key err = %T %q, unenrolled key err = %T %q: the errors differ, so the login is an enrollment oracle",
					errEnrolled, errEnrolled, errUnenrolled, errUnenrolled)
			}
		})
	}
}

// TestFinishLogin_RefusedLoginMarksNoFactorUsed: a login refused for any
// reason (an inactive account, a proof that does not verify, no signature)
// leaves the factor's used state unchanged; only an issued session marks it
// used (#1803). The refusal paths start no MarkUsed, so the check after a
// refusal is synchronous.
func TestFinishLogin_RefusedLoginMarksNoFactorUsed(t *testing.T) {
	cases := []struct {
		name     string
		active   bool
		verifier FactorVerifier
		sig      []byte
	}{
		{name: "inactive account", active: false, verifier: countingVerifier{typ: transport.FactorTypeFIDO2, calls: &atomic.Int32{}}, sig: testLoginProof},
		{name: "bad proof", active: true, verifier: refusingVerifier{typ: transport.FactorTypeFIDO2}, sig: testLoginProof},
		{name: "no signature", active: true, verifier: countingVerifier{typ: transport.FactorTypeFIDO2, calls: &atomic.Int32{}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, cred, store, resolver := newMarkUsedFixture(t, auth.AuthFactorFIDO2, tc.active, tc.verifier)
			fin, err := f.login(t, context.Background(), transport.FactorTypeFIDO2, cred, tc.sig)
			f.requireNoSession(t, fin, err)
			// Drain the resolver's scheduled factor updates: MarkUsed runs
			// the store write in a goroutine, so without the drain a
			// refused login that did mark the factor would still pass.
			resolver.Wait()
			if n := store.calls.Load(); n != 0 {
				t.Fatalf("a refused login called MarkUsed %d time(s)", n)
			}
			if n := store.usages.Load(); n != 0 {
				t.Fatalf("a refused login called RecordUsage %d time(s)", n)
			}
			if ts := store.lastUsed(t, markUsedFactorID); ts != nil {
				t.Fatalf("a refused login set LastUsedAt to %v", ts)
			}
		})
	}
}

// TestFinishLogin_IssuedLoginMarksTheFactorUsed is the control: a login that
// issues a session marks its factor used.
func TestFinishLogin_IssuedLoginMarksTheFactorUsed(t *testing.T) {
	f, cred, store, _ := newMarkUsedFixture(t, auth.AuthFactorPIV, true, countingVerifier{typ: transport.FactorTypePIV, calls: &atomic.Int32{}})
	fin, err := f.login(t, context.Background(), transport.FactorTypePIV, cred, testLoginProof)
	if err != nil || fin == nil || fin.Bearer == "" {
		t.Fatalf("login: fin=%+v err=%v", fin, err)
	}
	select {
	case id := <-store.done:
		if id != markUsedFactorID {
			t.Fatalf("MarkUsed(%q), want %q", id, markUsedFactorID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("an issued login never marked its factor used")
	}
	if store.lastUsed(t, markUsedFactorID) == nil {
		t.Fatal("LastUsedAt not set after an issued login")
	}
}

// TestFinishLogin_FailedIssuanceMarksNoFactorUsed pins the order in FinishLogin:
// the factor is marked used only after the session is issued, so a login whose
// proof verifies but whose session issuance fails leaves LastUsedAt untouched.
func TestFinishLogin_FailedIssuanceMarksNoFactorUsed(t *testing.T) {
	calls := &atomic.Int32{}
	f, cred, store, resolver := newMarkUsedFixture(t, auth.AuthFactorPIV, true, countingVerifier{typ: transport.FactorTypePIV, calls: calls})
	errIssue := errors.New("session issuance failed")
	f.issuer.issueFn = func(context.Context, *auth.Identity) (*transport.Session, error) {
		return nil, errIssue
	}
	fin, err := f.login(t, context.Background(), transport.FactorTypePIV, cred, testLoginProof)
	if !errors.Is(err, errIssue) {
		t.Fatalf("login err = %v, want the issuance error", err)
	}
	if fin != nil {
		t.Fatalf("a failed issuance returned a session: %+v", fin)
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("verifier ran %d time(s), want 1: the login must reach issuance", n)
	}
	resolver.Wait()
	if n := store.calls.Load(); n != 0 {
		t.Fatalf("a failed issuance called MarkUsed %d time(s)", n)
	}
	if ts := store.lastUsed(t, markUsedFactorID); ts != nil {
		t.Fatalf("a failed issuance set LastUsedAt to %v", ts)
	}
}

// recorderlessFactorService is a factor service without RecordUsage.
type recorderlessFactorService struct {
	service.UserAuthFactorServicer
}

// TestFinishLogin_PasskeyUsageMandatory: a passkey login writes the counter its
// verifier returned before a session is issued, is refused when it cannot, and
// never falls back to MarkUsed.
func TestFinishLogin_PasskeyUsageMandatory(t *testing.T) {
	t.Run("refused", func(t *testing.T) {
		for name, tc := range map[string]struct {
			verifier   *mockVerifier
			recorder   bool
			wantReason string
		}{
			"no usage":    {&mockVerifier{typ: transport.FactorTypeFIDO2, noUsage: true}, true, "no usage"},
			"no recorder": {&mockVerifier{typ: transport.FactorTypeFIDO2, signCount: 5}, false, "cannot record"},
		} {
			t.Run(name, func(t *testing.T) {
				f, cred, store, resolver := newMarkUsedFixture(t, auth.AuthFactorFIDO2, true, tc.verifier)
				if !tc.recorder {
					f.tr.userAuthFactorSvc = recorderlessFactorService{store}
				}
				fin, err := f.login(t, context.Background(), transport.FactorTypeFIDO2, cred, testLoginProof)
				f.requireNoSession(t, fin, err)
				var refused *transport.FactorVerificationError
				if !errors.As(err, &refused) || refused.FactorID != markUsedFactorID || !strings.Contains(refused.Reason, tc.wantReason) {
					t.Fatalf("login err = %v, want a FactorVerificationError for the factor with %q", err, tc.wantReason)
				}
				resolver.Wait()
				if u, m := store.usages.Load(), store.calls.Load(); u != 0 || m != 0 {
					t.Fatalf("RecordUsage ran %d time(s), MarkUsed %d, want neither", u, m)
				}
				if ts := store.lastUsed(t, markUsedFactorID); ts != nil {
					t.Fatalf("a refused login set LastUsedAt to %v", ts)
				}
			})
		}
	})

	errIssue := errors.New("session issuance failed")
	for name, tc := range map[string]struct {
		session   *transport.Session
		issueErr  error
		malformed bool
	}{
		"issued":         {session: &transport.Session{Bearer: "bearer", ExpiresAt: time.Now().Add(time.Hour)}},
		"issuance fails": {issueErr: errIssue},
		"no session":     {malformed: true},
		"empty bearer":   {session: sessionWithoutBearer(), malformed: true},
	} {
		t.Run(name, func(t *testing.T) {
			f, cred, store, resolver := newMarkUsedFixture(t, auth.AuthFactorFIDO2, true,
				&mockVerifier{typ: transport.FactorTypeFIDO2, signCount: 5})
			issued := 0
			f.issuer.issueFn = func(context.Context, *auth.Identity) (*transport.Session, error) {
				issued++
				if n := store.usages.Load(); n != 1 {
					t.Errorf("RecordUsage ran %d time(s) before the issuer, want 1", n)
				}
				return tc.session, tc.issueErr
			}
			fin, err := f.login(t, context.Background(), transport.FactorTypeFIDO2, cred, testLoginProof)
			var invalid *auth.InvalidFactorError
			if tc.malformed {
				if !errors.As(err, &invalid) || invalid.Reason != "session issuer returned no session" {
					t.Fatalf("login err = %T %v, want *auth.InvalidFactorError for the missing session", err, err)
				}
			} else if !errors.Is(err, tc.issueErr) {
				t.Fatalf("login err = %v, want %v", err, tc.issueErr)
			}
			if (fin != nil) != (err == nil) {
				t.Fatalf("login = %+v with error %v", fin, err)
			}
			if issued != 1 {
				t.Fatalf("the issuer ran %d time(s), want 1", issued)
			}
			resolver.Wait()
			if u, m := store.usages.Load(), store.calls.Load(); u != 1 || m != 0 {
				t.Fatalf("RecordUsage ran %d time(s), MarkUsed %d, want 1 and 0", u, m)
			}
			if got := store.signCount(t, markUsedFactorID); got != "5" {
				t.Fatalf("stored sign count = %q, want 5", got)
			}
			if store.lastUsed(t, markUsedFactorID) == nil {
				t.Fatal("LastUsedAt not set with the counter")
			}
		})
	}
}

// requireMalformedSessionRefused runs a login with a factor that keeps no
// counter (piv), whose proof verifies and whose issuer answers a nil error with
// session; TestFinishLogin_PasskeyUsageMandatory has the passkey. The login must reach issuance and be refused there: no response, no
// bearer, and the factor's use state is what it was before the login.
func requireMalformedSessionRefused(t *testing.T, session *transport.Session) {
	t.Helper()
	calls := &atomic.Int32{}
	f, cred, store, resolver := newMarkUsedFixture(t, auth.AuthFactorPIV, true, countingVerifier{typ: transport.FactorTypePIV, calls: calls})
	var issued atomic.Int32
	f.issuer.issueFn = func(context.Context, *auth.Identity) (*transport.Session, error) {
		issued.Add(1)
		return session, nil
	}
	fin, err := f.login(t, context.Background(), transport.FactorTypePIV, cred, testLoginProof)
	f.requireNoSession(t, fin, err)
	var invalid *auth.InvalidFactorError
	if !errors.As(err, &invalid) || invalid.Reason != "session issuer returned no session" {
		t.Fatalf("login err = %T %v, want *auth.InvalidFactorError for the missing session", err, err)
	}
	if v, i := calls.Load(), issued.Load(); v != 1 || i != 1 {
		t.Fatalf("verifier ran %d time(s) and Issue %d, want 1 and 1: the login must reach issuance", v, i)
	}
	resolver.Wait()
	if n := store.calls.Load(); n != 0 {
		t.Fatalf("a login with no session called MarkUsed %d time(s)", n)
	}
	if ts := store.lastUsed(t, markUsedFactorID); ts != nil {
		t.Fatalf("a login with no session set LastUsedAt to %v", ts)
	}
}

// TestLoginClient_FinishLogin_NilSessionRefused: an issuer that answers a nil
// error with no session ends the login.
func TestLoginClient_FinishLogin_NilSessionRefused(t *testing.T) {
	requireMalformedSessionRefused(t, nil)
}

// TestLoginClient_FinishLogin_EmptyBearerRefused: a session with no bearer is
// refused whatever its other fields hold.
func TestLoginClient_FinishLogin_EmptyBearerRefused(t *testing.T) {
	requireMalformedSessionRefused(t, sessionWithoutBearer())
}
