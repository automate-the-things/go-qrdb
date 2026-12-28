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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// failClosedCert generates a throwaway self-signed client certificate for
// the mtls proof tests. No key material leaves the test.
func failClosedCert(t *testing.T, cn string) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	return cert
}

// withVerifiedPeer binds cert as the verified peer certificate of the
// current connection, the way the transport auth middleware does.
func withVerifiedPeer(ctx context.Context, cert *x509.Certificate) context.Context {
	return auth.WithTLSState(ctx, &tls.ConnectionState{
		PeerCertificates: []*x509.Certificate{cert},
		VerifiedChains:   [][]*x509.Certificate{{cert}},
	})
}

type failClosedFixture struct {
	tr     *Transport
	issuer *memSessionIssuer
}

func newFailClosedFixture(t *testing.T, ft auth.AuthFactorType, credential, spki []byte, opts ...Option) *failClosedFixture {
	t.Helper()
	factorSvc := newMemUserAuthFactorService()
	if err := factorSvc.Add(context.Background(), 7, &auth.AuthFactor{
		ID:             "factor-" + string(ft),
		UserID:         7,
		Type:           ft,
		Credential:     credential,
		SPKICredential: spki,
	}); err != nil {
		t.Fatalf("Add factor: %v", err)
	}
	lookup := &memUserLookup{principals: map[uint64]*auth.Principal{
		7: {ID: 7, Username: "alice", Active: true},
	}}
	issuer := newMemSessionIssuer()
	tr, err := New(newMockKVService(), &mockAdminService{}, append([]Option{
		WithUserAuthFactorService(factorSvc),
		WithUserService(lookupUserService(lookup)),
		WithLoginResolver(auth.NewLoginResolver(factorSvc, lookup)),
		WithSessionIssuer(issuer),
		WithRoleService(newLoginRoleStore(t)),
	}, opts...)...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return &failClosedFixture{tr: tr, issuer: issuer}
}

func (f *failClosedFixture) login(t *testing.T, ctx context.Context, ft transport.FactorType, lookupKey, sig []byte) (*transport.FinishLoginResponse, error) {
	t.Helper()
	begin, err := f.tr.LoginClient().BeginLogin(ctx, transport.BeginLoginRequest{Type: ft})
	if err != nil {
		t.Fatalf("BeginLogin: %v", err)
	}
	return f.tr.LoginClient().FinishLogin(ctx, transport.FinishLoginRequest{
		SessionID: begin.SessionID,
		Type:      ft,
		LookupKey: lookupKey,
		Signature: sig,
	})
}

func (f *failClosedFixture) requireNoSession(t *testing.T, fin *transport.FinishLoginResponse, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("FinishLogin issued a session with no verifiable proof: %+v", fin)
	}
	if fin != nil {
		t.Fatalf("FinishLogin returned a response alongside a refusal: %+v", fin)
	}
	if n := len(f.issuer.bearers); n != 0 {
		t.Fatalf("session issuer minted %d bearer(s) on a refused login", n)
	}
}

// TestFinishLogin_NoVerifierNoSignature_FailsClosed is the #1803
// reproducer: with no host verifier registered and no signature, every
// factor type must be refused and no session issued. mtls carries no peer
// certificate here, so the built-in verifier has nothing to check.
func TestFinishLogin_NoVerifierNoSignature_FailsClosed(t *testing.T) {
	cases := []struct {
		ft  transport.FactorType
		dom auth.AuthFactorType
	}{
		{transport.FactorTypeMTLS, auth.AuthFactorMTLS},
		{transport.FactorTypeFIDO2, auth.AuthFactorFIDO2},
		{transport.FactorTypePIV, auth.AuthFactorPIV},
		{transport.FactorTypePKCS11, auth.AuthFactorPKCS11},
	}
	for _, tc := range cases {
		t.Run(string(tc.ft), func(t *testing.T) {
			cred := sha256.Sum256([]byte("credential-" + string(tc.ft)))
			f := newFailClosedFixture(t, tc.dom, cred[:], nil)
			fin, err := f.login(t, context.Background(), tc.ft, cred[:], nil)
			f.requireNoSession(t, fin, err)
		})
	}
}

// TestFinishLogin_NoVerifier_TypedRefusal pins the typed error a host sees
// for a factor type it registered no verifier for.
func TestFinishLogin_NoVerifier_TypedRefusal(t *testing.T) {
	cases := []struct {
		ft  transport.FactorType
		dom auth.AuthFactorType
	}{
		{transport.FactorTypeFIDO2, auth.AuthFactorFIDO2},
		{transport.FactorTypePIV, auth.AuthFactorPIV},
		{transport.FactorTypePKCS11, auth.AuthFactorPKCS11},
	}
	for _, tc := range cases {
		t.Run(string(tc.ft), func(t *testing.T) {
			cred := sha256.Sum256([]byte("credential-" + string(tc.ft)))
			f := newFailClosedFixture(t, tc.dom, cred[:], nil)
			for _, sig := range [][]byte{nil, []byte("sig")} {
				fin, err := f.login(t, context.Background(), tc.ft, cred[:], sig)
				f.requireNoSession(t, fin, err)
				var unsupported *transport.FactorTypeUnsupportedError
				if !errors.As(err, &unsupported) || unsupported.Type != string(tc.ft) {
					t.Fatalf("err = %v, want FactorTypeUnsupportedError naming %q", err, tc.ft)
				}
			}
		})
	}
}

// acceptAnyVerifier accepts every proof it is handed; it isolates the
// "proof required" check in FinishLogin from the verifier's own crypto.
type acceptAnyVerifier struct{ typ transport.FactorType }

// testLoginProof is the signature the login tests present; testFIDO2Verifier
// accepts exactly it. Since #1803 a fido2 login needs a host verifier and a
// signature, so tests of the rest of the ceremony register this pair.
var testLoginProof = []byte("test-login-proof")

type testFIDO2Verifier struct{}

func (testFIDO2Verifier) Type() transport.FactorType { return transport.FactorTypeFIDO2 }

func (testFIDO2Verifier) Verify(_ context.Context, _ *auth.AuthFactor, ch transport.VerifyChallenge) (*transport.FactorUsage, error) {
	if string(ch.Signature) != string(testLoginProof) {
		return nil, errors.New("test verifier: unexpected signature")
	}
	return &transport.FactorUsage{}, nil
}

func (v acceptAnyVerifier) Type() transport.FactorType { return v.typ }

func (v acceptAnyVerifier) Verify(context.Context, *auth.AuthFactor, transport.VerifyChallenge) (*transport.FactorUsage, error) {
	return &transport.FactorUsage{}, nil
}

// TestFinishLogin_SignatureFactorWithoutSignature_Refused: a registered
// verifier is not enough for fido2/piv/pkcs11; the request must carry the
// signature the type requires.
func TestFinishLogin_SignatureFactorWithoutSignature_Refused(t *testing.T) {
	cases := []struct {
		ft  transport.FactorType
		dom auth.AuthFactorType
	}{
		{transport.FactorTypeFIDO2, auth.AuthFactorFIDO2},
		{transport.FactorTypePIV, auth.AuthFactorPIV},
		{transport.FactorTypePKCS11, auth.AuthFactorPKCS11},
	}
	for _, tc := range cases {
		t.Run(string(tc.ft), func(t *testing.T) {
			cred := sha256.Sum256([]byte("credential-" + string(tc.ft)))
			f := newFailClosedFixture(t, tc.dom, cred[:], nil, WithFactorVerifier(acceptAnyVerifier{typ: tc.ft}))
			fin, err := f.login(t, context.Background(), tc.ft, cred[:], nil)
			f.requireNoSession(t, fin, err)
			var vErr *transport.FactorVerificationError
			if !errors.As(err, &vErr) {
				t.Fatalf("err = %v, want FactorVerificationError", err)
			}
			fin, err = f.login(t, context.Background(), tc.ft, cred[:], []byte("sig"))
			if err != nil || fin == nil || fin.Bearer == "" {
				t.Fatalf("signed login with an accepting verifier: fin=%+v err=%v", fin, err)
			}
		})
	}
}

// TestFinishLogin_BuiltinMTLSVerifier checks go-qrdb's own mtls verifier:
// the proof is the verified peer certificate of the current connection.
func TestFinishLogin_BuiltinMTLSVerifier(t *testing.T) {
	cert := failClosedCert(t, "alice")
	other := failClosedCert(t, "mallory")
	certFP := sha256.Sum256(cert.Raw)
	spkiFP := sha256.Sum256(cert.RawSubjectPublicKeyInfo)

	t.Run("matching peer cert issues a session", func(t *testing.T) {
		f := newFailClosedFixture(t, auth.AuthFactorMTLS, certFP[:], spkiFP[:])
		fin, err := f.login(t, withVerifiedPeer(context.Background(), cert), transport.FactorTypeMTLS, certFP[:], nil)
		if err != nil || fin == nil || fin.Bearer == "" {
			t.Fatalf("mtls login with the enrolled peer cert: fin=%+v err=%v", fin, err)
		}
	})
	t.Run("matching SPKI issues a session", func(t *testing.T) {
		stale := sha256.Sum256([]byte("pre-renewal certificate"))
		f := newFailClosedFixture(t, auth.AuthFactorMTLS, stale[:], spkiFP[:])
		fin, err := f.login(t, withVerifiedPeer(context.Background(), cert), transport.FactorTypeMTLS, stale[:], nil)
		if err != nil || fin == nil || fin.Bearer == "" {
			t.Fatalf("mtls login by SPKI: fin=%+v err=%v", fin, err)
		}
	})
	t.Run("no peer cert is refused", func(t *testing.T) {
		f := newFailClosedFixture(t, auth.AuthFactorMTLS, certFP[:], spkiFP[:])
		fin, err := f.login(t, context.Background(), transport.FactorTypeMTLS, certFP[:], nil)
		f.requireNoSession(t, fin, err)
	})
	t.Run("unverified peer cert is refused", func(t *testing.T) {
		f := newFailClosedFixture(t, auth.AuthFactorMTLS, certFP[:], spkiFP[:])
		ctx := auth.WithTLSState(context.Background(), &tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}})
		fin, err := f.login(t, ctx, transport.FactorTypeMTLS, certFP[:], nil)
		f.requireNoSession(t, fin, err)
	})
	t.Run("another peer cert is refused", func(t *testing.T) {
		f := newFailClosedFixture(t, auth.AuthFactorMTLS, certFP[:], spkiFP[:])
		fin, err := f.login(t, withVerifiedPeer(context.Background(), other), transport.FactorTypeMTLS, certFP[:], nil)
		f.requireNoSession(t, fin, err)
	})
}

// countingChallenger is a fido2 authenticator that counts the challenges it was
// asked for and keeps the last request.
type countingChallenger struct {
	testFIDO2Verifier
	calls int
	last  transport.LoginChallengeRequest
}

func (c *countingChallenger) BeginChallenge(_ context.Context, req transport.LoginChallengeRequest) ([]byte, map[string]string, time.Time, error) {
	c.calls++
	c.last = req
	return []byte("challenge"), nil, time.Time{}, nil
}

// errLoginStore is the read failure faultyLoginStore injects.
var errLoginStore = errors.New("login store: read failed")

// faultyLoginStore is a real in-memory store whose reads fail for the keys and
// prefixes a test names.
type faultyLoginStore struct {
	*kvstoretest.GuardedMemoryStore
	failGet  string
	failList string
}

func (s *faultyLoginStore) Get(ctx context.Context, key string) ([]byte, error) {
	if s.failGet != "" && strings.HasPrefix(key, s.failGet) {
		return nil, errLoginStore
	}
	return s.GuardedMemoryStore.Get(ctx, key)
}

func (s *faultyLoginStore) List(ctx context.Context, prefix string) ([]string, error) {
	if s.failList != "" && strings.HasPrefix(prefix, s.failList) {
		return nil, errLoginStore
	}
	return s.GuardedMemoryStore.List(ctx, prefix)
}

// requireBeginRefused fails unless BeginLogin with hint returned an error,
// asked for no challenge and left no login attempt open. It returns the error.
func requireBeginRefused(t *testing.T, tr *Transport, ch *countingChallenger, hint string) error {
	t.Helper()
	resp, err := tr.LoginClient().BeginLogin(context.Background(), transport.BeginLoginRequest{
		Type: transport.FactorTypeFIDO2, Hint: hint,
	})
	if err == nil || resp != nil {
		t.Fatalf("BeginLogin(%q) = %+v, %v; want a refusal", hint, resp, err)
	}
	if ch.calls != 0 {
		t.Fatalf("BeginLogin(%q) asked the challenger %d time(s) although it was refused", hint, ch.calls)
	}
	if n := len(tr.loginSessions.sessions); n != 0 {
		t.Fatalf("BeginLogin(%q) left %d login attempt(s) open although it was refused", hint, n)
	}
	return err
}

// TestBeginLogin_ReadFailureRefuses: an account or a factor set that cannot be
// read refuses the login with the read's own error. It is never handed to the
// challenger as an account without factors.
func TestBeginLogin_ReadFailureRefuses(t *testing.T) {
	newTransport := func(t *testing.T, opts ...Option) (*Transport, *countingChallenger) {
		t.Helper()
		ch := &countingChallenger{}
		tr, err := New(newMockKVService(), &mockAdminService{}, append([]Option{WithFactorVerifier(ch)}, opts...)...)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		return tr, ch
	}

	newStores := func(t *testing.T) (*faultyLoginStore, []Option) {
		t.Helper()
		store := &faultyLoginStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
		users, err := user.NewStore(store, dao.NewAtomicIncrementGenerator(1))
		if err != nil {
			t.Fatalf("user.NewStore: %v", err)
		}
		factors, err := service.NewUserAuthFactorService(service.UserAuthFactorServiceConfig{KV: store})
		if err != nil {
			t.Fatalf("NewUserAuthFactorService: %v", err)
		}
		alice, err := users.CreateUser(context.Background(), &user.CreateUserRequest{Username: "alice", Email: "alice@example.com"})
		if err != nil {
			t.Fatalf("CreateUser: %v", err)
		}
		for _, id := range []string{"first", "second"} {
			if err := factors.Add(context.Background(), alice.ID, &auth.AuthFactor{
				ID: id, UserID: alice.ID, Type: auth.AuthFactorFIDO2, Credential: []byte("credential-" + id),
			}); err != nil {
				t.Fatalf("Add %s: %v", id, err)
			}
		}
		return store, []Option{WithUserService(users), WithUserAuthFactorService(factors)}
	}

	t.Run("readable", func(t *testing.T) {
		_, opts := newStores(t)
		tr, ch := newTransport(t, opts...)
		if _, err := tr.LoginClient().BeginLogin(context.Background(), transport.BeginLoginRequest{
			Type: transport.FactorTypeFIDO2, Hint: "alice@example.com",
		}); err != nil {
			t.Fatalf("BeginLogin: %v", err)
		}
		if ch.calls != 1 || len(ch.last.Factors) != 2 {
			t.Fatalf("challenger got %d call(s) and %d factor(s), want 1 and 2", ch.calls, len(ch.last.Factors))
		}
	})

	for name, tc := range map[string]struct {
		inject func(t *testing.T, store *faultyLoginStore)
		decode bool
	}{
		"user record": {inject: func(_ *testing.T, s *faultyLoginStore) { s.failGet = "__sys:users/id/" }},
		"factor list": {inject: func(_ *testing.T, s *faultyLoginStore) { s.failList = "__sys:auth/factors/" }},
		"one factor":  {inject: func(_ *testing.T, s *faultyLoginStore) { s.failGet = "__sys:auth/factors/second" }},
		"undecodable factor": {decode: true, inject: func(t *testing.T, s *faultyLoginStore) {
			if err := s.Put(context.Background(), "__sys:auth/factors/second", []byte("{")); err != nil {
				t.Fatalf("Put: %v", err)
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			store, opts := newStores(t)
			tr, ch := newTransport(t, opts...)
			tc.inject(t, store)
			for _, hint := range []string{"alice@example.com", "alice"} {
				err := requireBeginRefused(t, tr, ch, hint)
				var undecodable *service.FactorSetDecodeError
				if tc.decode != errors.As(err, &undecodable) || tc.decode == errors.Is(err, errLoginStore) {
					t.Errorf("BeginLogin(%q) = %v (%T), want the read's own error", hint, err, err)
				}
			}
		})
	}

	// A transport missing a service refuses a hint that names an account and
	// one that names none alike.
	t.Run("no user service", func(t *testing.T) {
		tr, ch := newTransport(t, WithUserAuthFactorService(newMemUserAuthFactorService()))
		for _, hint := range []string{"alice@example.com", "nobody@example.com"} {
			var missing *MissingUserServiceError
			if err := requireBeginRefused(t, tr, ch, hint); !errors.As(err, &missing) {
				t.Errorf("BeginLogin(%q) = %v (%T), want *MissingUserServiceError", hint, err, err)
			}
		}
	})
	t.Run("no strict factor listing", func(t *testing.T) {
		_, opts := newStores(t)
		for name, factorOpt := range map[string][]Option{
			"none":        {opts[0]},
			"best effort": {opts[0], WithUserAuthFactorService(newMemUserAuthFactorService())},
		} {
			tr, ch := newTransport(t, factorOpt...)
			for _, hint := range []string{"alice@example.com", "nobody@example.com"} {
				var missing *MissingUserAuthFactorServiceError
				if err := requireBeginRefused(t, tr, ch, hint); !errors.As(err, &missing) {
					t.Errorf("%s: BeginLogin(%q) = %v (%T), want *MissingUserAuthFactorServiceError", name, hint, err, err)
				}
			}
		}
	})
}

// TestFinishLogin_NoUserServiceRefuses: the authentication-method policy is on
// the account, so a login whose account cannot be read gets no session, valid
// proof or not.
func TestFinishLogin_NoUserServiceRefuses(t *testing.T) {
	cred := sha256.Sum256([]byte("credential-fido2"))
	attempt := func(t *testing.T, users user.UserServicer) error {
		t.Helper()
		f := newFailClosedFixture(t, auth.AuthFactorFIDO2, cred[:], nil,
			WithFactorVerifier(testFIDO2Verifier{}), WithUserService(users))
		fin, err := f.login(t, context.Background(), transport.FactorTypeFIDO2, cred[:], testLoginProof)
		f.requireNoSession(t, fin, err)
		return err
	}

	t.Run("no user service", func(t *testing.T) {
		var missing *MissingUserServiceError
		if err := attempt(t, nil); !errors.As(err, &missing) {
			t.Fatalf("FinishLogin = %v (%T), want *MissingUserServiceError", err, err)
		}
	})
	t.Run("unreadable account", func(t *testing.T) {
		users := &mockUserServicer{getUserFn: func(context.Context, uint64) (*user.User, error) {
			return nil, errLoginStore
		}}
		if err := attempt(t, users); !errors.Is(err, errLoginStore) {
			t.Fatalf("FinishLogin = %v (%T), want the account read's own error", err, err)
		}
	})
	t.Run("absent account", func(t *testing.T) {
		users := &mockUserServicer{getUserFn: func(context.Context, uint64) (*user.User, error) { return nil, nil }}
		var notFound *user.UserNotFoundError
		if err := attempt(t, users); !errors.As(err, &notFound) || notFound.ID != 7 {
			t.Fatalf("FinishLogin = %v (%T), want *user.UserNotFoundError for user 7", err, err)
		}
	})
}
