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
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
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

func (testFIDO2Verifier) Verify(_ context.Context, _ *auth.AuthFactor, ch transport.VerifyChallenge) error {
	if string(ch.Signature) != string(testLoginProof) {
		return errors.New("test verifier: unexpected signature")
	}
	return nil
}

func (v acceptAnyVerifier) Type() transport.FactorType { return v.typ }

func (v acceptAnyVerifier) Verify(context.Context, *auth.AuthFactor, transport.VerifyChallenge) error {
	return nil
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
