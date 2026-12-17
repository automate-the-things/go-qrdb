// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package barrierinit

import (
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"strings"
	"testing"
	"time"
)

// CheckSigner judges any record signed through the owner's chain, not only an
// init statement, and refuses with *SignerError.
func TestCheckSigner_SharedChain(t *testing.T) {
	admin, other := newKey(t), newKey(t)
	s := signed(t, admin, unsigned(1, ""))
	sg := Signed{Epoch: 1, IssuedAt: s.IssuedAt, SPKI: s.SignerSPKI, Message: s.Message(), Signature: s.Signature}
	a := Anchors{FirstAdmin: thumbprint(t, admin.Public()), At: testNow}
	if err := CheckSigner(sg, a); err != nil {
		t.Fatalf("CheckSigner(first admin): %v", err)
	}

	var refused *SignerError
	err := CheckSigner(sg, Anchors{FirstAdmin: thumbprint(t, other.Public()), At: testNow})
	if !errors.As(err, &refused) || refused.Reason != ReasonWrongSigner {
		t.Fatalf("CheckSigner(other admin) = %v, want %q", err, ReasonWrongSigner)
	}
	if !strings.Contains(err.Error(), string(ReasonWrongSigner)) {
		t.Fatalf("error text %q does not name the reason", err)
	}

	tampered := sg
	tampered.Message = append([]byte("x"), sg.Message...)
	if err := CheckSigner(tampered, a); !errors.As(err, &refused) || refused.Reason != ReasonBadSignature {
		t.Fatalf("CheckSigner(tampered) = %v, want %q", err, ReasonBadSignature)
	}

	malformed := sg
	malformed.SPKI = []byte("not a key")
	err = CheckSigner(malformed, a)
	if !errors.As(err, &refused) || refused.Reason != ReasonMalformedKey || errors.Unwrap(err) == nil {
		t.Fatalf("CheckSigner(malformed key) = %v, want %q wrapping the parse error", err, ReasonMalformedKey)
	}
}


// A set AcceptedAt holds a certified signer to its certificate and chain at
// that trusted time as well as at the issue time it signs: an expired
// certificate, or one whose CA has expired, authorizes nothing new, while a
// zero AcceptedAt still verifies the record at its issue time alone.
func TestCheckSigner_AcceptedAt(t *testing.T) {
	admin, ca := newKey(t), newCA(t)
	certified := func(t *testing.T, issuer *testCA) Signed {
		t.Helper()
		s := unsigned(2, "kms://acme/two")
		s.SignerCertificate = issuer.issue(t, admin.Public())
		s = signed(t, admin, s)
		return Signed{Epoch: 2, IssuedAt: s.IssuedAt, SPKI: s.SignerSPKI, Certificate: s.SignerCertificate, Message: s.Message(), Signature: s.Signature}
	}
	sg := certified(t, ca)
	late := testNow.Add(2 * time.Hour)
	var refused *SignerError

	t.Run("zero verifies at issue time only", func(t *testing.T) {
		if err := CheckSigner(sg, Anchors{CA: ca.pool, At: late}); err != nil {
			t.Fatalf("CheckSigner(accepted record, cert since expired) = %v, want nil", err)
		}
	})
	t.Run("valid at acceptance", func(t *testing.T) {
		in := sg
		in.AcceptedAt = testNow.Add(30 * time.Minute)
		if err := CheckSigner(in, Anchors{CA: ca.pool, At: in.AcceptedAt}); err != nil {
			t.Fatalf("CheckSigner(valid at acceptance) = %v, want nil", err)
		}
	})
	t.Run("expired at acceptance", func(t *testing.T) {
		in := sg
		in.AcceptedAt = late
		err := CheckSigner(in, Anchors{CA: ca.pool, At: late})
		if !errors.As(err, &refused) || refused.Reason != ReasonNotValidAtAcceptance {
			t.Fatalf("CheckSigner(expired at acceptance) = %v, want %q", err, ReasonNotValidAtAcceptance)
		}
	})
	t.Run("not yet valid at acceptance", func(t *testing.T) {
		in := sg
		in.AcceptedAt = testNow.Add(-2 * time.Hour)
		err := CheckSigner(in, Anchors{CA: ca.pool, At: testNow})
		if !errors.As(err, &refused) || refused.Reason != ReasonNotValidAtAcceptance {
			t.Fatalf("CheckSigner(before NotBefore) = %v, want %q", err, ReasonNotValidAtAcceptance)
		}
	})
	t.Run("chain expired at acceptance", func(t *testing.T) {
		short := newShortCA(t, testNow.Add(30*time.Minute))
		in := certified(t, short)
		in.AcceptedAt = testNow.Add(45 * time.Minute)
		err := CheckSigner(in, Anchors{CA: short.pool, At: in.AcceptedAt})
		if !errors.As(err, &refused) || refused.Reason != ReasonNotValidAtAcceptance || errors.Unwrap(err) == nil {
			t.Fatalf("CheckSigner(CA expired at acceptance) = %v, want %q wrapping the chain error", err, ReasonNotValidAtAcceptance)
		}
	})
	t.Run("platform anchor vouches when the CA does not", func(t *testing.T) {
		in := sg
		in.AcceptedAt = testNow.Add(30 * time.Minute)
		if err := CheckSigner(in, Anchors{CA: newCA(t).pool, Platform: ca.pool, At: in.AcceptedAt}); err != nil {
			t.Fatalf("CheckSigner(platform anchor) = %v, want nil", err)
		}
		if err := CheckSigner(in, Anchors{Platform: ca.pool, At: in.AcceptedAt}); err != nil {
			t.Fatalf("CheckSigner(platform anchor only) = %v, want nil", err)
		}
	})
}

// newShortCA returns a CA valid from an hour before testNow until notAfter.
func newShortCA(t *testing.T, notAfter time.Time) *testCA {
	t.Helper()
	key := newKey(t)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(3),
		Subject:               pkix.Name{CommonName: "short CA"},
		NotBefore:             testNow.Add(-time.Hour),
		NotAfter:              notAfter,
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		t.Fatalf("CreateCertificate(short CA): %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate(short CA): %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &testCA{cert: cert, key: key, pool: pool}
}
