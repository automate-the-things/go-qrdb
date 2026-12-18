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
	"crypto/x509"
	"errors"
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

// A signer judged at an instant (Signed.At) is judged at that instant to the
// nanosecond, not at its whole second: its certificate passes at NotAfter
// and is refused half a second after it.
func TestCheckSigner_AtKeepsItsFraction(t *testing.T) {
	ca, admin := newCA(t), newKey(t)
	s := unsigned(2, "")
	s.SignerCertificate = ca.issue(t, admin.Public())
	s = signed(t, admin, s)
	cert, err := x509.ParseCertificate(s.SignerCertificate)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	sg := Signed{
		Epoch: 2, IssuedAt: s.IssuedAt, SPKI: s.SignerSPKI, Certificate: s.SignerCertificate,
		Message: s.Message(), Signature: s.Signature,
	}

	sg.At = cert.NotAfter
	if err := CheckSigner(sg, Anchors{CA: ca.pool, At: sg.At}); err != nil {
		t.Fatalf("CheckSigner at NotAfter: %v", err)
	}
	sg.At = cert.NotAfter.Add(500 * time.Millisecond)
	var refused *SignerError
	if err := CheckSigner(sg, Anchors{CA: ca.pool, At: sg.At}); !errors.As(err, &refused) || refused.Reason != ReasonNotValidAtIssue {
		t.Fatalf("CheckSigner 500ms after NotAfter = %v, want %q", err, ReasonNotValidAtIssue)
	}
}
