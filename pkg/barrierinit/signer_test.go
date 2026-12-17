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
	"errors"
	"strings"
	"testing"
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
