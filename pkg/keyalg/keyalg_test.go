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

package keyalg

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"testing"
)

var all = []Algorithm{ECDSAP256, ECDSAP384, ECDSAP521, Ed25519, MLDSA44, MLDSA65, MLDSA87}

func TestKeyRoundTrip(t *testing.T) {
	for _, alg := range all {
		t.Run(string(alg), func(t *testing.T) {
			if got, err := Parse(string(alg)); err != nil || got != alg {
				t.Fatalf("Parse(%q) = %q, %v", alg, got, err)
			}
			key, err := Generate(alg)
			if err != nil {
				t.Fatalf("Generate: %v", err)
			}
			if got, err := Of(key.Public()); err != nil || got != alg {
				t.Fatalf("Of = %q, %v; want %q", got, err, alg)
			}

			der, err := MarshalPrivateKey(key)
			if err != nil {
				t.Fatalf("MarshalPrivateKey: %v", err)
			}
			back, err := ParsePrivateKey(der)
			if err != nil {
				t.Fatalf("ParsePrivateKey: %v", err)
			}
			if !PublicKeysEqual(key.Public(), back.Public()) {
				t.Fatal("decoded key has a different public key")
			}

			pemBytes, err := EncodePrivateKeyPEM(key)
			if err != nil {
				t.Fatalf("EncodePrivateKeyPEM: %v", err)
			}
			wantType := "PRIVATE KEY"
			if _, ok := key.(*ecdsa.PrivateKey); ok {
				wantType = "EC PRIVATE KEY"
			}
			block, _ := pem.Decode(pemBytes)
			if block == nil || block.Type != wantType {
				t.Fatalf("PEM block = %+v, want type %q", block, wantType)
			}
			if _, err := ParsePrivateKey(block.Bytes); err != nil {
				t.Fatalf("PEM body does not decode: %v", err)
			}
		})
	}
}

func TestPostQuantum(t *testing.T) {
	want := map[Algorithm]bool{MLDSA44: true, MLDSA65: true, MLDSA87: true}
	for _, alg := range all {
		if alg.PostQuantum() != want[alg] {
			t.Errorf("%s.PostQuantum() = %v", alg, alg.PostQuantum())
		}
	}
}

func TestUnsupportedIsRefused(t *testing.T) {
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	rsaDER, err := x509.MarshalPKCS8PrivateKey(rsaKey)
	if err != nil {
		t.Fatal(err)
	}
	p224, err := ecdsa.GenerateKey(elliptic.P224(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	for name, call := range map[string]func() error{
		"parse empty":    func() error { _, err := Parse(""); return err },
		"parse unknown":  func() error { _, err := Parse("ML-DSA-65"); return err },
		"generate empty": func() error { _, err := Generate(""); return err },
		"of nil":         func() error { _, err := Of(nil); return err },
		"of rsa":         func() error { _, err := Of(rsaKey.Public()); return err },
		"of p224":        func() error { _, err := Of(p224.Public()); return err },
		"decode rsa":     func() error { _, err := ParsePrivateKey(rsaDER); return err },
	} {
		var unsupported *UnsupportedError
		if err := call(); !errors.As(err, &unsupported) {
			t.Errorf("%s: err = %v, want *UnsupportedError", name, err)
		}
	}
}

type foreignSigner struct{ crypto.Signer }

func TestKeyErrors(t *testing.T) {
	_, decodeErr := ParsePrivateKey([]byte("not DER"))
	_, encodeErr := MarshalPrivateKey(foreignSigner{})
	_, pemErr := EncodePrivateKeyPEM(foreignSigner{})
	for name, err := range map[string]error{"decode": decodeErr, "encode": encodeErr, "pem": pemErr} {
		var keyErr *KeyError
		if !errors.As(err, &keyErr) || keyErr.Unwrap() == nil {
			t.Errorf("%s: err = %v, want *KeyError with a cause", name, err)
		}
	}
}

func TestPublicKeysEqual(t *testing.T) {
	a, err := Generate(MLDSA65)
	if err != nil {
		t.Fatal(err)
	}
	b, err := Generate(MLDSA65)
	if err != nil {
		t.Fatal(err)
	}
	ec, err := Generate(ECDSAP256)
	if err != nil {
		t.Fatal(err)
	}
	if !PublicKeysEqual(a.Public(), a.Public()) {
		t.Error("a key is not equal to itself")
	}
	for name, other := range map[string]crypto.PublicKey{"another key": b.Public(), "another type": ec.Public(), "nil": nil} {
		if PublicKeysEqual(a.Public(), other) || PublicKeysEqual(other, a.Public()) {
			t.Errorf("equal to %s", name)
		}
	}
}
