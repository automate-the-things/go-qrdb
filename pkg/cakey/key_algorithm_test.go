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

package cakey

import (
	"context"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/keyalg"
)

const algTestPrefix = "__sys:cluster_ca/"

// signsUnderOwnCert has p sign a certificate and verifies it under p's own.
func signsUnderOwnCert(t *testing.T, p *SoftwareProvider, want keyalg.Algorithm) *x509.Certificate {
	t.Helper()
	ctx := context.Background()
	signer, err := p.Signer(ctx)
	if err != nil {
		t.Fatalf("Signer: %v", err)
	}
	ca, err := p.Certificate(ctx)
	if err != nil {
		t.Fatalf("Certificate: %v", err)
	}
	if got, err := keyalg.Of(ca.PublicKey); err != nil || got != want {
		t.Fatalf("CA key algorithm = %q, %v; want %q", got, err, want)
	}
	if !keyalg.PublicKeysEqual(signer.Public(), ca.PublicKey) {
		t.Fatal("Signer's public key is not the certificate's")
	}
	leafKey, err := keyalg.Generate(keyalg.ECDSAP256)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now(), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, leafKey.Public(), signer)
	if err != nil {
		t.Fatalf("sign a leaf: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	if err := leaf.CheckSignatureFrom(ca); err != nil {
		t.Fatalf("leaf does not verify under the CA: %v", err)
	}
	return ca
}

// TestSoftwareProvider_KeyAlgorithm drives each algorithm through generation,
// signing, a reload by a second provider with no option set, and adoption
// into an empty store.
func TestSoftwareProvider_KeyAlgorithm(t *testing.T) {
	ctx := context.Background()
	for _, alg := range []keyalg.Algorithm{keyalg.ECDSAP384, keyalg.Ed25519, keyalg.MLDSA44, keyalg.MLDSA65, keyalg.MLDSA87} {
		t.Run(string(alg), func(t *testing.T) {
			store := newGuardedMemoryStore()
			barrier := newMockBarrier()
			ca := signsUnderOwnCert(t, NewSoftwareProvider(store, barrier, algTestPrefix, testSubject(), time.Hour, WithKeyAlgorithm(alg)), alg)

			// The stored key keeps its algorithm: a provider configured
			// for the default loads it and does not replace it.
			reloaded := NewSoftwareProvider(store, barrier, algTestPrefix, testSubject(), time.Hour)
			if got := signsUnderOwnCert(t, reloaded, alg); !got.Equal(ca) {
				t.Fatal("a second provider replaced the stored CA")
			}

			keyDER, err := store.Get(ctx, algTestPrefix+keyMaterial)
			if err != nil {
				t.Fatal(err)
			}
			keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
			certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.Raw})
			adopted := NewSoftwareProvider(newGuardedMemoryStore(), barrier, algTestPrefix, testSubject(), time.Hour, WithAdoptMaterial(keyPEM, certPEM))
			if got := signsUnderOwnCert(t, adopted, alg); !got.Equal(ca) {
				t.Fatal("adoption did not keep the offered CA")
			}
		})
	}
}

func TestSoftwareProvider_UnsupportedKeyAlgorithmIsRefused(t *testing.T) {
	store := newGuardedMemoryStore()
	p := NewSoftwareProvider(store, newMockBarrier(), algTestPrefix, testSubject(), time.Hour, WithKeyAlgorithm("rot13"))
	err := p.Initialize(context.Background())
	var genErr *GenerateError
	var unsupported *keyalg.UnsupportedError
	if !errors.As(err, &genErr) || !errors.As(err, &unsupported) {
		t.Fatalf("Initialize = %v, want *GenerateError wrapping *keyalg.UnsupportedError", err)
	}
	if data, err := store.Get(context.Background(), algTestPrefix+keyMaterial); err != nil || data != nil {
		t.Fatalf("a refused algorithm left a key record (%d bytes, err %v)", len(data), err)
	}
}

func TestSoftwareProvider_AdoptRefusesMLDSAKeyOfAnotherCert(t *testing.T) {
	ctx := context.Background()
	other := NewSoftwareProvider(newGuardedMemoryStore(), newMockBarrier(), algTestPrefix, testSubject(), time.Hour, WithKeyAlgorithm(keyalg.MLDSA65))
	cert, err := other.Certificate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	key, err := keyalg.Generate(keyalg.MLDSA65)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM, err := keyalg.EncodePrivateKeyPEM(key)
	if err != nil {
		t.Fatal(err)
	}
	p := NewSoftwareProvider(newGuardedMemoryStore(), newMockBarrier(), algTestPrefix, testSubject(), time.Hour)
	err = p.AdoptIfAbsent(ctx, keyPEM, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}))
	var mismatch *KeyCertMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("AdoptIfAbsent = %v, want *KeyCertMismatchError", err)
	}
}
