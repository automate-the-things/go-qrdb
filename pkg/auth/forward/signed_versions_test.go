// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package forward

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"math/big"
	"net/url"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
)

// ed25519NodeCert builds a node-scoped SPIFFE certificate whose key is
// Ed25519, so it passes the cluster-peer check but is not ECDSA.
func ed25519NodeCert(t *testing.T) (*x509.Certificate, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(3),
		Subject:      pkix.Name{CommonName: "qrdb-node"},
		URIs:         []*url.URL{{Scheme: "spiffe", Host: tdom, Path: "/node/" + nodeID}},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse cert: %v", err)
	}
	return cert, priv
}

// signRaw signs arbitrary bytes the way Sign signs a marshalled assertion.
func signRaw(t *testing.T, key *ecdsa.PrivateKey, raw []byte) (string, string) {
	t.Helper()
	digest := sha256.Sum256(raw)
	sig, err := ecdsa.SignASN1(rand.Reader, key, digest[:])
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	return base64.StdEncoding.EncodeToString(raw), base64.StdEncoding.EncodeToString(sig)
}

func TestSignedVersions(t *testing.T) {
	restore := releasetest.Set("0.60.0")
	defer restore()

	peer, peerKey := nodeCert(t, tdom, nodeID)
	_, otherKey := nodeCert(t, tdom, "node-other")
	user, userKey := userCert(t)
	edCert, _ := ed25519NodeCert(t)

	now := time.Now()
	a := NewCallerAssertion("alice", "acme", method, path, BodyDigest([]byte("hello")), nodeID, now, DefaultTTL)
	goodA, goodS, err := Sign(a, peerKey)
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	otherA, otherS, err := Sign(a, otherKey)
	if err != nil {
		t.Fatalf("sign other: %v", err)
	}
	userA, userS, err := Sign(a, userKey)
	if err != nil {
		t.Fatalf("sign user: %v", err)
	}

	// The assertion bytes with one byte changed, under the original signature.
	raw, err := base64.StdEncoding.DecodeString(goodA)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	tampered := append([]byte(nil), raw...)
	tampered[len(tampered)-2] ^= 0x01
	tamperedA := base64.StdEncoding.EncodeToString(tampered)

	nonJSONA, nonJSONS := signRaw(t, peerKey, []byte("not json"))

	rejected := []struct {
		name      string
		assertion string
		sig       string
		cert      *x509.Certificate
	}{
		{"nil cert", goodA, goodS, nil},
		{"non cluster-peer cert", userA, userS, user},
		{"bad base64 assertion", "!!not base64!!", goodS, peer},
		{"bad base64 signature", goodA, "!!not base64!!", peer},
		{"non-ECDSA cert key", goodA, goodS, edCert},
		{"signed by another key", otherA, otherS, peer},
		{"tampered assertion", tamperedA, goodS, peer},
		{"empty signature", goodA, "", peer},
		{"signed non-JSON payload", nonJSONA, nonJSONS, peer},
	}
	for _, tc := range rejected {
		t.Run(tc.name, func(t *testing.T) {
			w, r, ok := SignedVersions(tc.assertion, tc.sig, tc.cert)
			if ok || w != "" || r != "" {
				t.Fatalf("SignedVersions = (%q, %q, %v), want (\"\", \"\", false)", w, r, ok)
			}
		})
	}

	t.Run("good", func(t *testing.T) {
		w, r, ok := SignedVersions(goodA, goodS, peer)
		if !ok {
			t.Fatal("SignedVersions ok = false, want true")
		}
		if w != WireVersion {
			t.Fatalf("wire version = %q, want %q", w, WireVersion)
		}
		if r != "0.60.0" {
			t.Fatalf("release version = %q, want 0.60.0", r)
		}
	})

	t.Run("signed JSON without versions", func(t *testing.T) {
		ab, sb := signRaw(t, peerKey, []byte(`{"sub":"alice"}`))
		w, r, ok := SignedVersions(ab, sb, peer)
		if !ok || w != "" || r != "" {
			t.Fatalf("SignedVersions = (%q, %q, %v), want (\"\", \"\", true)", w, r, ok)
		}
	})
}
