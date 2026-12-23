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

package seed

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"strings"
	"testing"
	"time"
)

const testScheme = "ed25519"

var testPolicy = Policy{Schemes: []string{testScheme, "ml-dsa-65"}}

// edVerifier is a test Verifier for the ed25519 scheme under one key.
type edVerifier struct {
	pub   ed25519.PublicKey
	calls int
}

func (v *edVerifier) VerifySeed(_ context.Context, scheme string, pae []byte, sigs []Signature) error {
	v.calls++
	if scheme != testScheme {
		return errors.New("unsupported scheme " + scheme)
	}
	for _, s := range sigs {
		if ed25519.Verify(v.pub, pae, s.Sig) {
			return nil
		}
	}
	return errors.New("no valid signature")
}

type signer struct {
	priv ed25519.PrivateKey
	v    *edVerifier
}

func newSigner(t *testing.T) *signer {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return &signer{priv: priv, v: &edVerifier{pub: pub}}
}

func (s *signer) seal(t *testing.T, payload []byte) []byte {
	t.Helper()
	raw, err := Seal(payload, Signature{KeyID: "k1", Sig: ed25519.Sign(s.priv, PAE(PayloadType, payload))})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func (s *signer) sealDoc(t *testing.T, doc Document) []byte {
	t.Helper()
	payload, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	return s.seal(t, payload)
}

func testKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func testCertPEM(t *testing.T) string {
	t.Helper()
	key := testKey(t)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "admin"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

func testCSRPEM(t *testing.T) string {
	t.Helper()
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: "admin"}}, testKey(t))
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der}))
}

func testDoc(t *testing.T) Document {
	t.Helper()
	return Document{
		Version:         DocumentVersion,
		SignatureScheme: testScheme,
		Tenants: []Tenant{
			{
				ID:          "acme",
				FirstAdmin:  FirstAdmin{Username: "alice", CertPEM: testCertPEM(t), TrustAnchorsPEM: testCertPEM(t)},
				Roles:       []Role{{Name: "reader", Permissions: []string{"db:read"}}},
				Assignments: []Assignment{{Username: "alice", Role: "reader"}},
				Databases:   []Database{{Name: "orders"}},
			},
			{
				ID:         "globex",
				FirstAdmin: FirstAdmin{Username: "bob", CSRPEM: testCSRPEM(t)},
				Databases:  []Database{{Name: "ledger"}},
			},
		},
	}
}

func TestOpenVerifiesASignedSeed(t *testing.T) {
	s := newSigner(t)
	sd, err := Open(context.Background(), s.sealDoc(t, testDoc(t)), s.v, testPolicy)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if len(sd.Document.Tenants) != 2 || len(sd.Digest) != 64 || s.v.calls != 1 {
		t.Fatalf("seed %+v, verifier calls %d", sd, s.v.calls)
	}
}

func TestOpenRefusesWithNoVerifier(t *testing.T) {
	s := newSigner(t)
	_, err := Open(context.Background(), s.sealDoc(t, testDoc(t)), nil, testPolicy)
	var want *NoVerifierError
	if !errors.As(err, &want) {
		t.Fatalf("err = %v, want *NoVerifierError", err)
	}
}

func TestOpenRefusesSchemeOutsidePolicy(t *testing.T) {
	s := newSigner(t)
	raw := s.sealDoc(t, testDoc(t))
	for _, p := range []Policy{{}, {Schemes: []string{"ml-dsa-65"}}} {
		_, err := Open(context.Background(), raw, s.v, p)
		var want *SchemeRefusedError
		if !errors.As(err, &want) || want.Scheme != testScheme {
			t.Fatalf("policy %v: err = %v, want *SchemeRefusedError", p, err)
		}
	}
	if s.v.calls != 0 {
		t.Fatalf("verifier called %d times for a refused scheme", s.v.calls)
	}
}

func TestOpenRefusesAFailedSignature(t *testing.T) {
	s := newSigner(t)
	other := newSigner(t)
	payload, err := json.Marshal(testDoc(t))
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string][]byte{
		"other key": other.seal(t, payload),
		"tampered": tamper(t, s.seal(t, payload), func(p []byte) []byte {
			return []byte(strings.Replace(string(p), "orders", "orderz", 1))
		}),
		// The scheme is inside what is signed: naming another scheme the
		// policy also allows breaks the signature.
		"scheme swapped": tamper(t, s.seal(t, payload), func(p []byte) []byte {
			return []byte(strings.Replace(string(p), `"signature_scheme":"ed25519"`, `"signature_scheme":"ml-dsa-65"`, 1))
		}),
	}
	for name, raw := range cases {
		_, err := Open(context.Background(), raw, s.v, testPolicy)
		var want *VerificationError
		if !errors.As(err, &want) {
			t.Fatalf("%s: err = %v, want *VerificationError", name, err)
		}
	}
}

// tamper rewrites an envelope's payload and keeps its signatures.
func tamper(t *testing.T, raw []byte, edit func([]byte) []byte) []byte {
	t.Helper()
	env, payload, err := parseEnvelope(raw)
	if err != nil {
		t.Fatal(err)
	}
	out, err := Seal(edit(payload), env.Signatures...)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestOpenRefusesAPrivateKey(t *testing.T) {
	s := newSigner(t)
	keyDER, err := x509.MarshalECPrivateKey(testKey(t))
	if err != nil {
		t.Fatal(err)
	}
	doc := testDoc(t)
	doc.Tenants[0].FirstAdmin.CertPEM += string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}))
	_, err = Open(context.Background(), s.sealDoc(t, doc), s.v, testPolicy)
	var want *PrivateKeyError
	if !errors.As(err, &want) {
		t.Fatalf("err = %v, want *PrivateKeyError", err)
	}
}

func TestOpenRefusesAPrivateKeyAJSONEscapeHides(t *testing.T) {
	s := newSigner(t)
	keyDER, err := x509.MarshalECPrivateKey(testKey(t))
	if err != nil {
		t.Fatal(err)
	}
	keyText := string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}))
	cases := map[string]struct {
		edit  func(*Document)
		where string
	}{
		"display name": {func(d *Document) { d.Tenants[0].DisplayName = keyText }, "display_name"},
		"role name":    {func(d *Document) { d.Tenants[0].Roles[0].Name = keyText }, "role"},
		"permission":   {func(d *Document) { d.Tenants[0].Roles[0].Permissions = []string{keyText} }, "role"},
		"database":     {func(d *Document) { d.Tenants[1].Databases[0].Name = keyText }, "database"},
	}
	for name, c := range cases {
		doc := testDoc(t)
		c.edit(&doc)
		payload, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		escaped := bytes.ReplaceAll(payload, []byte("PRIVATE"), []byte(`\u0050RIVATE`))
		if bytes.Contains(escaped, []byte("PRIVATE KEY")) {
			t.Fatalf("%s: the escape left the key text visible", name)
		}
		_, err = Open(context.Background(), s.seal(t, escaped), s.v, testPolicy)
		var want *PrivateKeyError
		if !errors.As(err, &want) || !strings.Contains(want.Where, c.where) {
			t.Fatalf("%s: err = %v, want *PrivateKeyError at %s", name, err, c.where)
		}
	}
}

func TestOpenRefusesTextBeforeAPEMBlock(t *testing.T) {
	s := newSigner(t)
	keyDER, err := x509.MarshalECPrivateKey(testKey(t))
	if err != nil {
		t.Fatal(err)
	}
	rawKey := base64.StdEncoding.EncodeToString(keyDER) + "\n"
	cases := map[string]func(*Document){
		"certificate": func(d *Document) { d.Tenants[0].FirstAdmin.CertPEM = rawKey + d.Tenants[0].FirstAdmin.CertPEM },
		"trust anchors": func(d *Document) {
			d.Tenants[0].FirstAdmin.TrustAnchorsPEM = rawKey + d.Tenants[0].FirstAdmin.TrustAnchorsPEM
		},
		"chain": func(d *Document) { d.Tenants[0].FirstAdmin.ChainPEM = rawKey + d.Tenants[0].FirstAdmin.CertPEM },
		"csr":   func(d *Document) { d.Tenants[1].FirstAdmin.CSRPEM = rawKey + d.Tenants[1].FirstAdmin.CSRPEM },
	}
	for name, edit := range cases {
		doc := testDoc(t)
		edit(&doc)
		_, err := Open(context.Background(), s.sealDoc(t, doc), s.v, testPolicy)
		var want *InvalidSeedError
		if !errors.As(err, &want) || !strings.Contains(err.Error(), "text before the PEM block") {
			t.Fatalf("%s: err = %v, want *InvalidSeedError for text before the PEM block", name, err)
		}
	}
	// Whitespace before a block is not text.
	doc := testDoc(t)
	doc.Tenants[0].FirstAdmin.CertPEM = "\n  " + doc.Tenants[0].FirstAdmin.CertPEM
	if _, err := Open(context.Background(), s.sealDoc(t, doc), s.v, testPolicy); err != nil {
		t.Fatalf("leading whitespace: %v", err)
	}
}

func TestOpenRefusesAnInvalidSeed(t *testing.T) {
	s := newSigner(t)
	cases := map[string]func(*Document){
		"both cert and csr": func(d *Document) { d.Tenants[1].FirstAdmin.CertPEM = d.Tenants[0].FirstAdmin.CertPEM },
		"no admin binding":  func(d *Document) { d.Tenants[0].FirstAdmin.CertPEM = "" },
		"cert, no anchors":  func(d *Document) { d.Tenants[0].FirstAdmin.TrustAnchorsPEM = "" },
		"anchor not a cert": func(d *Document) { d.Tenants[1].FirstAdmin.TrustAnchorsPEM = d.Tenants[1].FirstAdmin.CSRPEM },
		"chain with a CSR":  func(d *Document) { d.Tenants[1].FirstAdmin.ChainPEM = d.Tenants[0].FirstAdmin.CertPEM },
		"unknown role":      func(d *Document) { d.Tenants[0].Assignments[0].Role = "nope" },
		"other assignee":    func(d *Document) { d.Tenants[0].Assignments[0].Username = "mallory" },
		"system tenant":     func(d *Document) { d.Tenants[0].ID = "system" },
		"duplicate tenant":  func(d *Document) { d.Tenants[1].ID = "acme" },
		"no tenants":        func(d *Document) { d.Tenants = nil },
		"version":           func(d *Document) { d.Version = 2 },
	}
	for name, edit := range cases {
		doc := testDoc(t)
		edit(&doc)
		_, err := Open(context.Background(), s.sealDoc(t, doc), s.v, testPolicy)
		var want *InvalidSeedError
		if !errors.As(err, &want) {
			t.Fatalf("%s: err = %v, want *InvalidSeedError", name, err)
		}
	}
	payload := []byte(`{"version":1,"signature_scheme":"ed25519","tenants":[],"extra":"x"}`)
	_, err := Open(context.Background(), s.seal(t, payload), s.v, testPolicy)
	var malformed *MalformedSeedError
	if !errors.As(err, &malformed) {
		t.Fatalf("unknown field: err = %v, want *MalformedSeedError", err)
	}
}
