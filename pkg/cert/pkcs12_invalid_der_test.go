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

package cert

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"testing"
	"time"
)

// TestEncodePKCS12_InvalidCACert checks that a CA certificate whose PEM block
// decodes but holds invalid DER is refused with a CertExportError. The
// encoder runs on the caller's side, because no private key may reach a
// node, so a caller that supplies its own CA file (the CLI's
// "ca export-bundle" --ca-pem) can hand it malformed DER.
func TestEncodePKCS12_InvalidCACert(t *testing.T) {
	p, _, _ := initializeProvider(t)
	ctx := context.Background()

	// Generate a valid client cert bundle.
	req := &testRequest{Username: "pkcs12-ca-bad", TenantID: "system"}
	bundle, err := generateForTest(ctx, p, req)
	if err != nil {
		t.Fatalf("GenerateClientCert: %v", err)
	}

	// Build a cert PEM with invalid DER wrapped in valid PEM headers.
	invalidCACertPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: []byte("not-valid-der"),
	})

	_, err = EncodePKCS12(bundle.CertPEM, bundle.KeyPEM, invalidCACertPEM, "pw")
	if err == nil {
		t.Fatal("expected error for invalid CA cert DER")
	}
	var exportErr *CertExportError
	if !errors.As(err, &exportErr) {
		t.Fatalf("expected *CertExportError, got %T: %v", err, err)
	}
}

// TestEncodePKCS12_InvalidCertDER exercises the x509.ParseCertificate error
// path in EncodePKCS12 when the cert block contains non-DER data.
func TestEncodePKCS12_InvalidCertDER(t *testing.T) {
	// Build a valid EC key PEM.
	privKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(privKey)
	if err != nil {
		t.Fatalf("MarshalECPrivateKey: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	// Build a cert PEM with invalid DER.
	invalidCertPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: []byte("not-valid-der"),
	})

	_, err = EncodePKCS12(invalidCertPEM, keyPEM, nil, "pw")
	if err == nil {
		t.Fatal("expected error for invalid cert DER")
	}
	var exportErr *CertExportError
	if !errors.As(err, &exportErr) {
		t.Fatalf("expected *CertExportError, got %T: %v", err, err)
	}
}

// TestEncodePKCS12_InvalidKeyDER exercises the x509.ParseECPrivateKey error
// path in EncodePKCS12 when the key block contains non-DER data.
func TestEncodePKCS12_InvalidKeyDER(t *testing.T) {
	// Build a valid self-signed cert PEM to get past the cert parse.
	privKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		BasicConstraintsValid: true,
	}
	certDER, err := x509.CreateCertificate(rand.Reader, template, template, &privKey.PublicKey, privKey)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})

	// Build a key PEM with invalid DER.
	invalidKeyPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "EC PRIVATE KEY",
		Bytes: []byte("not-valid-key-der"),
	})

	_, err = EncodePKCS12(certPEM, invalidKeyPEM, nil, "pw")
	if err == nil {
		t.Fatal("expected error for invalid key DER")
	}
	var exportErr *CertExportError
	if !errors.As(err, &exportErr) {
		t.Fatalf("expected *CertExportError, got %T: %v", err, err)
	}
}
