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

package ceremonytest

import (
	"crypto/x509"
	"encoding/pem"
	"testing"
)

// TestNewCA_ReturnsTheCAItsPEMNames proves the returned PEM is the CA's own
// certificate, named as asked.
func TestNewCA_ReturnsTheCAItsPEMNames(t *testing.T) {
	ca, certPEM := NewCA(t, "Fixture CA")
	cert, err := ca.CACertificate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode(certPEM)
	if block == nil {
		t.Fatal("the returned certificate is not PEM")
	}
	if string(block.Bytes) != string(cert.Raw) {
		t.Fatal("the returned PEM is not the CA's certificate")
	}
	if cert.Subject.CommonName != "Fixture CA" || !cert.IsCA {
		t.Fatalf("CA certificate = %q (IsCA %v)", cert.Subject.CommonName, cert.IsCA)
	}
}

// TestNewCA_IsFreshAndSelfSigned proves each call makes a new CA whose
// certificate verifies against itself.
func TestNewCA_IsFreshAndSelfSigned(t *testing.T) {
	a, aPEM := NewCA(t, "A")
	_, bPEM := NewCA(t, "B")
	if string(aPEM) == string(bPEM) {
		t.Fatal("two calls returned the same CA")
	}
	cert, err := a.CACertificate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(aPEM)
	if _, err := cert.Verify(x509.VerifyOptions{Roots: pool}); err != nil {
		t.Fatalf("CA certificate does not verify against itself: %v", err)
	}
}
