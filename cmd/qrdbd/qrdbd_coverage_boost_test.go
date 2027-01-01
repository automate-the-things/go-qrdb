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

//go:build !integration

// qrdbd_coverage_boost_test.go adds unit-level tests for uncovered code paths
// in cmd/qrdbd that do not require starting a server or binding network ports.
package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"log/slog"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// generateReplicaID – basic success
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// generateCA – success and error paths
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// generateNodeCert – success
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// generateCATLS – success
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// canonicalizePath – basic success
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// CertReloader – keyDir != certDir path
// ---------------------------------------------------------------------------

func TestCertReloader_DifferentDirs(t *testing.T) {
	certDir := t.TempDir()
	keyDir := t.TempDir()

	certPath := filepath.Join(certDir, "server.crt")
	keyPath := filepath.Join(keyDir, "server.key")

	certPEM, keyPEM := makeTestCertBoost(t)
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	r, err := NewCertReloader(certPath, keyPath, slog.Default())
	if err != nil {
		t.Fatalf("NewCertReloader with separate dirs: %v", err)
	}
	defer func() { _ = r.Stop() }()

	if r.cert.Load() == nil {
		t.Error("expected loaded certificate")
	}
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// makeTestCertBoost generates a self-signed ECDSA P-256 cert + key PEM pair.
func makeTestCertBoost(t *testing.T) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("keygen: %v", err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatalf("serial: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	// Verify the pair is valid.
	if _, err := tls.X509KeyPair(certPEM, keyPEM); err != nil {
		t.Fatalf("key pair invalid: %v", err)
	}
	return
}
