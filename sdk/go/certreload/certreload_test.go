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

package certreload_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/certreload"
)

// writePair writes a new self-signed certificate for name and its key to
// certPath and keyPath.
func writePair(t *testing.T, certPath, keyPath, name string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	for path, block := range map[string]*pem.Block{
		certPath: {Type: "CERTIFICATE", Bytes: der},
		keyPath:  {Type: "PRIVATE KEY", Bytes: keyDER},
	} {
		if err := os.WriteFile(path, pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}
}

// commonName returns the subject name of the leaf in cert.
func commonName(t *testing.T, cert *tls.Certificate) string {
	t.Helper()
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	return leaf.Subject.CommonName
}

// TestNew_ServesAndReloads checks that both handshake callbacks return the
// certificate of the files, before and after a reload.
func TestNew_ServesAndReloads(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	writePair(t, certPath, keyPath, "first")

	r, err := certreload.New(certPath, keyPath, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		if err := r.Stop(); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})

	check := func(want string) {
		t.Helper()
		server, err := r.GetCertificate(&tls.ClientHelloInfo{})
		if err != nil {
			t.Fatalf("GetCertificate: %v", err)
		}
		client, err := r.GetClientCertificate(&tls.CertificateRequestInfo{})
		if err != nil {
			t.Fatalf("GetClientCertificate: %v", err)
		}
		if s, c := commonName(t, server), commonName(t, client); s != want || c != want {
			t.Fatalf("served certificates = %q and %q, want %q", s, c, want)
		}
	}
	check("first")

	writePair(t, certPath, keyPath, "second")
	if err := r.Reload(); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	check("second")
}

// TestNew_MissingFile checks the typed error of files that cannot be read.
func TestNew_MissingFile(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent.crt")
	r, err := certreload.New(missing, missing, nil)
	var loadErr *certreload.Error
	if !errors.As(err, &loadErr) {
		t.Fatalf("New = %v, %v; want *certreload.Error", r, err)
	}
	if loadErr.Path != missing || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("error = %v (path %q); want %q not found", err, loadErr.Path, missing)
	}
}
