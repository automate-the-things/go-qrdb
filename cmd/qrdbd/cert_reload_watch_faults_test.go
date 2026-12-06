package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// lockListing leaves dir traversable but unreadable: its files still open,
// but the directory itself cannot be watched.
func lockListing(t *testing.T, dir string) {
	t.Helper()
	if err := os.Chmod(dir, 0o100); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
}

// A reloader whose certificate or key directory cannot be watched refuses to
// start rather than serve a certificate it would never see rotated.
func TestNewCertReloader_UnwatchableDirectory(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root watches any directory")
	}
	certPEM, keyPEM := testCertPair(t)

	shared := t.TempDir()
	certPath, keyPath := writeCertFiles(t, shared, certPEM, keyPEM)
	lockListing(t, shared)
	var cre *CertReloadError
	if r, err := NewCertReloader(certPath, keyPath, testLogger()); r != nil || !errors.As(err, &cre) || cre.Path != shared {
		t.Fatalf("unwatchable cert dir = %v, %v; want a *CertReloadError naming %s", r, err, shared)
	}

	certDir, keyDir := t.TempDir(), t.TempDir()
	certPath = filepath.Join(certDir, "tls.crt")
	keyPath = filepath.Join(keyDir, "tls.key")
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	lockListing(t, keyDir)
	if r, err := NewCertReloader(certPath, keyPath, testLogger()); r != nil || !errors.As(err, &cre) || cre.Path != keyDir {
		t.Fatalf("unwatchable key dir = %v, %v; want a *CertReloadError naming %s", r, err, keyDir)
	}
}
