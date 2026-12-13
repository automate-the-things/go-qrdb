package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/fsnotify/fsnotify"
)

// refuseWatch makes watchDir fail for dir, as a directory the process may not
// watch would, and restores the real watch when the test ends. It does not
// depend on file permissions, so the test runs the same as root or not.
func refuseWatch(t *testing.T, dir string) {
	t.Helper()
	watch := watchDir
	t.Cleanup(func() { watchDir = watch })
	watchDir = func(w *fsnotify.Watcher, d string) error {
		if d == dir {
			return &os.PathError{Op: "watch", Path: d, Err: os.ErrPermission}
		}
		return watch(w, d)
	}
}

// A reloader whose certificate or key directory cannot be watched refuses to
// start rather than serve a certificate it would never see rotated.
func TestNewCertReloader_UnwatchableDirectory(t *testing.T) {
	certPEM, keyPEM := testCertPair(t)

	shared := t.TempDir()
	certPath, keyPath := writeCertFiles(t, shared, certPEM, keyPEM)
	refuseWatch(t, shared)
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
	refuseWatch(t, keyDir)
	if r, err := NewCertReloader(certPath, keyPath, testLogger()); r != nil || !errors.As(err, &cre) || cre.Path != keyDir {
		t.Fatalf("unwatchable key dir = %v, %v; want a *CertReloadError naming %s", r, err, keyDir)
	}
}
