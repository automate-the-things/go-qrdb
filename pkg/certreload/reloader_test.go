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

package certreload

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"log/slog"
	"math/big"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// test helpers
// ---------------------------------------------------------------------------

// testCertPair generates an ECDSA P-256 self-signed certificate and
// returns the PEM-encoded certificate and private key bytes.
func testCertPair(t *testing.T) (certPEM, keyPEM []byte) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	require.NoError(t, err)

	template := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			Organization: []string{"cert-reload-test"},
			CommonName:   "localhost",
		},
		DNSNames:              []string{"localhost"},
		NotBefore:             time.Now().Add(-1 * time.Minute),
		NotAfter:              time.Now().Add(1 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}

	certDER, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)

	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)

	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	return certPEM, keyPEM
}

// writeCertFiles writes the PEM-encoded cert and key to files inside
// dir and returns the file paths.
func writeCertFiles(t *testing.T, dir string, certPEM, keyPEM []byte) (certPath, keyPath string) {
	t.Helper()

	certPath = filepath.Join(dir, "server.crt")
	keyPath = filepath.Join(dir, "server.key")

	require.NoError(t, os.WriteFile(certPath, certPEM, 0o600))
	require.NoError(t, os.WriteFile(keyPath, keyPEM, 0o600))

	return certPath, keyPath
}

// testLogger returns a slog.Logger that discards output. Tests that
// need to verify log messages can replace this with a custom handler.
func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// ---------------------------------------------------------------------------
// TestReloader_InitialLoad
// ---------------------------------------------------------------------------

func TestReloader_InitialLoad(t *testing.T) {
	dir := t.TempDir()
	certPEM, keyPEM := testCertPair(t)
	certPath, keyPath := writeCertFiles(t, dir, certPEM, keyPEM)

	r, err := New(certPath, keyPath, testLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Stop() })

	loaded := r.cert.Load()
	require.NotNil(t, loaded, "initial certificate must be loaded")

	// Parse the original PEM to compare leaf fingerprints.
	expected, err := tls.X509KeyPair(certPEM, keyPEM)
	require.NoError(t, err)

	assert.Equal(t, expected.Certificate, loaded.Certificate,
		"loaded certificate DER bytes must match the original")
}

// TestReloader_SeparateDirectories verifies the reloader watches both
// parent directories when the cert and key live under different paths (a common
// Kubernetes secret layout), exercising the keyDir != certDir watch branch.
func TestReloader_SeparateDirectories(t *testing.T) {
	certPEM, keyPEM := testCertPair(t)
	certDir := t.TempDir()
	keyDir := t.TempDir()
	certPath := filepath.Join(certDir, "tls.crt")
	keyPath := filepath.Join(keyDir, "tls.key")
	require.NoError(t, os.WriteFile(certPath, certPEM, 0o600))
	require.NoError(t, os.WriteFile(keyPath, keyPEM, 0o600))

	r, err := New(certPath, keyPath, testLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Stop() })

	require.NotNil(t, r.cert.Load(), "initial certificate must be loaded")
}

func TestReloader_InitialLoad_InvalidCert(t *testing.T) {
	dir := t.TempDir()

	certPath := filepath.Join(dir, "bad.crt")
	keyPath := filepath.Join(dir, "bad.key")
	require.NoError(t, os.WriteFile(certPath, []byte("not-a-cert"), 0o600))
	require.NoError(t, os.WriteFile(keyPath, []byte("not-a-key"), 0o600))

	_, err := New(certPath, keyPath, testLogger())
	require.Error(t, err)

	var reloadErr *Error
	assert.True(t, errors.As(err, &reloadErr), "error must be *Error")
}

func TestReloader_InitialLoad_MissingFile(t *testing.T) {
	dir := t.TempDir()

	certPath := filepath.Join(dir, "nonexistent.crt")
	keyPath := filepath.Join(dir, "nonexistent.key")

	_, err := New(certPath, keyPath, testLogger())
	require.Error(t, err)

	var reloadErr *Error
	assert.True(t, errors.As(err, &reloadErr), "error must be *Error")
}

// ---------------------------------------------------------------------------
// TestReloader_GetCertificate
// ---------------------------------------------------------------------------

func TestReloader_GetCertificate(t *testing.T) {
	dir := t.TempDir()
	certPEM, keyPEM := testCertPair(t)
	certPath, keyPath := writeCertFiles(t, dir, certPEM, keyPEM)

	r, err := New(certPath, keyPath, testLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Stop() })

	cert, err := r.GetCertificate(nil)
	require.NoError(t, err)
	require.NotNil(t, cert)

	expected, err := tls.X509KeyPair(certPEM, keyPEM)
	require.NoError(t, err)

	assert.Equal(t, expected.Certificate, cert.Certificate,
		"GetCertificate must return the currently loaded cert")
}

func TestReloader_GetCertificate_WithClientHello(t *testing.T) {
	dir := t.TempDir()
	certPEM, keyPEM := testCertPair(t)
	certPath, keyPath := writeCertFiles(t, dir, certPEM, keyPEM)

	r, err := New(certPath, keyPath, testLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Stop() })

	hello := &tls.ClientHelloInfo{ServerName: "localhost"}
	cert, err := r.GetCertificate(hello)
	require.NoError(t, err)
	require.NotNil(t, cert, "GetCertificate must work with non-nil ClientHelloInfo")
}

func TestReloader_GetClientCertificate(t *testing.T) {
	dir := t.TempDir()
	certPEM, keyPEM := testCertPair(t)
	certPath, keyPath := writeCertFiles(t, dir, certPEM, keyPEM)

	r, err := New(certPath, keyPath, testLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Stop() })

	cert, err := r.GetClientCertificate(&tls.CertificateRequestInfo{})
	require.NoError(t, err)
	require.NotNil(t, cert)

	expected, err := tls.X509KeyPair(certPEM, keyPEM)
	require.NoError(t, err)

	assert.Equal(t, expected.Certificate, cert.Certificate,
		"GetClientCertificate must present the currently loaded cert")
}

func TestReloader_GetClientCertificate_AfterReload(t *testing.T) {
	dir := t.TempDir()
	origCert, origKey := testCertPair(t)
	certPath, keyPath := writeCertFiles(t, dir, origCert, origKey)

	r, err := New(certPath, keyPath, testLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Stop() })

	newCert, newKey := testCertPair(t)
	require.NoError(t, os.WriteFile(certPath, newCert, 0o600))
	require.NoError(t, os.WriteFile(keyPath, newKey, 0o600))
	require.NoError(t, r.Reload())

	cert, err := r.GetClientCertificate(nil)
	require.NoError(t, err)

	expected, err := tls.X509KeyPair(newCert, newKey)
	require.NoError(t, err)

	assert.Equal(t, expected.Certificate, cert.Certificate,
		"after Reload a dialed connection must present the new certificate")
}

// ---------------------------------------------------------------------------
// TestReloader_Reload
// ---------------------------------------------------------------------------

func TestReloader_Reload(t *testing.T) {
	dir := t.TempDir()
	origCert, origKey := testCertPair(t)
	certPath, keyPath := writeCertFiles(t, dir, origCert, origKey)

	r, err := New(certPath, keyPath, testLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Stop() })

	// Generate a new certificate and overwrite the files.
	newCert, newKey := testCertPair(t)
	require.NoError(t, os.WriteFile(certPath, newCert, 0o600))
	require.NoError(t, os.WriteFile(keyPath, newKey, 0o600))

	// Manually reload.
	require.NoError(t, r.Reload())

	loaded, err := r.GetCertificate(nil)
	require.NoError(t, err)

	expected, err := tls.X509KeyPair(newCert, newKey)
	require.NoError(t, err)

	assert.Equal(t, expected.Certificate, loaded.Certificate,
		"after Reload the new certificate must be served")
}

func TestReloader_Reload_PreservesOldOnError(t *testing.T) {
	dir := t.TempDir()
	origCert, origKey := testCertPair(t)
	certPath, keyPath := writeCertFiles(t, dir, origCert, origKey)

	r, err := New(certPath, keyPath, testLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Stop() })

	// Capture the original loaded cert for comparison.
	origLoaded := r.cert.Load()

	// Overwrite with invalid data.
	require.NoError(t, os.WriteFile(certPath, []byte("garbage"), 0o600))

	err = r.Reload()
	require.Error(t, err)

	var reloadErr *Error
	assert.True(t, errors.As(err, &reloadErr))

	// The original certificate must still be served.
	current, err := r.GetCertificate(nil)
	require.NoError(t, err)
	assert.Equal(t, origLoaded.Certificate, current.Certificate,
		"failed reload must preserve the previous certificate")
}

// ---------------------------------------------------------------------------
// TestReloader_FileWatch
// ---------------------------------------------------------------------------

func TestReloader_FileWatch(t *testing.T) {
	dir := t.TempDir()
	origCert, origKey := testCertPair(t)
	certPath, keyPath := writeCertFiles(t, dir, origCert, origKey)

	r, err := New(certPath, keyPath, testLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Stop() })

	origLoaded := r.cert.Load()

	// Generate a new certificate and overwrite the files to trigger
	// fsnotify events.
	newCert, newKey := testCertPair(t)
	require.NoError(t, os.WriteFile(keyPath, newKey, 0o600))
	require.NoError(t, os.WriteFile(certPath, newCert, 0o600))

	// Wait for the debounce timer to fire and reload to complete.
	// The debounce interval is 100ms; we poll up to 2 seconds.
	expected, err := tls.X509KeyPair(newCert, newKey)
	require.NoError(t, err)

	require.Eventuallyf(t, func() bool { return r.cert.Load() != origLoaded },
		2*time.Second, 20*time.Millisecond,
		"certificate was not auto-reloaded within 2 seconds")
	assert.Equal(t, expected.Certificate, r.cert.Load().Certificate,
		"auto-reloaded certificate must match the newly written files")
}

func TestReloader_FileWatch_IgnoresUnrelatedFiles(t *testing.T) {
	dir := t.TempDir()
	origCert, origKey := testCertPair(t)
	certPath, keyPath := writeCertFiles(t, dir, origCert, origKey)

	r, err := New(certPath, keyPath, testLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Stop() })

	origLoaded := r.cert.Load()

	// Write an unrelated file in the same directory.
	unrelated := filepath.Join(dir, "unrelated.txt")
	require.NoError(t, os.WriteFile(unrelated, []byte("hello"), 0o600))

	// Observe the reloader for three debounce intervals: no spurious reload.
	assert.Never(t, func() bool {
		return r.cert.Load() != origLoaded
	}, 300*time.Millisecond, 10*time.Millisecond,
		"writing an unrelated file must not trigger a reload")
}

// ---------------------------------------------------------------------------
// TestReloader_InvalidCert (Reload with bad data)
// ---------------------------------------------------------------------------

func TestReloader_InvalidCert(t *testing.T) {
	dir := t.TempDir()
	origCert, origKey := testCertPair(t)
	certPath, keyPath := writeCertFiles(t, dir, origCert, origKey)

	r, err := New(certPath, keyPath, testLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Stop() })

	origLoaded := r.cert.Load()

	// Write invalid PEM data to the cert file.
	require.NoError(t, os.WriteFile(certPath, []byte("invalid-pem-data"), 0o600))
	require.NoError(t, os.WriteFile(keyPath, []byte("invalid-key-data"), 0o600))

	err = r.Reload()
	require.Error(t, err)

	var reloadErr *Error
	require.True(t, errors.As(err, &reloadErr))
	assert.Contains(t, reloadErr.Error(), "TLS certificate reload failed")

	// The old cert must still be in place.
	current, err := r.GetCertificate(nil)
	require.NoError(t, err)
	assert.Equal(t, origLoaded.Certificate, current.Certificate)
}

func TestReloader_InvalidCert_MismatchedKeyPair(t *testing.T) {
	dir := t.TempDir()
	origCert, origKey := testCertPair(t)
	certPath, keyPath := writeCertFiles(t, dir, origCert, origKey)

	r, err := New(certPath, keyPath, testLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Stop() })

	// Generate a second pair and mix cert from pair 1 with key from pair 2.
	_, otherKey := testCertPair(t)
	require.NoError(t, os.WriteFile(keyPath, otherKey, 0o600))

	err = r.Reload()
	require.Error(t, err)

	var reloadErr *Error
	assert.True(t, errors.As(err, &reloadErr))
}

// ---------------------------------------------------------------------------
// TestReloader_Stop
// ---------------------------------------------------------------------------

func TestReloader_Stop(t *testing.T) {
	dir := t.TempDir()
	certPEM, keyPEM := testCertPair(t)
	certPath, keyPath := writeCertFiles(t, dir, certPEM, keyPEM)

	r, err := New(certPath, keyPath, testLogger())
	require.NoError(t, err)

	require.NoError(t, r.Stop())

	// GetCertificate must still work after stop (returns last loaded).
	cert, err := r.GetCertificate(nil)
	require.NoError(t, err)
	require.NotNil(t, cert)
}

func TestReloader_Stop_Idempotent(t *testing.T) {
	dir := t.TempDir()
	certPEM, keyPEM := testCertPair(t)
	certPath, keyPath := writeCertFiles(t, dir, certPEM, keyPEM)

	r, err := New(certPath, keyPath, testLogger())
	require.NoError(t, err)

	require.NoError(t, r.Stop())

	// Second call must not panic and must return nil.
	assert.NotPanics(t, func() {
		err := r.Stop()
		assert.NoError(t, err)
	})
}

// TestReloader_New_DirectoryGone removes one of the two directories after the
// pair was read and before it is watched. The key is a named pipe, so the
// removal happens while New waits for the key.
func TestReloader_New_DirectoryGone(t *testing.T) {
	for _, tc := range []struct {
		name string
		gone func(certDir, keyDir string) string
	}{
		{"certificate", func(certDir, _ string) string { return certDir }},
		{"key", func(_, keyDir string) string { return keyDir }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			certPEM, keyPEM := testCertPair(t)
			certDir, keyDir := filepath.Join(t.TempDir(), "certs"), filepath.Join(t.TempDir(), "keys")
			require.NoError(t, os.Mkdir(certDir, 0o700))
			require.NoError(t, os.Mkdir(keyDir, 0o700))
			certPath, keyPath := filepath.Join(certDir, "tls.crt"), filepath.Join(keyDir, "tls.key")
			require.NoError(t, os.WriteFile(certPath, certPEM, 0o600))
			require.NoError(t, syscall.Mkfifo(keyPath, 0o600))
			gone := tc.gone(certDir, keyDir)

			written := make(chan error, 1)
			go func() {
				pipe, err := os.OpenFile(keyPath, os.O_WRONLY, 0)
				if err != nil {
					written <- err
					return
				}
				err = os.RemoveAll(gone)
				_, writeErr := pipe.Write(keyPEM)
				written <- errors.Join(err, writeErr, pipe.Close())
			}()

			r, err := New(certPath, keyPath, testLogger())
			require.NoError(t, <-written)
			require.Nil(t, r)
			var reloadErr *Error
			require.ErrorAs(t, err, &reloadErr)
			assert.Equal(t, gone, reloadErr.Path)
			assert.ErrorIs(t, err, os.ErrNotExist)
		})
	}
}

// TestReloader_New_WorkingDirectoryGone gives a relative path, which cannot be
// resolved once the working directory was removed.
func TestReloader_New_WorkingDirectoryGone(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "gone")
	require.NoError(t, os.Mkdir(dir, 0o700))
	t.Chdir(dir)
	require.NoError(t, os.Remove(dir))

	for relative, paths := range map[string][2]string{
		"tls.crt": {"tls.crt", "/tls.key"},
		"tls.key": {"/tls.crt", "tls.key"},
	} {
		r, err := New(paths[0], paths[1], testLogger())
		require.Nil(t, r)
		var reloadErr *Error
		require.ErrorAs(t, err, &reloadErr)
		assert.Equal(t, relative, reloadErr.Path)
	}
}

func TestReloader_Stop_Concurrent(t *testing.T) {
	certPEM, keyPEM := testCertPair(t)
	certPath, keyPath := writeCertFiles(t, t.TempDir(), certPEM, keyPEM)
	r, err := New(certPath, keyPath, testLogger())
	require.NoError(t, err)

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { assert.NoError(t, r.Stop()) })
	}
	wg.Wait()
}

func TestReloader_NilLoggerIsTheDefault(t *testing.T) {
	certPEM, keyPEM := testCertPair(t)
	certPath, keyPath := writeCertFiles(t, t.TempDir(), certPEM, keyPEM)
	r, err := New(certPath, keyPath, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Stop() })
	require.NoError(t, r.Reload())
}

func TestReloader_Stop_NoReloadAfterStop(t *testing.T) {
	dir := t.TempDir()
	origCert, origKey := testCertPair(t)
	certPath, keyPath := writeCertFiles(t, dir, origCert, origKey)

	r, err := New(certPath, keyPath, testLogger())
	require.NoError(t, err)

	origLoaded := r.cert.Load()
	require.NoError(t, r.Stop())

	// Write new certs after stop.
	newCert, newKey := testCertPair(t)
	require.NoError(t, os.WriteFile(certPath, newCert, 0o600))
	require.NoError(t, os.WriteFile(keyPath, newKey, 0o600))

	// Observe the reloader for three debounce intervals: no reload after Stop.
	assert.Never(t, func() bool {
		return r.cert.Load() != origLoaded
	}, 300*time.Millisecond, 10*time.Millisecond,
		"filesystem events after Stop must not trigger a reload")
}

// ---------------------------------------------------------------------------
// Reloader watch: debounce Reload error path
//
// When the watched cert file is overwritten with invalid data, the
// debounce timer fires and Reload fails. This covers the error branch
// inside the debounce callback.
// ---------------------------------------------------------------------------

// recordingHandler is a test-only slog.Handler that sends each record's
// message on a buffered channel, so a test can wait for the watch goroutine
// to log a given message instead of sleeping. A full channel drops the
// message rather than blocking the logger.
type recordingHandler struct {
	messages chan string
}

func newRecordingHandler() *recordingHandler {
	return &recordingHandler{messages: make(chan string, 64)}
}

func (h *recordingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *recordingHandler) Handle(_ context.Context, r slog.Record) error {
	select {
	case h.messages <- r.Message:
	default:
	}
	return nil
}

func (h *recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *recordingHandler) WithGroup(string) slog.Handler { return h }

// waitFor blocks until msg is logged, skipping other messages, and fails
// the test if it is not logged within 5 s.
func (h *recordingHandler) waitFor(t *testing.T, msg string) {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case got := <-h.messages:
			if got == msg {
				return
			}
		case <-timeout:
			t.Fatalf("log message %q never recorded", msg)
		}
	}
}

func TestReloader_FileWatch_DebounceReloadError(t *testing.T) {
	dir := t.TempDir()
	certPEM, keyPEM := testCertPair(t)
	certPath, keyPath := writeCertFiles(t, dir, certPEM, keyPEM)

	h := newRecordingHandler()
	r, err := New(certPath, keyPath, slog.New(h))
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Stop() })

	origLoaded := r.cert.Load()

	// Overwrite the cert file with invalid data to make the debounced
	// Reload fail. Write to both files to ensure the fsnotify event fires.
	require.NoError(t, os.WriteFile(certPath, []byte("invalid-cert"), 0o600))
	require.NoError(t, os.WriteFile(keyPath, []byte("invalid-key"), 0o600))

	// Wait for the debounced Reload to report its failure.
	h.waitFor(t, "debounced reload failed")

	// The original certificate must still be served because the reload
	// failed and the old cert is preserved.
	current := r.cert.Load()
	assert.Equal(t, origLoaded.Certificate, current.Certificate,
		"failed debounce reload must preserve the original certificate")
}

// ---------------------------------------------------------------------------
// Reloader watch: watcher.Errors path
//
// Sends an error through the fsnotify watcher's Errors channel to exercise
// the error logging branch in the watch goroutine.
// ---------------------------------------------------------------------------

func TestReloader_FileWatch_WatcherError(t *testing.T) {
	dir := t.TempDir()
	certPEM, keyPEM := testCertPair(t)
	certPath, keyPath := writeCertFiles(t, dir, certPEM, keyPEM)

	h := newRecordingHandler()
	r, err := New(certPath, keyPath, slog.New(h))
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Stop() })

	// Send a synthetic error through the watcher's error channel.
	r.watcher.Errors <- errors.New("synthetic watcher error")

	// Wait for the watch goroutine to log the error.
	h.waitFor(t, "filesystem watcher error")

	// The reloader should still be functional.
	cert, err := r.GetCertificate(nil)
	require.NoError(t, err)
	require.NotNil(t, cert)
}

// ---------------------------------------------------------------------------
// TestError
// ---------------------------------------------------------------------------

func TestError_Error(t *testing.T) {
	inner := errors.New("permission denied")
	e := &Error{Path: "/etc/tls/cert.pem", Err: inner}

	msg := e.Error()
	assert.Contains(t, msg, "TLS certificate reload failed")
	assert.Contains(t, msg, "/etc/tls/cert.pem")
	assert.Contains(t, msg, "permission denied")
}

func TestError_Unwrap(t *testing.T) {
	inner := errors.New("io error")
	e := &Error{Path: "/tmp/cert.pem", Err: inner}

	assert.Equal(t, inner, e.Unwrap())
	assert.True(t, errors.Is(e, inner))
}

func TestError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("file not found")
	err := &Error{Path: "/etc/certs/node.pem", Err: inner}
	want := `cli: TLS certificate reload failed for "/etc/certs/node.pem": file not found`
	if err.Error() != want {
		t.Fatalf("Error.Error() = %q, want %q", err.Error(), want)
	}
	if err.Unwrap() != inner {
		t.Fatal("Error.Unwrap() did not return inner error")
	}
}

func TestError_ErrorsIs(t *testing.T) {
	inner := errors.New("bad certificate")
	err := &Error{Path: "/data/tls.pem", Err: inner}
	if !errors.Is(err, inner) {
		t.Fatal("errors.Is() should find inner error through Unwrap")
	}
}

// ---------------------------------------------------------------------------
// TestReloader_KeyInDifferentDir
// ---------------------------------------------------------------------------

func TestReloader_KeyInDifferentDir(t *testing.T) {
	certDir := t.TempDir()
	keyDir := t.TempDir()

	certPEM, keyPEM := testCertPair(t)

	certPath := filepath.Join(certDir, "server.crt")
	keyPath := filepath.Join(keyDir, "server.key")
	require.NoError(t, os.WriteFile(certPath, certPEM, 0o600))
	require.NoError(t, os.WriteFile(keyPath, keyPEM, 0o600))

	r, err := New(certPath, keyPath, testLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Stop() })

	// Verify the certificate was loaded correctly.
	loaded, err := r.GetCertificate(nil)
	require.NoError(t, err)
	require.NotNil(t, loaded)

	expected, err := tls.X509KeyPair(certPEM, keyPEM)
	require.NoError(t, err)

	assert.Equal(t, expected.Certificate, loaded.Certificate,
		"certificate loaded from separate dirs must match the original")

	// Verify manual reload works when key is in a different directory.
	newCert, newKey := testCertPair(t)
	require.NoError(t, os.WriteFile(certPath, newCert, 0o600))
	require.NoError(t, os.WriteFile(keyPath, newKey, 0o600))

	require.NoError(t, r.Reload())

	reloaded, err := r.GetCertificate(nil)
	require.NoError(t, err)

	expectedNew, err := tls.X509KeyPair(newCert, newKey)
	require.NoError(t, err)

	assert.Equal(t, expectedNew.Certificate, reloaded.Certificate,
		"reloaded certificate from separate dirs must match the new pair")
}

// ---------------------------------------------------------------------------
// TestReloader_FileWatch_KeyDirChange
// ---------------------------------------------------------------------------

func TestReloader_FileWatch_KeyDirChange(t *testing.T) {
	certDir := t.TempDir()
	keyDir := t.TempDir()

	origCert, origKey := testCertPair(t)

	certPath := filepath.Join(certDir, "server.crt")
	keyPath := filepath.Join(keyDir, "server.key")
	require.NoError(t, os.WriteFile(certPath, origCert, 0o600))
	require.NoError(t, os.WriteFile(keyPath, origKey, 0o600))

	r, err := New(certPath, keyPath, testLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Stop() })

	origLoaded := r.cert.Load()

	// Generate a new certificate pair and overwrite both files.
	newCert, newKey := testCertPair(t)
	require.NoError(t, os.WriteFile(keyPath, newKey, 0o600))
	require.NoError(t, os.WriteFile(certPath, newCert, 0o600))

	// Wait for the debounce timer to fire and reload to complete.
	expected, err := tls.X509KeyPair(newCert, newKey)
	require.NoError(t, err)

	require.Eventuallyf(t, func() bool { return r.cert.Load() != origLoaded },
		2*time.Second, 20*time.Millisecond,
		"certificate was not auto-reloaded within 2 seconds when key is in a separate directory")
	assert.Equal(t, expected.Certificate, r.cert.Load().Certificate,
		"auto-reloaded certificate must match the newly written files when key is in separate dir")
}
