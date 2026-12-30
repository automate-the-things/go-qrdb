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

package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/clustertls"
)

// TestCertReloader_DifferentDirs gives the reloader a key directory that
// differs from the certificate directory.
func TestCertReloader_DifferentDirs(t *testing.T) {
	certDir := t.TempDir()
	keyDir := t.TempDir()

	certPath := filepath.Join(certDir, "server.crt")
	keyPath := filepath.Join(keyDir, "server.key")

	certPEM, keyPEM := makeSelfSignedCert(t)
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

// makeSelfSignedCert generates a self-signed ECDSA P-256 cert + key PEM
// pair.
func makeSelfSignedCert(t *testing.T) (certPEM, keyPEM []byte) {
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

func TestWireCertReloader_WiresGetCertificate(t *testing.T) {
	dir := t.TempDir()

	// Write the cert and key produced by generateCATLS.
	bundle, err := generateCATLS()
	require.NoError(t, err)

	certPath := filepath.Join(dir, "node-cert.pem")
	keyPath := filepath.Join(dir, "node-key.pem")
	require.NoError(t, os.WriteFile(certPath, bundle.CertPEM, 0o600))
	require.NoError(t, os.WriteFile(keyPath, bundle.KeyPEM, 0o600))

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	err = wireCertReloader(bundle, certPath, keyPath, logger)
	require.NoError(t, err)

	// GetCertificate must be wired and Certificates must be cleared.
	require.NotNil(t, bundle.TLSConfig.GetCertificate,
		"wireCertReloader must set GetCertificate callback")
	assert.Empty(t, bundle.TLSConfig.Certificates,
		"wireCertReloader must clear static Certificates slice")
	require.NotNil(t, bundle.Reloader,
		"wireCertReloader must populate bundle.Reloader")

	// Cleanup the reloader goroutine.
	t.Cleanup(func() { _ = bundle.Reloader.Stop() })

	// With Certificates cleared, a connection dialed from this config
	// presents only what GetClientCertificate returns: the served leaf.
	require.NotNil(t, bundle.TLSConfig.GetClientCertificate,
		"wireCertReloader must set GetClientCertificate callback")
	clientCert, err := bundle.TLSConfig.GetClientCertificate(&tls.CertificateRequestInfo{})
	require.NoError(t, err)
	serverCert, err := bundle.TLSConfig.GetCertificate(nil)
	require.NoError(t, err)
	assert.Equal(t, serverCert.Certificate, clientCert.Certificate,
		"a dialed connection must present the same leaf the listeners serve")
}

func TestWireCertReloader_InvalidCertReturnsError(t *testing.T) {
	dir := t.TempDir()

	bundle, err := generateCATLS()
	require.NoError(t, err)

	certPath := filepath.Join(dir, "bad-cert.pem")
	keyPath := filepath.Join(dir, "bad-key.pem")
	require.NoError(t, os.WriteFile(certPath, []byte("not-a-cert"), 0o600))
	require.NoError(t, os.WriteFile(keyPath, []byte("not-a-key"), 0o600))

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	err = wireCertReloader(bundle, certPath, keyPath, logger)
	require.Error(t, err)
	var cre *CertReloadError
	require.True(t, errors.As(err, &cre))
}

func TestLoadTLSFromFiles_InvalidCACert(t *testing.T) {
	dir := t.TempDir()

	bundle, err := generateCATLS()
	require.NoError(t, err)

	// Write a corrupt CA cert.
	caFile := filepath.Join(dir, "ca-bad.pem")
	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	require.NoError(t, os.WriteFile(caFile, []byte("not-a-cert"), 0o600))
	require.NoError(t, os.WriteFile(certFile, bundle.CertPEM, 0o600))
	require.NoError(t, os.WriteFile(keyFile, bundle.KeyPEM, 0o600))

	_, err = loadTLSFromFiles(caFile, certFile, keyFile)
	require.Error(t, err)
	var loadErr *TLSLoadError
	require.True(t, errors.As(err, &loadErr))
}

func TestLoadTLSFromDir_InvalidCertFile(t *testing.T) {
	dir := t.TempDir()

	// Write CA and key but corrupt the cert file.
	validBundle, err := generateCATLS()
	require.NoError(t, err)

	require.NoError(t, os.WriteFile(filepath.Join(dir, "ca.pem"), validBundle.CACertPEM, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "node-cert.pem"), []byte("bad-cert"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "node-key.pem"), validBundle.KeyPEM, 0o600))

	_, err = loadTLSFromDir(dir)
	require.Error(t, err)
	var loadErr *TLSLoadError
	require.True(t, errors.As(err, &loadErr))
}

func TestLoadTLSFromDir_WithoutCAKey_ReturnsBundle(t *testing.T) {
	dir := t.TempDir()

	validBundle, err := generateCATLS()
	require.NoError(t, err)

	require.NoError(t, os.WriteFile(filepath.Join(dir, "ca.pem"), validBundle.CACertPEM, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "node-cert.pem"), validBundle.CertPEM, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "node-key.pem"), validBundle.KeyPEM, 0o600))
	// ca-key.pem intentionally absent.

	bundle, err := loadTLSFromDir(dir)
	require.NoError(t, err)
	require.NotNil(t, bundle)
	assert.Empty(t, bundle.CAKeyPEM, "CAKeyPEM must be empty when ca-key.pem is absent")
}

// TestCanonicalizePath_SymlinkLoopReturnsError verifies that a symlink cycle
// causes canonicalizePath to return an error. A symlink cycle triggers ELOOP
// from EvalSymlinks, which is not ErrNotExist.
func TestCanonicalizePath_SymlinkLoopReturnsError(t *testing.T) {
	dir := t.TempDir()

	// Create a cycle: a → b → a
	aPath := filepath.Join(dir, "a")
	bPath := filepath.Join(dir, "b")
	require.NoError(t, os.Symlink(bPath, aPath))
	require.NoError(t, os.Symlink(aPath, bPath))

	_, err := canonicalizePath(aPath)
	// On Linux, EvalSymlinks returns ELOOP which wraps os.ErrInvalid —
	// not os.ErrNotExist — so canonicalizePath must propagate it as an error.
	require.Error(t, err,
		"symlink cycle should cause canonicalizePath to return an error")
}

// TestLoadCAFilesUnion_SymlinkLoopReturnsError verifies that a symlink-cycle
// path causes canonicalizePath to propagate a non-ErrNotExist error, which
// loadCAFilesUnion wraps in a TLSLoadError.
func TestLoadCAFilesUnion_SymlinkLoopReturnsError(t *testing.T) {
	dir := t.TempDir()

	// Create a symlink cycle: a → b → a
	aPath := filepath.Join(dir, "loop-a.pem")
	bPath := filepath.Join(dir, "loop-b.pem")
	require.NoError(t, os.Symlink(bPath, aPath))
	require.NoError(t, os.Symlink(aPath, bPath))

	_, err := loadCAFilesUnion([]string{aPath})
	require.Error(t, err,
		"symlink loop in path must cause loadCAFilesUnion to return an error")
	var loadErr *TLSLoadError
	require.True(t, errors.As(err, &loadErr),
		"expected TLSLoadError, got %T: %v", err, err)
}

// TestLoadTLSFromFilesWithExtra_AdditionalCASymlinkLoopError verifies that a
// symlink-cycle path in additionalCAs causes loadTLSFromFilesWithExtra to
// propagate the error.
func TestLoadTLSFromFilesWithExtra_AdditionalCASymlinkLoopError(t *testing.T) {
	dir := t.TempDir()

	// Generate and write valid primary TLS material.
	bundle, err := generateCATLS()
	require.NoError(t, err)

	caPath := filepath.Join(dir, "ca.pem")
	certPath := filepath.Join(dir, "node-cert.pem")
	keyPath := filepath.Join(dir, "node-key.pem")
	require.NoError(t, os.WriteFile(caPath, bundle.CACertPEM, 0o600))
	require.NoError(t, os.WriteFile(certPath, bundle.CertPEM, 0o600))
	require.NoError(t, os.WriteFile(keyPath, bundle.KeyPEM, 0o600))

	// Create a symlink cycle as an additionalCA entry.
	loopA := filepath.Join(dir, "extra-a.pem")
	loopB := filepath.Join(dir, "extra-b.pem")
	require.NoError(t, os.Symlink(loopB, loopA))
	require.NoError(t, os.Symlink(loopA, loopB))

	_, err = loadTLSFromFilesWithExtra(
		caPath, certPath, keyPath,
		[]string{loopA}, // symlink loop in additionalCAs
		nil,
	)
	require.Error(t, err,
		"symlink-loop in additionalCAs must cause loadTLSFromFilesWithExtra to return an error")
}

// TestLoadTLSFromFilesWithExtra_ClientCASymlinkLoopError is the client-auth
// half: a symlink-cycle path in clientCAFiles fails the load too, rather than
// leave the client pool holding the primary CA alone.
func TestLoadTLSFromFilesWithExtra_ClientCASymlinkLoopError(t *testing.T) {
	dir := t.TempDir()
	bundle, err := generateCATLS()
	require.NoError(t, err)

	caPath := filepath.Join(dir, "ca.pem")
	certPath := filepath.Join(dir, "node-cert.pem")
	keyPath := filepath.Join(dir, "node-key.pem")
	require.NoError(t, os.WriteFile(caPath, bundle.CACertPEM, 0o600))
	require.NoError(t, os.WriteFile(certPath, bundle.CertPEM, 0o600))
	require.NoError(t, os.WriteFile(keyPath, bundle.KeyPEM, 0o600))

	loopA := filepath.Join(dir, "client-a.pem")
	loopB := filepath.Join(dir, "client-b.pem")
	require.NoError(t, os.Symlink(loopB, loopA))
	require.NoError(t, os.Symlink(loopA, loopB))

	_, err = loadTLSFromFilesWithExtra(caPath, certPath, keyPath, nil, []string{loopA})
	require.Error(t, err,
		"symlink-loop in clientCAFiles must cause loadTLSFromFilesWithExtra to return an error")
}

// TestResolveTLS_Path2_CachedCertsWithCAKey verifies that resolveTLS loads
// the certificates cached in the data directory when ca-key.pem is present.
func TestResolveTLS_Path2_CachedCertsWithCAKey(t *testing.T) {
	dataDir := t.TempDir()

	// Generate and persist a full bundle including the CA key, through the
	// storage primitive itself. cmd/qrdbd's persistFullBundle wrapper was
	// deleted with go-qrdb#264: it had no production caller and, writing
	// material without a role, could only ever produce a data directory the
	// daemon now refuses to boot on.
	bundle, err := generateCATLS()
	require.NoError(t, err)
	require.NoError(t, clustertls.PersistMaterial(&clustertls.Material{
		CACertPEM: bundle.CACertPEM,
		CAKeyPEM:  bundle.CAKeyPEM,
		CertPEM:   bundle.CertPEM,
		KeyPEM:    bundle.KeyPEM,
	}, dataDir))

	// Also write ca-key.pem so loadTLSFromDir picks it up.
	caKeyPath := filepath.Join(dataDir, "ca-key.pem")
	require.NoError(t, os.WriteFile(caKeyPath, bundle.CAKeyPEM, 0o600))

	// And the enrollment role, which every path that writes CA material
	// records. Without it this is the pre-role data directory go-qrdb#264
	// refuses to boot on rather than a cache.
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, clusterenroll.RoleFile),
		[]byte(clusterenroll.RoleSingleNode), 0o600))

	f := &startFlags{
		dataDir:         dataDir,
		discoveryMethod: "static",
		peers:           []string{},
		host:            testBindHost,
	}

	loaded, servers, err := resolveTLS(f, newDiscardLogger())
	require.NoError(t, err)
	require.NotNil(t, loaded)
	assert.Nil(t, servers)
	assert.NotEmpty(t, loaded.CAKeyPEM,
		"CAKeyPEM must be loaded when ca-key.pem is present")
}

func TestNewStatusCmd_MTLSBranch(t *testing.T) {
	// Generate a CA + leaf bundle to use as both server and client certs.
	bundle, err := generateCATLS()
	require.NoError(t, err)

	statusResp := statusResponse{
		NodeID:      "node-mtls",
		RaftAddress: "10.0.0.1:63001",
		ShardCount:  1,
		Shards: []shardStatus{
			{ShardID: 1, ReplicaID: 1, LeaderID: 1, Term: 3, IsLeader: true, Health: "healthy", LastApplied: 50},
		},
	}

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(statusResp)
	}))
	srv.TLS = bundle.TLSConfig.Clone()
	srv.TLS.ClientAuth = tls.NoClientCert
	srv.StartTLS()
	defer srv.Close()

	// Write the auto-generated CA cert to a file that the command trusts.
	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.pem")
	certFile := filepath.Join(dir, "client-cert.pem")
	keyFile := filepath.Join(dir, "client-key.pem")

	// Use the test server's CA cert for verification.
	srvCAPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	require.NoError(t, os.WriteFile(caFile, srvCAPEM, 0o600))
	require.NoError(t, os.WriteFile(certFile, bundle.CertPEM, 0o600))
	require.NoError(t, os.WriteFile(keyFile, bundle.KeyPEM, 0o600))

	addr := strings.TrimPrefix(srv.URL, "https://")

	cmd := newStatusCmd()
	buf := &bytes.Buffer{}
	cmd.SetOut(buf)
	cmd.SetArgs([]string{
		"--address", addr,
		"--tls-ca-file", caFile,
		"--tls-cert-file", certFile,
		"--tls-key-file", keyFile,
	})

	require.NoError(t, cmd.Execute())
	assert.Contains(t, buf.String(), "node-mtls")
}

func TestNewStatusCmd_MTLSInvalidCert(t *testing.T) {
	dir := t.TempDir()
	certFile := filepath.Join(dir, "bad-cert.pem")
	keyFile := filepath.Join(dir, "bad-key.pem")
	require.NoError(t, os.WriteFile(certFile, []byte("not-a-cert"), 0o600))
	require.NoError(t, os.WriteFile(keyFile, []byte("not-a-key"), 0o600))

	cmd := newStatusCmd()
	cmd.SetArgs([]string{
		"--address", "127.0.0.1:63002",
		"--tls-cert-file", certFile,
		"--tls-key-file", keyFile,
	})

	err := cmd.Execute()
	require.Error(t, err)
}

func TestNewPeersCmd_MTLSBranch(t *testing.T) {
	bundle, err := generateCATLS()
	require.NoError(t, err)

	peersResp := peersResponse{
		Shards: []shardPeers{
			{
				ShardID:  1,
				LeaderID: 1,
				Peers: []peerInfo{
					{ReplicaID: 1, Address: "10.0.0.1:63001", IsLeader: true},
				},
			},
		},
	}

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(peersResp)
	}))
	srv.TLS = bundle.TLSConfig.Clone()
	srv.TLS.ClientAuth = tls.NoClientCert
	srv.StartTLS()
	defer srv.Close()

	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.pem")
	certFile := filepath.Join(dir, "client-cert.pem")
	keyFile := filepath.Join(dir, "client-key.pem")

	srvCAPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	require.NoError(t, os.WriteFile(caFile, srvCAPEM, 0o600))
	require.NoError(t, os.WriteFile(certFile, bundle.CertPEM, 0o600))
	require.NoError(t, os.WriteFile(keyFile, bundle.KeyPEM, 0o600))

	addr := strings.TrimPrefix(srv.URL, "https://")

	cmd := newPeersCmd()
	buf := &bytes.Buffer{}
	cmd.SetOut(buf)
	cmd.SetArgs([]string{
		"--address", addr,
		"--tls-ca-file", caFile,
		"--tls-cert-file", certFile,
		"--tls-key-file", keyFile,
	})

	require.NoError(t, cmd.Execute())
	assert.Contains(t, buf.String(), "Shard 1")
}

func TestNewPeersCmd_MTLSInvalidCert(t *testing.T) {
	dir := t.TempDir()
	certFile := filepath.Join(dir, "bad-cert.pem")
	keyFile := filepath.Join(dir, "bad-key.pem")
	require.NoError(t, os.WriteFile(certFile, []byte("not-a-cert"), 0o600))
	require.NoError(t, os.WriteFile(keyFile, []byte("not-a-key"), 0o600))

	cmd := newPeersCmd()
	cmd.SetArgs([]string{
		"--address", "127.0.0.1:63002",
		"--tls-cert-file", certFile,
		"--tls-key-file", keyFile,
	})

	err := cmd.Execute()
	require.Error(t, err)
}
