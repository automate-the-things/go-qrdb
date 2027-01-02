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

package main

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// writeTLSFixtures generates a CA and node certificate, writes them to
// the given directory using standard file names, and returns the bundle.
func writeTLSFixtures(t *testing.T, dir string) *TLSBundle {
	t.Helper()

	bundle, err := generateCATLS()
	if err != nil {
		t.Fatalf("generateCATLS: %v", err)
	}

	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "ca.pem"), bundle.CACertPEM, 0o600); err != nil {
		t.Fatalf("WriteFile ca.pem: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "ca-key.pem"), bundle.CAKeyPEM, 0o600); err != nil {
		t.Fatalf("WriteFile ca-key.pem: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "node-cert.pem"), bundle.CertPEM, 0o600); err != nil {
		t.Fatalf("WriteFile node-cert.pem: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "node-key.pem"), bundle.KeyPEM, 0o600); err != nil {
		t.Fatalf("WriteFile node-key.pem: %v", err)
	}
	// Cluster CA material with no enrollment role beside it is the state
	// go-qrdb#264 refuses to boot on, so a fixture that stopped here would not
	// be a cached data directory -- it would be that defect, and every test
	// using it would be asserting against a daemon that no longer starts.
	// single-node because these fixtures assert the cached path starts no
	// enrollment listener.
	if err := os.WriteFile(filepath.Join(dir, clusterenroll.RoleFile),
		[]byte(clusterenroll.RoleSingleNode), 0o600); err != nil {
		t.Fatalf("WriteFile %s: %v", clusterenroll.RoleFile, err)
	}

	return bundle
}

// ---------------------------------------------------------------------------
// resolveTLS tests
// ---------------------------------------------------------------------------

func TestResolveTLS_ExplicitFiles(t *testing.T) {
	dir := t.TempDir()
	bundle := writeTLSFixtures(t, dir)

	f := &startFlags{Config: qrdbconfig.Config{
		Raft:      qrdbconfig.RaftConfig{DataDir: t.TempDir()},
		Discovery: qrdbconfig.DiscoveryConfig{Method: "static"},
		TLS: qrdbconfig.TLSConfig{
			CAFile:   filepath.Join(dir, "ca.pem"),
			CertFile: filepath.Join(dir, "node-cert.pem"),
			KeyFile:  filepath.Join(dir, "node-key.pem"),
		},
		Server: qrdbconfig.ServerConfig{Host: testBindHost},
		Auth:   qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	got, servers, err := resolveTLS(f, testLogger())
	if err != nil {
		t.Fatalf("resolveTLS: %v", err)
	}
	if servers != nil {
		t.Fatal("expected nil bootstrapServers for explicit file path")
	}
	if got == nil {
		t.Fatal("expected non-nil TLSBundle")
	}
	if got.TLSConfig == nil {
		t.Fatal("expected non-nil TLSConfig")
	}
	if len(got.CACertPEM) == 0 {
		t.Fatal("expected non-empty CACertPEM")
	}
	// CACertPEM should match the fixture.
	if string(got.CACertPEM) != string(bundle.CACertPEM) {
		t.Error("CACertPEM does not match fixture")
	}
	if !got.ExplicitTLS {
		t.Error("ExplicitTLS = false, want true for the --tls-ca-file/--tls-cert-file/--tls-key-file path: " +
			"CACertPEM here is the operator's own trust anchor, not qrdb's cluster CA key material")
	}
}

func TestResolveTLS_ExplicitFiles_MissingFile(t *testing.T) {
	f := &startFlags{Config: qrdbconfig.Config{
		Raft:      qrdbconfig.RaftConfig{DataDir: t.TempDir()},
		Discovery: qrdbconfig.DiscoveryConfig{Method: "static"},
		TLS: qrdbconfig.TLSConfig{
			CAFile:   "/nonexistent/ca.pem",
			CertFile: "/nonexistent/cert.pem",
			KeyFile:  "/nonexistent/key.pem",
		},
		Server: qrdbconfig.ServerConfig{Host: testBindHost},
		Auth:   qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	_, _, err := resolveTLS(f, testLogger())
	if err == nil {
		t.Fatal("expected error for missing TLS files")
	}
	if _, ok := err.(*TLSLoadError); !ok {
		t.Fatalf("expected *TLSLoadError, got %T: %v", err, err)
	}
}

func TestResolveTLS_ExistingCerts(t *testing.T) {
	dir := t.TempDir()
	writeTLSFixtures(t, dir)

	f := &startFlags{Config: qrdbconfig.Config{
		Raft: qrdbconfig.RaftConfig{
			DataDir: dir,
			Peers:   "1=127.0.0.1:63001,2=127.0.0.2:63001",
		},
		Discovery: qrdbconfig.DiscoveryConfig{Method: "static"},
		Server:    qrdbconfig.ServerConfig{Host: testBindHost},
		Auth:      qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	got, servers, err := resolveTLS(f, testLogger())
	if err != nil {
		t.Fatalf("resolveTLS: %v", err)
	}
	if servers != nil {
		t.Fatal("expected nil bootstrapServers for existing cert path")
	}
	if got == nil {
		t.Fatal("expected non-nil TLSBundle")
	}
	if got.TLSConfig == nil {
		t.Fatal("expected non-nil TLSConfig")
	}
	if len(got.CAKeyPEM) == 0 {
		t.Fatal("expected CA key to be loaded from ca-key.pem")
	}
	if got.ExplicitTLS {
		t.Error("ExplicitTLS = true, want false for the cached data-dir path: this is this node's own " +
			"self-issued material, which must still be offered to the cluster CA provider")
	}
}

func TestResolveTLS_SingleNode(t *testing.T) {
	dir := t.TempDir()

	f := &startFlags{Config: qrdbconfig.Config{
		Raft: qrdbconfig.RaftConfig{
			DataDir: dir,
			Peers:   "1=127.0.0.1:63001",
		},
		Discovery: qrdbconfig.DiscoveryConfig{Method: "static"},
		Server:    qrdbconfig.ServerConfig{Host: testBindHost},
		Auth:      qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	got, servers, err := resolveTLS(f, testLogger())
	if err != nil {
		t.Fatalf("resolveTLS: %v", err)
	}
	if servers != nil {
		t.Fatal("expected nil bootstrapServers for single-node path")
	}
	if got == nil {
		t.Fatal("expected non-nil TLSBundle")
	}
	if len(got.CACertPEM) == 0 {
		t.Fatal("expected non-empty CACertPEM")
	}
	if len(got.CAKeyPEM) == 0 {
		t.Fatal("expected non-empty CAKeyPEM")
	}

	// Verify files were persisted.
	if !fileExists(filepath.Join(dir, "ca.pem")) {
		t.Error("expected ca.pem to be persisted")
	}
	if !fileExists(filepath.Join(dir, "node-cert.pem")) {
		t.Error("expected node-cert.pem to be persisted")
	}
	if !fileExists(filepath.Join(dir, "node-key.pem")) {
		t.Error("expected node-key.pem to be persisted")
	}
	if !fileExists(filepath.Join(dir, "ca-key.pem")) {
		t.Error("expected ca-key.pem to be persisted")
	}
}

func TestResolveTLS_FirstNode(t *testing.T) {
	dir := t.TempDir()

	f := &startFlags{Config: qrdbconfig.Config{
		Raft: qrdbconfig.RaftConfig{
			DataDir: dir,
			Peers:   "1=127.0.0.1:63001,2=127.0.0.2:63001",
		},
		Discovery: qrdbconfig.DiscoveryConfig{Method: "static"},
		Server: qrdbconfig.ServerConfig{
			// The Noise listener has no default bind host of its own: it
			// follows --server-host, which cobra always populates in production but
			// a hand-built startFlags does not.
			Host: testBindHost,
		},
		Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}
	// Path 5 opens the enrollment listener, so this test owns a port rather
	// than taking the fixed default 63006 every concurrent copy wants
	// (go-qrdb#313). See reserveNoisePort in enrollment_resume_test.go.
	reserveNoisePort(t, f)

	got, servers, err := resolveTLS(f, testLogger())
	if err != nil {
		t.Fatalf("resolveTLS: %v", err)
	}
	if got == nil {
		t.Fatal("expected non-nil TLSBundle")
	}
	if servers == nil {
		t.Fatal("expected non-nil bootstrapServers for first-node path")
	}
	defer servers.Stop()

	if !noiseServed() {
		// FIPS 140-3: the node advertises the approved methods only. It is a
		// first node either way, which is what registers /v1/ca/bootstrap.
		if servers.NoiseEnabled() {
			t.Fatal("NoiseEnabled() = true, want false when the method is unavailable")
		}
		if fileExists(filepath.Join(dir, noiseKeyFile)) {
			t.Errorf("%s must not be persisted when the Noise method is unavailable", noiseKeyFile)
		}
		if !fileExists(filepath.Join(dir, "ca.pem")) {
			t.Error("expected ca.pem to be persisted")
		}
		return
	}

	if servers.Addr() == "" {
		t.Fatal("expected Noise server to be running")
	}
	if len(servers.NoisePublicKey()) == 0 {
		t.Fatal("expected Noise key to be populated")
	}
	if servers.Addr() == "" {
		t.Fatal("expected Noise server to have a listener address")
	}

	// Verify the noise key was persisted.
	keyPath := filepath.Join(dir, noiseKeyFile)
	if !fileExists(keyPath) {
		t.Error("expected noise-key.hex to be persisted")
	}

	// Verify cert files were persisted.
	if !fileExists(filepath.Join(dir, "ca.pem")) {
		t.Error("expected ca.pem to be persisted")
	}
}

// TestServesAnchor covers both remaining gates: a BYO-TLS node and a bundle
// with no certificate at all must be refused, so only a legitimate holder
// of qrdb's self-managed cluster CA is told to serve it as a trust anchor.
// A single-real-peer deployment is deliberately NOT refused -- see
// servesAnchor's doc comment for why excluding it would make a
// self-issued-CA cluster permanently unable to grow past its founder.
func TestServesAnchor(t *testing.T) {
	tests := []struct {
		name   string
		bundle *TLSBundle
		want   bool
	}{
		{"nil bundle", nil, false},
		{"explicit TLS", &TLSBundle{CACertPEM: []byte("x"), ExplicitTLS: true}, false},
		{"no certificate", &TLSBundle{}, false},
		{"legitimate cluster-CA member", &TLSBundle{CACertPEM: []byte("x")}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := servesAnchor(tt.bundle); got != tt.want {
				t.Errorf("servesAnchor() = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestStartMemberAnchorAdvertiser_ServesAnchorRoundTrip proves a member that
// did NOT generate the cluster CA -- resolveTLS returned no bootstrapServers
// for it -- can still serve the identical certificate it has cached locally
// as a Noise anchor bundle, exactly as the first node's own listener does.
// This is the mechanism that closes the cluster-CA anchor single point of
// failure: once the generating node is gone for good, every other admitted
// member already has this listener.
func TestStartMemberAnchorAdvertiser_ServesAnchorRoundTrip(t *testing.T) {
	dir := t.TempDir()
	bundle, err := generateCATLS()
	if err != nil {
		t.Fatalf("generateCATLS: %v", err)
	}

	f := &startFlags{Config: qrdbconfig.Config{Raft: qrdbconfig.RaftConfig{DataDir: dir}, Server: qrdbconfig.ServerConfig{Host: testBindHost}, Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)}}}
	reserveNoisePort(t, f)

	adv, err := startMemberAnchorAdvertiser(f, bundle.CACertPEM, testLogger())
	if err != nil {
		t.Fatalf("startMemberAnchorAdvertiser: %v", err)
	}
	defer adv.Stop()

	if !noiseServed() {
		// FIPS 140-3: the node still advertises, over the approved methods
		// only -- no Noise listener, no persisted key.
		if adv.NoiseEnabled() {
			t.Fatal("NoiseEnabled() = true, want false when the method is unavailable")
		}
		return
	}
	if adv.Addr() == "" {
		t.Fatal("expected the Noise server to be running")
	}
	if len(adv.NoisePublicKey()) == 0 {
		t.Fatal("expected a Noise public key to be populated")
	}
	if !fileExists(filepath.Join(dir, noiseKeyFile)) {
		t.Error("expected noise-key.hex to be persisted")
	}
}

// TestStartMemberAnchorAdvertiser_RejectsKeyBearingBundle pins that this
// path enforces the same cert-only invariant the first node's own listener
// does: a bundle that (erroneously) carries the CA private key must never
// be advertised.
func TestStartMemberAnchorAdvertiser_RejectsKeyBearingBundle(t *testing.T) {
	dir := t.TempDir()
	bundle, err := generateCATLS()
	if err != nil {
		t.Fatalf("generateCATLS: %v", err)
	}

	f := &startFlags{Config: qrdbconfig.Config{Raft: qrdbconfig.RaftConfig{DataDir: dir}, Server: qrdbconfig.ServerConfig{Host: testBindHost}, Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)}}}
	reserveNoisePort(t, f)

	keyBearing := append(append([]byte{}, bundle.CACertPEM...), bundle.CAKeyPEM...)
	if _, err := startMemberAnchorAdvertiser(f, keyBearing, testLogger()); err == nil {
		t.Fatal("expected startMemberAnchorAdvertiser to refuse a bundle carrying the CA private key")
	}
}

// ---------------------------------------------------------------------------
// hasBootstrapFlags tests
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// bootstrapServers.Stop tests
// ---------------------------------------------------------------------------

func TestBootstrapServers_Stop_Nil(t *testing.T) {
	// Verify that Stop on a nil receiver does not panic.
	var bs *bootstrapServers
	bs.Stop()
}

func TestBootstrapServers_Stop_NilServer(t *testing.T) {
	// Verify that Stop with nil internal servers does not panic.
	bs := &bootstrapServers{}
	bs.Stop()
}

// ---------------------------------------------------------------------------
// startBootstrapServers tests
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// logBootstrapInfo tests
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// bootstrapTLS: joining is refused before any dial or write
// ---------------------------------------------------------------------------

// TestResolveTLS_EveryJoinMethodIsRefusedBeforeAnyDialOrWrite: the cluster CA
// private key is no longer distributed, so no bootstrap method can enroll a
// node in this release. Each configured method -- and a mix of them -- is
// refused with *EnrollmentUnavailableError, not a fetch error (the refusal
// precedes the dial; every endpoint here is dead), and the data directory is
// left empty.
func TestResolveTLS_EveryJoinMethodIsRefusedBeforeAnyDialOrWrite(t *testing.T) {
	dead := net.JoinHostPort(testBindHost, strconv.Itoa(deadTCPPort(t)))
	for name, set := range map[string]func(f *startFlags){
		"noise": func(f *startFlags) {
			f.Bootstrap.NoiseKey = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
			f.Bootstrap.NoiseAddr = dead
		},
		"spki": func(f *startFlags) {
			f.Bootstrap.SPKIPin = "sha256//AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
			f.Bootstrap.Addr = dead
		},
		"dane": func(f *startFlags) {
			f.Bootstrap.DANEDNS = dead
			f.Bootstrap.Addr = dead
		},
		"direct": func(f *startFlags) {
			f.Bootstrap.DirectURL = "https://" + dead + "/v1/ca/bootstrap"
		},
		"several": func(f *startFlags) {
			f.Bootstrap.SPKIPin = "sha256//AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
			f.Bootstrap.Addr = dead
			f.Bootstrap.DirectURL = "https://" + dead + "/v1/ca/bootstrap"
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			f := &startFlags{Config: qrdbconfig.Config{Raft: qrdbconfig.RaftConfig{DataDir: dir}, Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)}}}
			set(f)
			bundle, servers, err := resolveTLS(f, testLogger())
			if bundle != nil || servers != nil {
				t.Fatal("a refused join must return no TLS material and start no bootstrap servers")
			}
			var want *EnrollmentUnavailableError
			if !errors.As(err, &want) {
				t.Fatalf("error = %v (%T), want *EnrollmentUnavailableError", err, err)
			}
			if _, ok := err.(*BootstrapFetchError); ok {
				t.Fatal("the refusal must come before any bootstrap fetch")
			}
			entries, rerr := os.ReadDir(dir)
			if rerr != nil {
				t.Fatalf("ReadDir: %v", rerr)
			}
			if len(entries) != 0 {
				t.Fatalf("a refused join wrote %d entries into the data directory", len(entries))
			}
		})
	}
}

// ---------------------------------------------------------------------------
// resolveTLS error path tests (Phase 2)
// ---------------------------------------------------------------------------

func TestResolveTLS_Path2_LoadError(t *testing.T) {
	// Path 2 triggers when all three files exist in dataDir but one is
	// invalid. Write a valid ca.pem and node-key.pem but an invalid
	// node-cert.pem so that loadTLSFromFiles fails.
	dir := t.TempDir()

	bundle, err := generateCATLS()
	if err != nil {
		t.Fatalf("generateCATLS: %v", err)
	}

	// Write valid CA and key.
	if err := os.WriteFile(filepath.Join(dir, "ca.pem"), bundle.CACertPEM, 0o600); err != nil {
		t.Fatalf("WriteFile ca.pem: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "node-key.pem"), bundle.KeyPEM, 0o600); err != nil {
		t.Fatalf("WriteFile node-key.pem: %v", err)
	}

	// Write invalid node-cert.pem (not valid PEM, causes X509KeyPair to fail).
	if err := os.WriteFile(filepath.Join(dir, "node-cert.pem"), []byte("not-a-valid-certificate"), 0o600); err != nil {
		t.Fatalf("WriteFile node-cert.pem: %v", err)
	}

	f := &startFlags{Config: qrdbconfig.Config{
		Raft: qrdbconfig.RaftConfig{
			DataDir: dir,
			Peers:   "1=127.0.0.1:63001,2=127.0.0.2:63001",
		},
		Discovery: qrdbconfig.DiscoveryConfig{Method: "static"},
		Server:    qrdbconfig.ServerConfig{Host: testBindHost},
		Auth:      qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	_, _, err = resolveTLS(f, testLogger())
	if err == nil {
		t.Fatal("expected error for invalid node-cert.pem")
	}
	if _, ok := err.(*TLSLoadError); !ok {
		t.Fatalf("expected *TLSLoadError, got %T: %v", err, err)
	}
}

func TestResolveTLS_Path3_PersistError(t *testing.T) {
	// Single-node: the CA is generated but persisting it fails because
	// dataDir is a regular file, not a directory.
	tmpDir := t.TempDir()
	badDataDir := filepath.Join(tmpDir, "blockfile")
	if err := os.WriteFile(badDataDir, []byte("block"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	f := &startFlags{Config: qrdbconfig.Config{
		Raft: qrdbconfig.RaftConfig{
			DataDir: badDataDir,
			Peers:   "1=127.0.0.1:63001",
		},
		Discovery: qrdbconfig.DiscoveryConfig{Method: "static"},
		Server:    qrdbconfig.ServerConfig{Host: testBindHost},
		Auth:      qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	_, _, err := resolveTLS(f, testLogger())
	if err == nil {
		t.Fatal("expected error when dataDir is a file")
	}
	if _, ok := err.(*BootstrapWriteError); !ok {
		t.Fatalf("expected *BootstrapWriteError, got %T: %v", err, err)
	}
}

func TestResolveTLS_Path4_JoiningNode(t *testing.T) {
	// Path 4: bootstrap flags select the join, which this release refuses:
	// the cluster CA private key is no longer distributed. It must not fall
	// through to path 5 and generate a CA of its own.
	dir := t.TempDir()
	f := &startFlags{Config: qrdbconfig.Config{
		Raft: qrdbconfig.RaftConfig{
			DataDir: dir,
			Peers:   "1=127.0.0.1:63001,2=127.0.0.2:63001",
		},
		Discovery: qrdbconfig.DiscoveryConfig{Method: "static"},
		Bootstrap: qrdbconfig.BootstrapConfig{DirectURL: "https://" + net.JoinHostPort(testBindHost, strconv.Itoa(deadTCPPort(t))) + "/v1/ca/bootstrap"},
		Server:    qrdbconfig.ServerConfig{Host: testBindHost},
		Auth:      qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}
	bundle, adv, err := resolveTLS(f, testLogger())
	if bundle != nil || adv != nil {
		adv.Stop()
		t.Fatal("a refused join must yield no material and no advertiser")
	}
	var want *EnrollmentUnavailableError
	if !errors.As(err, &want) {
		t.Fatalf("error = %v (%T), want *EnrollmentUnavailableError", err, err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "ca-key.pem")); statErr == nil {
		t.Fatal("a refused join generated a local CA")
	}
}

func TestResolveTLS_Path5_PersistError(t *testing.T) {
	// Path 5: multi-node, no bootstrap flags, no cached certs.
	// The persist fails because dataDir is a regular file.
	tmpDir := t.TempDir()
	badDataDir := filepath.Join(tmpDir, "blockfile")
	if err := os.WriteFile(badDataDir, []byte("block"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	f := &startFlags{Config: qrdbconfig.Config{
		Raft: qrdbconfig.RaftConfig{
			DataDir: badDataDir,
			Peers:   "1=127.0.0.1:63001,2=127.0.0.2:63001",
		},
		Discovery: qrdbconfig.DiscoveryConfig{Method: "static"},
		Server:    qrdbconfig.ServerConfig{Host: testBindHost},
		Auth:      qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	_, _, err := resolveTLS(f, testLogger())
	if err == nil {
		t.Fatal("expected error when dataDir is a file")
	}
	if _, ok := err.(*BootstrapWriteError); !ok {
		t.Fatalf("expected *BootstrapWriteError, got %T: %v", err, err)
	}
}

func TestResolveTLS_Path5_BootstrapServerStartError(t *testing.T) {
	// Path 5: multi-node, no bootstrap flags, no cached certs.
	// The CA is generated and persisted, but
	// startBootstrapServers fails because noise-key.hex contains
	// invalid data.
	dir := t.TempDir()

	// Write an invalid noise key file so that startBootstrapServers
	// will attempt to load it and fail.
	keyPath := filepath.Join(dir, noiseKeyFile)
	if err := os.WriteFile(keyPath, []byte("not-valid-hex!!!"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	f := &startFlags{Config: qrdbconfig.Config{
		Raft: qrdbconfig.RaftConfig{
			DataDir: dir,
			Peers:   "1=127.0.0.1:63001,2=127.0.0.2:63001",
		},
		Discovery: qrdbconfig.DiscoveryConfig{Method: "static"},
		Server:    qrdbconfig.ServerConfig{Host: testBindHost},
		Auth:      qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}
	// Fails on the planted key before the listener opens; reserved anyway,
	// for the reason given in TestStartBootstrapServers_InvalidExistingKey.
	reserveNoisePort(t, f)

	if !noiseServed() {
		// The planted key is never read, so path 5 completes: the node comes
		// up advertising the approved methods. A regression that started
		// reading the key file in FIPS mode would fail here.
		_, servers, err := resolveTLS(f, testLogger())
		if err != nil {
			t.Fatalf("resolveTLS must not read the Noise key file when the method is unavailable: %v", err)
		}
		if servers == nil {
			t.Fatal("expected an advertiser for the first-node path")
		}
		defer servers.Stop()
		if servers.NoiseEnabled() {
			t.Fatal("NoiseEnabled() = true, want false when the method is unavailable")
		}
		return
	}

	_, _, err := resolveTLS(f, testLogger())
	if err == nil {
		t.Fatal("expected error for invalid noise key file")
	}
	if _, ok := err.(*BootstrapServerError); !ok {
		t.Fatalf("expected *BootstrapServerError, got %T: %v", err, err)
	}
}
