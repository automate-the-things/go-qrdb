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
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterca"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/memberidentity"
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

	f := &startFlags{
		dataDir:         t.TempDir(),
		discoveryMethod: "static",
		tlsCAFile:       filepath.Join(dir, "ca.pem"),
		tlsCertFile:     filepath.Join(dir, "node-cert.pem"),
		tlsKeyFile:      filepath.Join(dir, "node-key.pem"),
		host:            testBindHost,
	}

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
	f := &startFlags{
		dataDir:         t.TempDir(),
		discoveryMethod: "static",
		tlsCAFile:       "/nonexistent/ca.pem",
		tlsCertFile:     "/nonexistent/cert.pem",
		tlsKeyFile:      "/nonexistent/key.pem",
		host:            testBindHost,
	}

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

	f := &startFlags{
		dataDir:         dir,
		discoveryMethod: "static",
		peers:           []string{"1=127.0.0.1:63001", "2=127.0.0.2:63001"},
		host:            testBindHost,
	}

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

	f := &startFlags{
		dataDir:         dir,
		discoveryMethod: "static",
		peers:           []string{"1=127.0.0.1:63001"},
		host:            testBindHost,
	}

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

// TestResolveTLS_JoinerWithOnePeerEnrolls: a node started with --join enrolls
// even when its peer list names one entry. With complete bootstrap flags it gets
// its certificate and the founder's identity from the founder, and its Raft host
// serves what was written there. It makes no CA of its own, neither when its
// bootstrap flags are incomplete nor when it has none.
func TestResolveTLS_JoinerWithOnePeerEnrolls(t *testing.T) {
	joiner := func(t *testing.T) *startFlags {
		return &startFlags{
			dataDir:         t.TempDir(),
			discoveryMethod: "static",
			peers:           []string{"2=127.0.0.1:63001"},
			join:            true,
			host:            testBindHost,
		}
	}
	requireNoMaterial := func(t *testing.T, dir string) {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("ReadDir: %v", err)
		}
		if len(entries) != 0 {
			t.Fatalf("the joiner wrote %d files into its data directory, want none", len(entries))
		}
	}

	t.Run("incomplete bootstrap flags", func(t *testing.T) {
		f := joiner(t)
		f.bootstrapDirectURL = "https://127.0.0.1:1/v1/ca/bootstrap"
		_, _, err := resolveTLS(f, testLogger())
		var refused *clusterenroll.EnrollmentUnavailableError
		if !errors.As(err, &refused) {
			t.Fatalf("resolveTLS error = %v, want *clusterenroll.EnrollmentUnavailableError", err)
		}
		requireNoMaterial(t, f.dataDir)
	})

	t.Run("no bootstrap flags", func(t *testing.T) {
		f := joiner(t)
		_, _, err := resolveTLS(f, testLogger())
		var refused *joinerWithoutCertificateError
		if !errors.As(err, &refused) {
			t.Fatalf("resolveTLS error = %v, want *joinerWithoutCertificateError", err)
		}
		if !strings.Contains(refused.Error(), f.dataDir) {
			t.Errorf("error %q does not name the data directory", refused.Error())
		}
		requireNoMaterial(t, f.dataDir)
	})

	t.Run("complete bootstrap flags", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		founderFlags := singleNodeIdentityFlags(t, nil)
		founderFlags.clusterJoinEnabled = true
		founderTLS, _, err := resolveTLS(founderFlags, testLogger())
		require.NoError(t, err)
		founder, err := initializeNode(ctx, founderFlags, founderTLS, nil, audit.FailClosed)
		require.NoError(t, err)
		t.Cleanup(func() { _ = founder.Close() })
		proposeUntilCommitted(ctx, t, founder, "written", "on the founder")

		provider := clusterca.NewProvider(kvstoretest.NewGuardedMemoryStore(), clusterJoinFlagsTestBarrier{})
		require.NoError(t, provider.AdoptIfAbsent(ctx, founderTLS.CAKeyPEM, founderTLS.CACertPEM))
		store := kvstore.NewMemoryKVStore()
		pin, url := serveClusterJoinFlagsTestMember(t, provider, store, founderMembers{host: founder})

		f := multiNodeIdentityFlags(t, nil)
		f.replicaID = 2
		f.peers = []string{"2=" + f.raftAddress}
		f.join = true
		f.clusterTrustDomain = clusterJoinFlagsTestTrustDomain
		f.bootstrapSPKIPin = pin
		f.bootstrapAddr = strings.TrimPrefix(url, "https://")
		f.bootstrapJoinHTTPURL = url
		token, _, err := clusterenroll.MintJoinToken(ctx, store, f.clusterTrustDomain, f.raftAddress, time.Hour)
		require.NoError(t, err)
		f.bootstrapJoinTokenFile = filepath.Join(t.TempDir(), "join-token")
		require.NoError(t, os.WriteFile(f.bootstrapJoinTokenFile, []byte(token), 0o600))

		enrolled, servers, err := resolveTLS(f, testLogger())
		require.NoError(t, err)
		require.Nil(t, servers)
		require.Empty(t, enrolled.CAKeyPEM)
		require.Equal(t, founderTLS.CACertPEM, enrolled.CACertPEM)
		identity, err := cluster.MemberIdentityFromPEM(enrolled.CertPEM)
		require.NoError(t, err)
		identities, err := resolveMemberIdentities(f, enrolled)
		require.NoError(t, err)
		require.Equal(t, map[uint64]string{1: founder.NodeIdentity(), 2: identity}, identities)

		require.NoError(t, founder.SyncRequestAddNodeWithIdentity(ctx, 1, 2, f.raftAddress, identity, 0))
		host, err := initializeNode(ctx, f, enrolled, nil, audit.FailClosed)
		require.NoError(t, err)
		t.Cleanup(func() { _ = host.Close() })
		require.Equal(t, identity, host.NodeIdentity())
		require.Eventually(t, func() bool {
			attempt, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			value, err := host.SyncRead(attempt, 1, []byte("written"))
			got, ok := value.([]byte)
			return err == nil && ok && string(got) == "on the founder"
		}, time.Minute, 100*time.Millisecond, "the joiner never read the founder's write")
	})
}

// founderMembers tells a joiner the members the system shard of host has
// committed, as the advertiser of a member that signs joins does.
type founderMembers struct{ host *quicraft.Host }

func (founderMembers) AdvertiseJoiner(context.Context, uint64, string, []string, string) error {
	return nil
}

func (m founderMembers) SystemMembers(ctx context.Context) (*memberidentity.Membership, error) {
	members, err := m.host.SyncGetShardMembership(ctx, 1)
	if err != nil {
		return nil, err
	}
	return cluster.MembersOf(members), nil
}

func TestResolveTLS_FirstNode(t *testing.T) {
	dir := t.TempDir()

	f := &startFlags{
		dataDir:         dir,
		discoveryMethod: "static",
		peers:           []string{"1=127.0.0.1:63001", "2=127.0.0.2:63001"},
		// The Noise listener has no default bind host of its own: it
		// follows --host, which cobra always populates in production but
		// a hand-built startFlags does not.
		host: testBindHost,
	}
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

	f := &startFlags{dataDir: dir, host: testBindHost}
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

	f := &startFlags{dataDir: dir, host: testBindHost}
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
			f.bootstrapNoiseKey = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
			f.bootstrapNoiseAddr = dead
		},
		"spki": func(f *startFlags) {
			f.bootstrapSPKIPin = "sha256//AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
			f.bootstrapAddr = dead
		},
		"dane": func(f *startFlags) {
			f.bootstrapDANEDNS = dead
			f.bootstrapAddr = dead
		},
		"direct": func(f *startFlags) {
			f.bootstrapDirectURL = "https://" + dead + "/v1/ca/bootstrap"
		},
		"several": func(f *startFlags) {
			f.bootstrapSPKIPin = "sha256//AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
			f.bootstrapAddr = dead
			f.bootstrapDirectURL = "https://" + dead + "/v1/ca/bootstrap"
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			f := &startFlags{dataDir: dir}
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

	f := &startFlags{
		dataDir:         dir,
		discoveryMethod: "static",
		peers:           []string{"1=127.0.0.1:63001", "2=127.0.0.2:63001"},
		host:            testBindHost,
	}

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

	f := &startFlags{
		dataDir:         badDataDir,
		discoveryMethod: "static",
		peers:           []string{"1=127.0.0.1:63001"},
		host:            testBindHost,
	}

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
	f := &startFlags{
		dataDir:            dir,
		discoveryMethod:    "static",
		peers:              []string{"1=127.0.0.1:63001", "2=127.0.0.2:63001"},
		bootstrapDirectURL: "https://" + net.JoinHostPort(testBindHost, strconv.Itoa(deadTCPPort(t))) + "/v1/ca/bootstrap",
		host:               testBindHost,
	}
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

	f := &startFlags{
		dataDir:         badDataDir,
		discoveryMethod: "static",
		peers:           []string{"1=127.0.0.1:63001", "2=127.0.0.2:63001"},
		host:            testBindHost,
	}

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

	f := &startFlags{
		dataDir:         dir,
		discoveryMethod: "static",
		peers:           []string{"1=127.0.0.1:63001", "2=127.0.0.2:63001"},
		host:            testBindHost,
	}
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
