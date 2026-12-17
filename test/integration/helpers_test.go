// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	neturl "net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const (
	// testOrganization is the X.509 Organization on every certificate this
	// suite mints, so a stray certificate is attributable to these tests.
	testOrganization = "go-quicraft-test"

	// adminUser and adminTenant are the CN/OU the qrdb mTLS authenticator maps
	// to the identity firstboot.Initialize provisions: the admin user in the
	// reserved system tenant, which the system-tenant rule lifts to
	// platform-wide authority.
	adminUser   = "admin"
	adminTenant = "system"
)

// testCA is this suite's fatal-on-error face for the shared qrdbd harness
// CA. The certificate authority itself, and every certificate it mints, come
// from sdk/go/testutil/qrdbdharness so the GORM
// conformance suites mint identical material; only the *testing.T ergonomics
// are local.
type testCA struct {
	*qrdbdharness.CA

	// adminOnce guards the ONE bootstrap admin client certificate this CA's
	// callers share (go-qrdb#548): mtlsHTTPClient's cached client,
	// generateAdminClientCert's returned file paths, and
	// initAndUnsealBarrier's ceremony admin_cert_pem BYOC input all resolve
	// to this same mint via adminIdentity. Minting two independent
	// "CN=admin, OU=system" certificates -- interchangeable back when
	// auth.mtls_binding_policy's default was "enrolled" -- stopped working
	// the moment the default became "required": only the certificate the
	// ceremony actually binds authenticates, so every caller in this
	// package needs the SAME one.
	adminOnce     sync.Once
	adminCert     tls.Certificate
	adminCertPath string
	adminKeyPath  string
	adminErr      error

	// clusterTrustDomain is the --cluster-trust-domain of the cluster whose
	// node certificates this CA minted, recorded by useClusterTrustDomain
	// during setup. issue names it in every tenant certificate's SPIFFE ID
	// SAN, because the daemon's authenticator refuses a client certificate
	// under any other domain (go-qrdb#777). Empty means the default domain.
	clusterTrustDomain string
}

// generateTestCA creates an ephemeral ECDSA P-256 CA certificate for
// integration tests. The CA cert is written to a temp file and the path
// is available as testCA.CertPath.
func generateTestCA(t *testing.T) *testCA {
	t.Helper()
	ca, err := qrdbdharness.NewCA(t.TempDir(),
		qrdbdharness.WithCAOrganization(testOrganization),
		qrdbdharness.WithCACommonName("test-ca"),
	)
	if err != nil {
		t.Fatalf("generateTestCA: %v", err)
	}
	return &testCA{CA: ca}
}

// issue mints a certificate into dir or fails the test.
func (ca *testCA) issue(t *testing.T, dir string, opts ...qrdbdharness.CertOption) *qrdbdharness.KeyPair {
	t.Helper()
	opts = append([]qrdbdharness.CertOption{
		qrdbdharness.WithCertOrganization(testOrganization),
		qrdbdharness.WithClusterTrustDomain(ca.clusterTrustDomain),
	}, opts...)
	kp, err := ca.Issue(dir, opts...)
	if err != nil {
		t.Fatalf("issue certificate: %v", err)
	}
	return kp
}

// useClusterTrustDomain records trustDomain as the domain of the cluster this
// CA mints for, so every tenant certificate issued afterwards names it. It is
// called wherever a node certificate gets its SPIFFE ID, the one point a
// suite hands the CA its cluster's domain. It fails the test when the CA
// already serves another domain or already minted the shared admin identity
// under the default, either of which would leave a client the daemon refuses.
func (ca *testCA) useClusterTrustDomain(t *testing.T, trustDomain string) {
	t.Helper()
	if ca.clusterTrustDomain == trustDomain {
		return
	}
	if ca.clusterTrustDomain != "" {
		t.Fatalf("test CA serves cluster trust domain %q, not %q", ca.clusterTrustDomain, trustDomain)
	}
	if ca.adminCertPath != "" && trustDomain != qrdbconfig.DefaultClusterTrustDomain {
		t.Fatalf("test CA minted its admin identity before learning cluster trust domain %q", trustDomain)
	}
	ca.clusterTrustDomain = trustDomain
}

// generateNodeCert creates a leaf certificate signed by this CA with
// SANs for all local hostnames and interface IPs. The cert and key
// are written to temp files and their paths are returned.
func (ca *testCA) generateNodeCert(t *testing.T) (certPath, keyPath string) {
	t.Helper()
	kp := ca.issue(t, t.TempDir(),
		qrdbdharness.WithSubject("test-node", ""),
		qrdbdharness.WithServerAuth(),
	)
	return kp.CertPath, kp.KeyPath
}

// adminIdentity mints, once per CA and cached thereafter, the bootstrap
// admin's bring-your-own client certificate (CN=admin, OU=system) and
// returns its parsed tls.Certificate plus the cert/key file paths it was
// written to. Every admin-identity consumer in this package --
// mtlsHTTPClient's cached client, generateAdminClientCert's returned paths,
// and initAndUnsealBarrier's ceremony admin_cert_pem BYOC input -- goes
// through this one mint (go-qrdb#548), so the certificate ceremony-initialize
// actually binds is the exact one every later request in the test presents.
// dataDir is used only the first time; later callers (with a different
// dataDir) still get the SAME already-minted identity.
func (ca *testCA) adminIdentity(t *testing.T, dataDir string) (cert tls.Certificate, certPath, keyPath string) {
	t.Helper()
	ca.adminOnce.Do(func() {
		kp := ca.issue(t, dataDir, qrdbdharness.WithSubject(adminUser, adminTenant))
		ca.adminCertPath, ca.adminKeyPath = kp.CertPath, kp.KeyPath
		ca.adminCert, ca.adminErr = kp.TLSCertificate()
	})
	if ca.adminErr != nil {
		t.Fatalf("adminIdentity: %v", ca.adminErr)
	}
	return ca.adminCert, ca.adminCertPath, ca.adminKeyPath
}

// generateAdminClientCert creates a FRESH client-only certificate signed by
// this CA with CN=admin and OU=system, distinct (different key, different
// serial) from every other certificate this method or adminIdentity ever
// returns. It does not authenticate as the bootstrap admin to any node
// under the default auth.mtls_binding_policy "required" -- no ceremony ever
// binds it -- so it is only for a caller that needs CN=admin-shaped
// certificate MATERIAL rather than a working identity: e.g. auth_cli_test.go
// feeds two of these to `auth factor add --cert`/`--cert` as distinct mTLS
// factor payloads for an unrelated user, where what matters is that the two
// calls return different keys, not that either one logs in as admin. A
// caller that needs to actually authenticate as the bootstrap admin wants
// boundAdminCert instead.
func (ca *testCA) generateAdminClientCert(t *testing.T, dataDir string) (certPath, keyPath string) {
	t.Helper()
	kp := ca.issue(t, dataDir, qrdbdharness.WithSubject(adminUser, adminTenant))
	return kp.CertPath, kp.KeyPath
}

// boundAdminCert returns the file paths of this CA's one shared bootstrap
// admin identity (see adminIdentity) -- the exact certificate
// ceremony-initialize binds (via initAndUnsealBarrier's admin_cert_pem BYOC
// input), usable to authenticate to a node once first boot completes.
// Unlike generateAdminClientCert, every call returns the SAME identity.
func (ca *testCA) boundAdminCert(t *testing.T, dataDir string) (certPath, keyPath string) {
	t.Helper()
	_, certPath, keyPath = ca.adminIdentity(t, dataDir)
	return certPath, keyPath
}

// noAuthConnArgs returns qrdb CLI connection flags reaching the node at
// adminPort with no client certificate presented -- the only combination
// that can reach the pre-host sealed-window listener (every transport's
// reachability probe counts the typed sealed refusal of its health call as
// "up and sealed"). It is also valid against a fully-booted node: an
// unauthenticated request to an endpoint that requires none (ceremony
// status/initialize) succeeds there too.
func noAuthConnArgs(caCertPath string, adminPort int) []string {
	return []string{
		"--server", fmt.Sprintf("https://127.0.0.1:%d", adminPort),
		"--transport", "rest",
		"--ca-file", caCertPath,
		"--timeout", "20s",
	}
}

// bootAdminIdentity runs `qrdb init` (the ceremony-initialize entry point,
// pkg/ceremony.CeremonyService.Initialize) against the node at adminPort,
// reachable with no client certificate because no admin account exists yet,
// and writes the bootstrap admin's resulting certificate and key to
// certPath/keyPath -- the credential cmd/qrdbd's own first boot binds to
// the admin account it creates, and the one every integration test now
// authenticates the "admin" identity with.
//
// This replaces the removed cmd/qrdbd/tls.go generateAdminClientCert: a
// per-node admin private key file the daemon wrote itself, independent of
// any ceremony or enrollment, which worked only because
// auth.mtls_binding_policy defaulted to "enrolled" (any certificate
// presenting as CN=admin, OU=system admitted). Under the new default
// "required" an admin credential must be the one the ceremony issued and
// first boot bound; this helper is the one place that credential comes
// from.
//
// "qrdb init" is the only system bootstrap (go-qrdb#548): this call brings
// the system barrier up itself -- strategy "none" needs nothing further,
// "passphrase" needs --passphrase, M-of-N ("shamir") leaves the barrier
// sealed through officer enrollment -- in the same request that runs the
// ceremony, so no separate barrier-init call precedes it. There is no race
// with first boot either way: first boot does not run until the raft host
// comes up in the background, and waits (bounded,
// firstboot.AdminBindingLookupTimeout) for the pending-admin-cert record
// this call writes, so it reaches the server comfortably before that wait
// would time out.
//
// csrPath/keyPath select the credential path: an empty csrPath runs the
// generate path (the server mints and returns the key pair; this is a
// test-only use of a path cmd/qrdb's own --help flags it as non-production)
// and keyPath receives the returned key. A non-empty csrPath instead runs
// the CSR-sign path: keyPath must already hold the CSR's own private key
// (generated by the caller, e.g. via generateAdminCSR), which this function
// leaves untouched -- the server never sees it.
//
// extraArgs are appended after --so-pin-file/--user-pin-file/(--admin-csr), for a
// caller that also needs --barrier-strategy, --passphrase, --shares,
// --threshold or --officers. It returns the raw JSON output so a caller
// that asserts on more of the response than the admin credential (State,
// SPKIPin, ShareCount, ...) can decode it into its own richer struct.
func bootAdminIdentity(t *testing.T, cli, caCertPath string, adminPort int, soPin, userPin, certPath, keyPath, csrPath string, extraArgs ...string) string {
	t.Helper()
	return bootAdminIdentityVia(t, cli, noAuthConnArgs(caCertPath, adminPort), soPin, userPin, certPath, keyPath, csrPath, extraArgs...)
}

// bootAdminIdentityVia is bootAdminIdentity over the caller's own connection
// flags: connArgs selects the transport and server, presenting no client
// certificate -- none exists yet -- so a per-protocol test bootstraps its
// node over the transport it is testing.
func bootAdminIdentityVia(t *testing.T, cli string, connArgs []string, soPin, userPin, certPath, keyPath, csrPath string, extraArgs ...string) string {
	t.Helper()
	args := []string{"--output", "json", "init", "--so-pin-file", pinFile(t, soPin), "--user-pin-file", pinFile(t, userPin)}
	switch {
	case csrPath != "":
		args = append(args, "--admin-csr", csrPath)
	case !slices.Contains(extraArgs, "--admin-cert"):
		// The generate path is explicit: `qrdb init` has no credential-less
		// default. A caller bringing its own certificate passes --admin-cert
		// (and, for a foreign issuer, --admin-cert-pool) in extraArgs.
		args = append(args, "--admin-generate")
	}
	if !slices.Contains(extraArgs, "--so-username") {
		args = append(args, systemSOArgs(t)...)
	}
	args = append(args, extraArgs...)

	// Retry transient failures in the narrow window around the barrier
	// unseal this call must run after: the sealed-window listener tears
	// down once the barrier unseals and the full post-boot listener (same
	// port) is not yet bound, so a connection refused or a 503 "sealed-
	// window listener closed" is expected here, not a real failure, for up
	// to a few seconds.
	var out string
	var err error
	if !pollUntil(15*time.Second, 250*time.Millisecond, func() bool {
		out, err = runQRDB(t, cli, connArgs, args...)
		return err == nil
	}) {
		t.Fatalf("bootAdminIdentity: qrdb init: %v\noutput: %s", err, out)
	}
	var resp struct {
		AdminCertPEM string `json:"admin_cert_pem"`
		// []byte, not string: transport.CeremonyInitializeResponse.AdminKeyPEM
		// is []byte (go-qrdb#560 review item 7), which encoding/json renders
		// as base64 on the wire; decoding into []byte here, not string,
		// gets that base64 decoded back to the raw PEM text automatically.
		// AdminCertPEM stays string -- only the key, never the certificate,
		// carries this convention.
		AdminKeyPEM []byte `json:"admin_key_pem"`
	}
	decodeJSON(t, out, &resp)
	if resp.AdminCertPEM == "" {
		t.Fatalf("bootAdminIdentity: qrdb init returned no admin_cert_pem: %s", out)
	}
	if err := os.WriteFile(certPath, []byte(resp.AdminCertPEM), 0o600); err != nil {
		t.Fatalf("bootAdminIdentity: write %s: %v", certPath, err)
	}
	if csrPath == "" && !slices.Contains(extraArgs, "--admin-cert") {
		if len(resp.AdminKeyPEM) == 0 {
			t.Fatalf("bootAdminIdentity: generate path returned no admin_key_pem: %s", out)
		}
		if err := os.WriteFile(keyPath, resp.AdminKeyPEM, 0o600); err != nil {
			t.Fatalf("bootAdminIdentity: write %s: %v", keyPath, err)
		}
	}
	return out
}

// pinFile writes pin to a new owner-only (0600) file under t.TempDir and
// returns its path, for the CLI's --so-pin-file/--user-pin-file: the CLI
// takes no PIN from argv (#1808).
func pinFile(t testing.TB, pin string) string {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "pin-*")
	if err != nil {
		t.Fatalf("pinFile: %v", err)
	}
	defer f.Close()
	if err := f.Chmod(0o600); err != nil {
		t.Fatalf("pinFile: chmod: %v", err)
	}
	if _, err := f.WriteString(pin + "\n"); err != nil {
		t.Fatalf("pinFile: write: %v", err)
	}
	return f.Name()
}

// pinSourceMissing is the exact refusal the CLI prints (cmd/qrdb
// PINSourceMissingError) when a required PIN has no file, no stdin source
// and stdin is not a terminal. A refusal test asserts this message, not
// just a failure, so an unknown-flag error cannot pass it.
func pinSourceMissing(label, flag string) string {
	return "qrdb: " + label + " required: stdin is not a terminal; pass --" + flag + "-file PATH or --" + flag + "-stdin"
}

// runCLIStdin runs the CLI binary with stdin as its standard input and
// returns its combined output, for the --<pin>-stdin PIN source.
func runCLIStdin(t *testing.T, binary, stdin string, args ...string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Stdin = strings.NewReader(stdin)
	cmd.WaitDelay = cliWaitDelay
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// systemSOUsername is the system SO every bootAdminIdentity ceremony enrols.
const systemSOUsername = "system-so"

// systemSOArgs returns the `qrdb init` flags naming a system SO: a username
// and a CSR over a fresh key. The SO is optional in both postures; the
// fixture always sends one so a daemon under FIPS 140-3, which runs
// separation of duties strict and keeps the SO-exclusive operations to an
// SO, still has one, and a standard daemon accepts it alike.
func systemSOArgs(t *testing.T) []string {
	t.Helper()
	csrPath := filepath.Join(t.TempDir(), "system-so-csr.pem")
	if err := os.WriteFile(csrPath, []byte(systemSOCSRPEM(t)), 0o600); err != nil {
		t.Fatalf("systemSOArgs: write CSR: %v", err)
	}
	return []string{"--so-username", systemSOUsername, "--so-csr", csrPath}
}

// systemSOCertArgs returns the `qrdb init` flags naming the system SO by the
// certificate a founder's ceremony issued it (initOut is that founder's
// `qrdb --output json init` reply, as bootAdminIdentityVia returns it). A
// node that joined the founder's cluster holds no CeremonyCA key, so it
// refuses an SO CSR; it binds the founder's SO certificate the way it binds
// the founder's admin certificate (--admin-cert).
func systemSOCertArgs(t *testing.T, initOut string) []string {
	t.Helper()
	var reply struct {
		SOCertPEM string `json:"so_cert_pem"`
	}
	// The --admin-generate path prints its warning ahead of the JSON reply.
	body := initOut
	if i := strings.Index(body, "{"); i >= 0 {
		body = body[i:]
	}
	if err := json.Unmarshal([]byte(body), &reply); err != nil {
		t.Fatalf("systemSOCertArgs: decode init reply: %v\noutput: %s", err, initOut)
	}
	if reply.SOCertPEM == "" {
		t.Fatalf("systemSOCertArgs: the founder's init reply carries no SO certificate\noutput: %s", initOut)
	}
	certPath := filepath.Join(t.TempDir(), "system-so-cert.pem")
	if err := os.WriteFile(certPath, []byte(reply.SOCertPEM), 0o600); err != nil {
		t.Fatalf("systemSOCertArgs: write certificate: %v", err)
	}
	return []string{"--so-username", systemSOUsername, "--so-cert", certPath}
}

// systemSOFields returns the POST /v1/ceremony/initialize fields naming a
// system SO, for the fixtures that run the ceremony over REST: a certificate
// issued under ca, the node's own CA. These fixtures bring their own TLS (and
// their admin certificate), so the node has no CeremonyCA to sign a CSR; the
// CSR path stays covered by systemSOArgs on the managed-CA nodes.
func systemSOFields(t *testing.T, ca *testCA) map[string]any {
	t.Helper()
	so := ca.issue(t, t.TempDir(), qrdbdharness.WithSubject(systemSOUsername, "system"))
	return map[string]any{"so_username": systemSOUsername, "so_cert_pem": mustReadFile(t, so.CertPath)}
}

// systemSOCSRPEM returns a PEM CSR for the system SO over a fresh P-256 key,
// a key that is never the admin's.
func systemSOCSRPEM(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("systemSOCSRPEM: generate key: %v", err)
	}
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: systemSOUsername}}, key)
	if err != nil {
		t.Fatalf("systemSOCSRPEM: create CSR: %v", err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der}))
}

// generateAdminCSR generates an ECDSA P-256 key pair and a self-signed CSR
// for it (CN=admin: the subject the server's CSR-sign path renames to the
// bootstrap admin regardless of what the CSR itself carries), writing the
// private key to keyPath and returning the CSR's path. Pairs with
// bootAdminIdentity's CSR-sign path: the server never sees keyPath.
func generateAdminCSR(t *testing.T, dir, keyPath string) (csrPath string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generateAdminCSR: generate key: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("generateAdminCSR: marshal key: %v", err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatalf("generateAdminCSR: write key: %v", err)
	}
	csrTemplate := &x509.CertificateRequest{Subject: pkix.Name{CommonName: "admin"}}
	csrDER, err := x509.CreateCertificateRequest(rand.Reader, csrTemplate, key)
	if err != nil {
		t.Fatalf("generateAdminCSR: create CSR: %v", err)
	}
	csrPath = filepath.Join(dir, "admin-csr.pem")
	if err := os.WriteFile(csrPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csrDER}), 0o600); err != nil {
		t.Fatalf("generateAdminCSR: write CSR: %v", err)
	}
	return csrPath
}

// tlsFlags returns the CLI flags for TLS cert files for a single node.
func (ca *testCA) tlsFlags(t *testing.T) []string {
	t.Helper()
	kp := ca.issue(t, t.TempDir(),
		qrdbdharness.WithSubject("test-node", ""),
		qrdbdharness.WithServerAuth(),
	)
	return ca.TLSFlags(kp)
}

// caHTTPClient returns an HTTP client that verifies server certificates
// using the given CA certificate pool. This client does NOT present a
// client certificate, so it can only access public endpoints like /health.
func caHTTPClient(pool *x509.CertPool, timeout time.Duration) *http.Client {
	return qrdbdharness.HTTPSClient(pool, nil, timeout)
}

// mtlsHTTPClient returns an HTTP client that presents a client certificate
// signed by the given CA with CN=admin and OU=system. This matches the
// admin user created by firstboot.Initialize, so the mTLS authenticator
// + RBAC authorizer grants Admin@system platform-wide access via the
// system-tenant rule.
func mtlsHTTPClient(t *testing.T, ca *testCA, timeout time.Duration) *http.Client {
	t.Helper()
	cert, _, _ := ca.adminIdentity(t, t.TempDir())
	return qrdbdharness.HTTPSClient(ca.Pool, &cert, timeout)
}

// buildBinary compiles the qrdbd daemon binary and returns its path. The
// harness builds it at most once per test run and caches it per tag set.
func buildBinary(t *testing.T) string {
	t.Helper()
	binary, err := qrdbdharness.BuildBinary(qrdbdharness.DaemonPackage)
	if err != nil {
		t.Fatalf("buildBinary: %v", err)
	}
	return binary
}

// buildCLIBinary compiles the qrdb client CLI binary (headless, no desktop
// GUI tags) and returns its path. It mirrors buildBinary but targets
// ./cmd/qrdb instead of the daemon, so integration tests can exercise the
// real client CLI (e.g. `qrdb admin drain`) against a spawned qrdbd node.
//
// It deliberately takes no WithBuildTags override: qrdbdharness.DefaultBuildTags
// is exactly what buildBinary's own daemon build uses, so the client and the
// daemon it talks to always agree on which protocol-gated commands and flags
// exist (sql, mysql, postgresql). An earlier override here
// ("qrdb_ts qrdb_vector" only) silently built a CLI binary missing
// qrdb_sql/qrdb_mysql/qrdb_pgsql, so every CLI assertion against `sql query`,
// `database update-protocol --mysql/--postgresql` or any other sql-tagged
// command failed with cobra's "unknown command"/"unknown flag" -- not a
// server-side error, so it never showed up as a protocol gap, only as a
// client binary quietly built without the surface under test.
func buildCLIBinary(t *testing.T) string {
	t.Helper()
	binary, err := qrdbdharness.BuildBinary(qrdbdharness.ClientPackage)
	if err != nil {
		t.Fatalf("buildCLIBinary: %v", err)
	}
	return binary
}

// logWriter is an io.Writer that forwards lines to t.Log with a prefix.
// Line splitting and buffering belong to qrdbdharness.PrefixWriter; this type
// only adapts *testing.T to io.Writer and is initialized lazily because
// callers construct it as a struct literal.
type logWriter struct {
	t      *testing.T
	prefix string

	initOnce sync.Once
	prefixed *qrdbdharness.PrefixWriter
}

func (w *logWriter) Write(p []byte) (int, error) {
	w.initOnce.Do(func() {
		w.prefixed = qrdbdharness.NewPrefixWriter(testLogSink{t: w.t}, w.prefix)
	})
	return w.prefixed.Write(p)
}

// testLogSink adapts *testing.T to io.Writer, trimming the newline that
// t.Log adds back itself.
type testLogSink struct {
	t *testing.T
}

func (s testLogSink) Write(p []byte) (int, error) {
	s.t.Log(strings.TrimSuffix(string(p), "\n"))
	return len(p), nil
}

// nodeStopTimeout bounds how long a test waits for a daemon it signalled to
// stop gracefully. qrdbd drains its listeners and closes its Raft host in a
// few seconds; one still running after this is hung, and the test fails with
// what it last logged rather than waiting for the go test timeout.
const nodeStopTimeout = 30 * time.Second

// startNode starts the qrdbd binary with the given arguments and returns
// the exec.Cmd. Stdout and stderr are piped through t.Log with the given
// prefix, and copied to every tee writer. The process is killed on test
// cleanup, and a daemon that is not reaped in time fails the test with its
// output tail.
//
// The raw exec.Cmd is returned rather than the harness Daemon because these
// tests drive process lifecycle themselves — SIGTERM restarts and crash
// simulations. A test that waits for the process to exit does so through
// awaitNodeExit, which is bounded and reaps through the same Daemon.
func startNode(t *testing.T, binary string, args []string, prefix string, tee ...io.Writer) *exec.Cmd {
	t.Helper()
	// Start gives a listener the test left at its fixed default port a
	// reserved one (qrdbdharness.ReserveListenerPorts), so it cannot collide
	// with any other daemon on the host doing the same.
	out := io.MultiWriter(append([]io.Writer{&logWriter{t: t, prefix: prefix}}, tee...)...)
	cmd := spawnNode(t, binary, args, out)
	t.Cleanup(func() {
		if err := spawnedDaemon(t, cmd).Kill(); err != nil {
			t.Errorf("%skill: %v", prefix, err)
		}
	})
	return cmd
}

// spawnedDaemons maps every *exec.Cmd spawnNode returned to the harness Daemon
// that owns it, so awaitNodeExit can wait through the Daemon's single reaper
// and report its output tail.
var spawnedDaemons sync.Map

// spawnNode launches a qrdbd daemon through qrdbdharness.Start, which gives it
// a reserved port for every fixed-default port flag args leaves unset, and
// sends its output to out. Unlike startNode it registers no cleanup: it is for
// callers that stop, kill or restart the process themselves. Every daemon an
// integration test starts goes through here, never through exec.Command, so
// no two concurrent runs on one host bind the same production default port.
func spawnNode(t *testing.T, binary string, args []string, out io.Writer) *exec.Cmd {
	t.Helper()
	daemon, err := qrdbdharness.Start(binary, args, qrdbdharness.WithOutput(out))
	if err != nil {
		t.Fatalf("spawnNode: %v", err)
	}
	spawnedDaemons.Store(daemon.Cmd(), daemon)
	return daemon.Cmd()
}

// startNodeReady is startNode over qrdbdharness.StartReady: ready runs on the
// started daemon, and a start whose harness-reserved listener port another
// process took before the daemon bound it is started again on fresh ports.
// The returned command's Args are the ones the ready daemon runs with; read a
// reserved port back with flagPort.
func startNodeReady(t *testing.T, binary string, args []string, prefix string, ready func(*qrdbdharness.Daemon) error) *exec.Cmd {
	t.Helper()
	daemon, err := qrdbdharness.StartReady(binary, args, ready, qrdbdharness.WithOutput(&logWriter{t: t, prefix: prefix}))
	if daemon != nil {
		t.Cleanup(func() {
			if err := daemon.Kill(); err != nil {
				t.Errorf("%skill: %v", prefix, err)
			}
		})
	}
	if err != nil {
		t.Fatalf("%sstart: %v", prefix, err)
	}
	spawnedDaemons.Store(daemon.Cmd(), daemon)
	return daemon.Cmd()
}

// flagPort returns the port args give flag as "--flag N", the form
// qrdbdharness.ReserveListenerPorts appends.
func flagPort(args []string, flag string) (int, error) {
	value := ""
	if i := slices.Index(args, flag); i >= 0 && i+1 < len(args) {
		value = args[i+1]
	}
	return strconv.Atoi(value)
}

// mustFlagPort is flagPort for a port the test cannot run without.
func mustFlagPort(t *testing.T, args []string, flag string) int {
	t.Helper()
	port, err := flagPort(args, flag)
	if err != nil {
		t.Fatalf("%s in %q: %v", flag, args, err)
	}
	return port
}

// spawnedDaemon returns the harness Daemon behind a cmd spawnNode returned.
func spawnedDaemon(t *testing.T, cmd *exec.Cmd) *qrdbdharness.Daemon {
	t.Helper()
	v, ok := spawnedDaemons.Load(cmd)
	if !ok {
		t.Fatalf("spawnedDaemon: %v was not started by spawnNode", cmd.Args)
	}
	daemon, ok := v.(*qrdbdharness.Daemon)
	if !ok {
		t.Fatalf("spawnedDaemon: registry holds %T, want *qrdbdharness.Daemon", v)
	}
	return daemon
}

// awaitNodeExit waits up to timeout for a daemon the test has already told to
// stop, and returns its exit status. A daemon still running at the deadline is
// killed and fails the test with its output tail.
func awaitNodeExit(t *testing.T, cmd *exec.Cmd, timeout time.Duration) error {
	t.Helper()
	daemon := spawnedDaemon(t, cmd)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	err := daemon.WaitContext(ctx)
	var waitErr *qrdbdharness.DaemonWaitError
	if errors.As(err, &waitErr) {
		_ = daemon.Kill()
		t.Fatalf("awaitNodeExit: %v", waitErr)
	}
	return err
}

// killNode kills a daemon spawnNode started and reaps it through its harness
// Daemon. A daemon the kernel has not reaped within the harness's kill grace
// fails the test with its output tail.
func killNode(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	if err := spawnedDaemon(t, cmd).Kill(); err != nil {
		t.Fatalf("killNode: %v", err)
	}
}

// stopNode sends SIGTERM to a daemon spawnNode started and waits up to grace
// for it to exit, then kills it, so a restart can bind the same ports at once.
// A slow graceful shutdown is not a failure here; a daemon that survives the
// kill is, and fails the test with its output tail. A daemon that was never
// started is a no-op.
func stopNode(t *testing.T, cmd *exec.Cmd, grace time.Duration) {
	t.Helper()
	if cmd == nil || cmd.Process == nil {
		return
	}
	daemon := spawnedDaemon(t, cmd)
	_ = cmd.Process.Signal(syscall.SIGTERM)
	ctx, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	var waitErr *qrdbdharness.DaemonWaitError
	if err := daemon.WaitContext(ctx); errors.As(err, &waitErr) {
		killNode(t, cmd)
	}
}

// allocatePorts returns n free UDP ports for node listen addresses. The
// reserved-window allocator lives in sdk/go/testutil/qrdbdharness: ports are
// drawn from a window BELOW the kernel's ephemeral range and bind-verified
// before being returned, which is what keeps a daemon's listen port from
// being stolen as some other process's outbound source port.
func allocatePorts(t *testing.T, n int) []int {
	t.Helper()
	ports, err := qrdbdharness.ReserveUDPPorts(n)
	if err != nil {
		t.Fatalf("allocatePorts: %v", err)
	}
	return ports
}

// memberIdentitiesFlag builds the --member-identities value for a cluster whose
// replica i+1 presents the certificate at certPaths[i]: "1=spki:…,2=spki:…".
// It names every replica, the local one included — a node accepts its own
// entry when it matches its certificate — so every node can take the same
// value. go-quicraft admits a Raft member by this identity alone (#556).
func memberIdentitiesFlag(t *testing.T, certPaths []string) string {
	t.Helper()
	parts := make([]string, len(certPaths))
	for i, p := range certPaths {
		certPEM, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read node certificate %s: %v", p, err)
		}
		identity, err := cluster.MemberIdentityFromPEM(certPEM)
		if err != nil {
			t.Fatalf("member identity of %s: %v", p, err)
		}
		parts[i] = fmt.Sprintf("%d=%s", i+1, identity)
	}
	return strings.Join(parts, ",")
}

// newMemberIdentity mints a node certificate for a replica that is about to
// be added and returns its Raft member identity -- the value an operator
// prints from the node's certificate and passes to the add.
func (ca *testCA) newMemberIdentity(t *testing.T) string {
	t.Helper()
	kp := ca.issue(t, t.TempDir(),
		qrdbdharness.WithSubject("test-node", ""),
		qrdbdharness.WithServerAuth(),
	)
	identity, err := cluster.MemberIdentityFromPEM(kp.CertPEM)
	if err != nil {
		t.Fatalf("member identity of the new replica: %v", err)
	}
	return identity
}

// clusterNodeTLS issues n node certificates up front — a node needs every
// peer's identity before it starts — and returns each node's TLS flags plus the
// --member-identities value naming all of them.
func (ca *testCA) clusterNodeTLS(t *testing.T, n int) ([][]string, string) {
	t.Helper()
	flags := make([][]string, n)
	certPaths := make([]string, n)
	for i := range n {
		kp := ca.issue(t, t.TempDir(),
			qrdbdharness.WithSubject("test-node", ""),
			qrdbdharness.WithServerAuth(),
		)
		flags[i] = ca.TLSFlags(kp)
		certPaths[i] = kp.CertPath
	}
	return flags, memberIdentitiesFlag(t, certPaths)
}

// clusterNodeSPIFFETLS is clusterNodeTLS for a cluster whose nodes forward
// to one another: each node's certificate also carries the SPIFFE
// spiffe://<trustDomain>/node/<raftAddr> URI SAN, which is what makes it a
// node certificate. A node signs the on-behalf assertion of every forward
// with that identity, and the receiving node admits the assertion only from
// a node-scoped peer. The returned flags include --cluster-trust-domain.
func (ca *testCA) clusterNodeSPIFFETLS(t *testing.T, raftAddrs []string, trustDomain string) ([][]string, string) {
	t.Helper()
	ca.useClusterTrustDomain(t, trustDomain)
	flags := make([][]string, len(raftAddrs))
	certPaths := make([]string, len(raftAddrs))
	for i, raftAddr := range raftAddrs {
		kp := ca.issue(t, t.TempDir(),
			qrdbdharness.WithSubject("test-node", ""),
			qrdbdharness.WithServerAuth(),
			qrdbdharness.WithSPIFFEID(trustDomain, "node/"+raftAddr),
		)
		flags[i] = append(ca.TLSFlags(kp), "--cluster-trust-domain", trustDomain)
		certPaths[i] = kp.CertPath
	}
	return flags, memberIdentitiesFlag(t, certPaths)
}

// buildPeersFlag builds the --peers flag value from ports.
// Format: "1=127.0.0.1:port1,2=127.0.0.1:port2,..."
func buildPeersFlag(ports []int) string {
	parts := make([]string, len(ports))
	for i, port := range ports {
		parts[i] = fmt.Sprintf("%d=127.0.0.1:%d", i+1, port)
	}
	return strings.Join(parts, ",")
}

// waitForHealthy polls for the host.id file in the data directory
// to indicate the node has started successfully.
func waitForHealthy(t *testing.T, dataDir string, timeout time.Duration) {
	t.Helper()
	if err := qrdbdharness.WaitForNodeHost(dataDir, timeout); err != nil {
		t.Fatal(err)
	}
}

// runCLI runs the binary with args and returns the combined output and error.
// A 30-second timeout prevents tests from hanging if the binary doesn't exit.
func runCLI(t *testing.T, binary string, args ...string) (string, error) {
	t.Helper()
	return runCLIWithin(t, cliStepTimeout, binary, args...)
}

// runCLIWithin is runCLI with the step bound limit: a CLI call whose own
// documented server deadline is longer than cliStepTimeout (a raft tenant
// create, tenantCreateResponseBound) must not be killed before the server
// answers.
func runCLIWithin(t *testing.T, limit time.Duration, binary string, args ...string) (string, error) {
	t.Helper()
	return runCLIStep(t, limit, cliStepOptions{}, binary, args...)
}

// cliStepOptions are the optional parts of a runCLIStep call.
type cliStepOptions struct {
	// extraFiles are passed to the CLI as file descriptors 3 onwards (a
	// readiness pipe's write end). runCLIStep closes the parent's copies once
	// the CLI has started, so a read end sees EOF if the CLI exits.
	extraFiles []*os.File
	// awaitReady, when not nil, is called once the process has started and
	// returns when the CLI reports itself ready, or an error: the deadline
	// starts only then, so process start-up and package init on a loaded
	// runner do not eat into it. Without it the deadline is armed before the
	// process is started, so a slow launch counts against the step.
	awaitReady func() error
	// beforeStart, when not nil, runs just before the process is started:
	// a test stands in for a slow launch with it.
	beforeStart func()
}

// runCLIStep runs one CLI step bounded by limit, as opts say.
func runCLIStep(t *testing.T, limit time.Duration, opts cliStepOptions, binary string, args ...string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	cmd := exec.CommandContext(ctx, binary, args...)
	// A killed CLI whose output pipe is still held open must not stall the
	// test past its step deadline: Wait gives up on the pipe after WaitDelay.
	cmd.WaitDelay = cliWaitDelay
	// A CLI stalled at its step deadline is sent SIGQUIT, not SIGKILL: the Go
	// runtime prints every goroutine's stack and exits, so the log names where
	// it stalled (#2264: a CLI starved of CPU was still in package init at the
	// deadline). One that outlives the signal is killed after WaitDelay.
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGQUIT) }
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	cmd.ExtraFiles = opts.extraFiles
	var deadline *time.Timer
	armDeadline := func() { deadline = time.AfterFunc(limit, func() { cancel(context.DeadlineExceeded) }) }
	defer func() {
		if deadline != nil {
			deadline.Stop()
		}
	}()
	// An ordinary step's deadline covers its launch: armed before Start, a
	// launch that exhausts the budget is cancelled (Start refuses a done
	// context) rather than given another full step.
	if opts.awaitReady == nil {
		armDeadline()
	}
	if opts.beforeStart != nil {
		opts.beforeStart()
	}
	err := cmd.Start()
	for _, f := range opts.extraFiles {
		_ = f.Close()
	}
	if err != nil {
		return "", cliStepResult(ctx, cmd, args, limit, &out, err)
	}
	if opts.awaitReady != nil {
		if err := opts.awaitReady(); err != nil {
			cancel(err)
			_ = cmd.Wait()
			return out.String(), fmt.Errorf("qrdb %s: not ready: %w", strings.Join(args, " "), err)
		}
	}
	if deadline == nil {
		armDeadline()
	}
	err = cmd.Wait()
	return out.String(), cliStepResult(ctx, cmd, args, limit, &out, err)
}

// cliStepResult is err, or a *cliStepTimeoutError carrying the output and
// the CPU times of the reaped process when the step's deadline cancelled it.
func cliStepResult(ctx context.Context, cmd *exec.Cmd, args []string, limit time.Duration, out *bytes.Buffer, err error) error {
	if !errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
		return err
	}
	stepErr := &cliStepTimeoutError{args: args, limit: limit, err: err, dump: out.String()}
	if ps := cmd.ProcessState; ps != nil {
		stepErr.user, stepErr.sys = ps.UserTime(), ps.SystemTime()
	}
	return stepErr
}

// cliStepTimeout bounds one qrdb CLI invocation end to end; cliWaitDelay
// bounds how long its output pipe may outlive the killed process.
const (
	cliStepTimeout = 30 * time.Second
	cliWaitDelay   = 5 * time.Second
)

// cliStepTimeoutError reports a qrdb CLI invocation that runCLI killed at
// its step deadline, naming the command so a stalled step is identifiable
// from the failure alone, and carrying the goroutine dump the CLI printed
// when runCLI sent it SIGQUIT, so the failure also names where it stalled.
type cliStepTimeoutError struct {
	args  []string
	limit time.Duration
	err   error
	dump  string
	// user and sys are the CPU time the CLI used: near the deadline, it was
	// computing; far below it, it was waiting (on the server, or for a CPU).
	user, sys time.Duration
}

func (e *cliStepTimeoutError) Error() string {
	msg := fmt.Sprintf("qrdb %s: step exceeded its %v deadline (CPU user %v, sys %v): %v",
		strings.Join(e.args, " "), e.limit, e.user.Round(time.Millisecond), e.sys.Round(time.Millisecond), e.err)
	if e.dump == "" {
		return msg
	}
	return msg + "\ngoroutine dump:\n" + e.dump
}

func (e *cliStepTimeoutError) Unwrap() []error { return []error{context.DeadlineExceeded, e.err} }

// allocateTCPPorts returns n free TCP ports for server addresses. It shares
// the harness reservation table with allocatePorts, so a number handed out for
// UDP is never handed out for TCP.
func allocateTCPPorts(t *testing.T, n int) []int {
	t.Helper()
	ports, err := qrdbdharness.ReserveTCPPorts(n)
	if err != nil {
		t.Fatalf("allocateTCPPorts: %v", err)
	}
	return ports
}

// waitForAdmin polls the admin server's /health endpoint until it returns
// a 200 or the timeout is reached.
func waitForAdmin(t *testing.T, pool *x509.CertPool, port int, timeout time.Duration) {
	t.Helper()
	if err := qrdbdharness.WaitForHTTPOK(adminURL(port, "/health"), pool, nil, timeout); err != nil {
		t.Fatal(err)
	}
}

// waitForProtocolReady polls one protocol's own listener with the
// authenticated flags until it admits a KV write. After `qrdb init` the
// daemon replaces its sealed-window listeners with the full host's one
// protocol at a time, so the REST /health answer waitForAdmin sees says
// nothing about the gRPC, QUIC, MCP or unix listener: a put over one of
// those can still dial a listener that is restarting. The probe writes
// its own key (probeKey) and returns on the first acknowledged put; a
// listener that never admits one by the deadline fails the test with the
// last error.
func waitForProtocolReady(t *testing.T, cli string, flags []string, probeKey string, timeout time.Duration) {
	t.Helper()
	args := append(append([]string{}, flags...), "kv", "put", probeKey, "ready")
	var lastErr error
	var lastStderr string
	if pollUntil(timeout, 200*time.Millisecond, func() bool {
		_, stderr, err := runCLISplit(t, cli, args...)
		if err == nil {
			return true
		}
		lastErr, lastStderr = err, stderr
		return false
	}) {
		return
	}
	t.Fatalf("timed out after %v waiting for the listener to admit a kv put: %v\nstderr: %s", timeout, lastErr, lastStderr)
}

// adminAfterUnsealReserve is the part of a test's deadline that
// waitForAdminAfterUnseal leaves unspent, so a node still silent at the end
// fails with its goroutine dump before the test binary's own timeout panics.
const adminAfterUnsealReserve = 30 * time.Second

// adminAfterUnsealFallback bounds waitForAdminAfterUnseal in a test binary run
// without a deadline (-timeout 0).
const adminAfterUnsealFallback = 10 * time.Minute

// waitForAdminAfterUnseal waits for the admin /health of a node spawnNode
// started and the test unsealed, for as long as the node runs and the test has
// time. After unseal qrdbd binds its admin listener only once its system shard
// has a Raft leader and first boot has run, and the daemon gives that wait no
// budget (awaitLeader, cmd/qrdbd/start.go), because the quorum forms only when
// the peers are unsealed too: a fixed bound here measured the host's load, not
// the node. A node that exits fails the test at once with its output tail; one
// that has not answered by the test's deadline, less adminAfterUnsealReserve,
// fails through WaitForHTTPOK, which leaves the node's goroutine dump.
func waitForAdminAfterUnseal(t *testing.T, pool *x509.CertPool, cmd *exec.Cmd, port int) {
	t.Helper()
	daemon := spawnedDaemon(t, cmd)
	url := adminURL(port, "/health")
	start := time.Now()
	deadline := start.Add(adminAfterUnsealFallback)
	if d, ok := t.Deadline(); ok {
		deadline = d.Add(-adminAfterUnsealReserve)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	exited := make(chan error, 1)
	go func() { exited <- daemon.WaitContext(ctx) }()

	client := qrdbdharness.HTTPSClient(pool, nil, 5*time.Second)
	for time.Now().Before(deadline) {
		if resp, err := client.Get(url); err == nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		select {
		case err := <-exited:
			t.Fatalf("node on admin port %d exited before answering %s: %v\n%s", port, url, err, daemon.Tail())
		case <-time.After(100 * time.Millisecond):
		}
	}
	if err := qrdbdharness.WaitForHTTPOK(url, pool, nil, 0); err != nil {
		t.Fatalf("node on admin port %d did not answer %s in %v: %v", port, url, time.Since(start), err)
	}
}

// adminURL builds an admin API URL for a node on loopback.
func adminURL(port int, path string) string {
	return fmt.Sprintf("https://127.0.0.1:%d%s", port, path)
}

// httpPut sends a PUT request to the admin server's KV endpoint.
// Retries up to 3 times on transient errors (timeouts, connection refused).
func httpPut(t *testing.T, ca *testCA, port int, key string, value []byte) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/kv/%s", port, key)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		req, err := http.NewRequest(http.MethodPut, url, bytes.NewReader(value))
		if err != nil {
			t.Fatalf("httpPut: new request: %v", err)
		}
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpPut %s: status %d, body: %s", key, resp.StatusCode, body)
		}
		return
	}
	t.Fatalf("httpPut: %v (after %d attempts)", lastErr, maxRetries)
}

// httpGet sends a GET request to the admin server's KV endpoint and returns the value.
// Retries up to 3 times on transient errors (timeouts, connection refused).
func httpGet(t *testing.T, ca *testCA, port int, key string) []byte {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/kv/%s", port, key)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, err := client.Get(url)
		if err != nil {
			lastErr = err
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpGet %s: status %d, body: %s", key, resp.StatusCode, body)
		}
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("httpGet: read body: %v", err)
		}
		return body
	}
	t.Fatalf("httpGet: %v (after %d attempts)", lastErr, maxRetries)
	return nil
}

// httpGetStale sends a GET request with ?consistency=eventual for local
// state machine reads without Raft coordination. Retries up to 3 times on
// transient errors.
func httpGetStale(t *testing.T, ca *testCA, port int, key string) []byte {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/kv/%s?consistency=eventual", port, key)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, err := client.Get(url)
		if err != nil {
			lastErr = err
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpGetStale %s: status %d, body: %s", key, resp.StatusCode, body)
		}
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("httpGetStale: read body: %v", err)
		}
		return body
	}
	t.Fatalf("httpGetStale: %v (after %d attempts)", lastErr, maxRetries)
	return nil
}

// httpGetStatus sends a GET request and returns status code (for testing 404 etc).
// Retries up to 3 times on transient errors (timeouts, connection refused).
func httpGetStatus(t *testing.T, ca *testCA, port int, key string) int {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/kv/%s", port, key)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, err := client.Get(url)
		if err != nil {
			lastErr = err
			continue
		}
		defer resp.Body.Close()
		io.ReadAll(resp.Body)
		return resp.StatusCode
	}
	t.Fatalf("httpGetStatus: %v (after %d attempts)", lastErr, maxRetries)
	return 0
}

// httpDelete sends a DELETE request to the admin server's KV endpoint.
// httpDelete sends a DELETE request to the admin server's KV endpoint.
// Retries up to 3 times on transient errors (timeouts, connection refused).
func httpDelete(t *testing.T, ca *testCA, port int, key string) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/kv/%s", port, key)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		req, err := http.NewRequest(http.MethodDelete, url, nil)
		if err != nil {
			t.Fatalf("httpDelete: new request: %v", err)
		}
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpDelete %s: status %d, body: %s", key, resp.StatusCode, body)
		}
		return
	}
	t.Fatalf("httpDelete: %v (after %d attempts)", lastErr, maxRetries)
}

// httpList sends a GET request to list KV keys by prefix.
// Retries up to 3 times on transient errors (timeouts, connection refused).
func httpList(t *testing.T, ca *testCA, port int, prefix string) []string {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/kv?prefix=%s", port, prefix)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, err := client.Get(url)
		if err != nil {
			lastErr = err
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpList prefix=%s: status %d, body: %s", prefix, resp.StatusCode, body)
		}
		var result struct {
			Keys []string `json:"keys"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
			t.Fatalf("httpList: decode: %v", err)
		}
		return result.Keys
	}
	t.Fatalf("httpList: %v (after %d attempts)", lastErr, maxRetries)
	return nil
}

// httpStatus fetches the /status endpoint and returns the decoded response.
func httpStatus(t *testing.T, ca *testCA, port int) map[string]interface{} {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/status", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("httpStatus: %v", err)
	}
	defer resp.Body.Close()
	var result map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("httpStatus: decode: %v", err)
	}
	return result
}

// httpPeers issues a GET /peers request and decodes the response into a
// generic map for inspection (shard_id, leader_id, and per-shard peer lists
// with replica_id/address/is_leader).
func httpPeers(t *testing.T, ca *testCA, port int) map[string]interface{} {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/peers", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("httpPeers: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("httpPeers: status %d, body: %s", resp.StatusCode, body)
	}
	var result map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("httpPeers: decode: %v", err)
	}
	return result
}

// httpMembershipAdd issues a POST /membership/add request to the given
// admin port and returns the HTTP status code and raw response body. Unlike
// httpPut/httpGet, it does not assert on the outcome -- callers exercising
// leader-forwarding behavior need to inspect the status code themselves.
//
// identity is the new replica's Raft member identity (see newMemberIdentity):
// a replica no committed membership knows is refused without one (#556).
func httpMembershipAdd(t *testing.T, ca *testCA, port int, shardID, replicaID uint64, address, identity string) (int, string) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/membership/add", port)
	client := mtlsHTTPClient(t, ca, 15*time.Second)
	payload := map[string]interface{}{
		"shard_id":   shardID,
		"replica_id": replicaID,
		"address":    address,
		"identity":   identity,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("httpMembershipAdd: marshal: %v", err)
	}
	resp, err := client.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("httpMembershipAdd: %v", err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("httpMembershipAdd: read body: %v", err)
	}
	return resp.StatusCode, string(respBody)
}

// httpCeremonyInitialize POSTs body to POST /v1/ceremony/initialize on port
// and returns the response status and body, exactly as httpMembershipAdd
// does for /membership/add.
func httpCeremonyInitialize(t *testing.T, ca *testCA, port int, body string) (int, string) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/v1/ceremony/initialize", port)
	client := mtlsHTTPClient(t, ca, 15*time.Second)
	resp, err := client.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("httpCeremonyInitialize: %v", err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("httpCeremonyInitialize: read body: %v", err)
	}
	return resp.StatusCode, string(respBody)
}

// httpMembershipRemove issues a POST /membership/remove request to the given
// admin port and returns the HTTP status code and raw response body. Like
// httpMembershipAdd, it does not assert on the outcome -- callers exercising
// leader-forwarding behavior need to inspect the status code themselves.
func httpMembershipRemove(t *testing.T, ca *testCA, port int, shardID, replicaID uint64) (int, string) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/membership/remove", port)
	client := mtlsHTTPClient(t, ca, 15*time.Second)
	payload := map[string]interface{}{
		"shard_id":   shardID,
		"replica_id": replicaID,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("httpMembershipRemove: marshal: %v", err)
	}
	resp, err := client.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("httpMembershipRemove: %v", err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("httpMembershipRemove: read body: %v", err)
	}
	return resp.StatusCode, string(respBody)
}

// httpHealth returns the HTTP status code from /health.
func httpHealth(t *testing.T, pool *x509.CertPool, port int) int {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/health", port)
	client := caHTTPClient(pool, 10*time.Second)
	resp, err := client.Get(url)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	io.ReadAll(resp.Body)
	return resp.StatusCode
}

// waitForLeaderViaAdmin polls all nodes' /status endpoint until at least one
// reports is_leader:true for shard 1.
func waitForLeaderViaAdmin(t *testing.T, ca *testCA, ports []int, timeout time.Duration) int {
	t.Helper()
	client := mtlsHTTPClient(t, ca, 5*time.Second)
	var lastDiag string
	leader := 0
	if pollUntil(timeout, 100*time.Millisecond, func() bool {
		for _, port := range ports {
			status, diag := httpStatusRaw(t, client, port)
			if diag != "" {
				lastDiag = fmt.Sprintf("port %d: %s", port, diag)
			}
			shards, _ := status["shards"].([]interface{})
			for _, s := range shards {
				shard, _ := s.(map[string]interface{})
				if isLeader, _ := shard["is_leader"].(bool); isLeader {
					leader = port
					return true
				}
			}
		}
		return false
	}) {
		return leader
	}
	t.Fatalf("timed out after %v waiting for leader via admin (last: %s)", timeout, lastDiag)
	return 0
}

// httpStatusRaw fetches /status without failing the test. Returns nil on error
// and a diagnostic string describing the last failure.
func httpStatusRaw(t *testing.T, client *http.Client, port int) (map[string]interface{}, string) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/status", port)
	resp, err := client.Get(url)
	if err != nil {
		return nil, fmt.Sprintf("GET error: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Sprintf("read body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Sprintf("status %d: %s", resp.StatusCode, string(body))
	}
	var result map[string]interface{}
	if err := json.NewDecoder(bytes.NewReader(body)).Decode(&result); err != nil {
		return nil, fmt.Sprintf("decode: %v", err)
	}
	return result, ""
}

// httpListTolerant sends a GET request to list KV keys by prefix. Returns nil
// on any error instead of fataling, allowing callers to retry.
func httpListTolerant(t *testing.T, ca *testCA, port int, prefix string) []string {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/kv?prefix=%s", port, prefix)
	client := mtlsHTTPClient(t, ca, 5*time.Second)
	resp, err := client.Get(url)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		io.ReadAll(resp.Body)
		return nil
	}
	var result struct {
		Keys []string `json:"keys"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil
	}
	return result.Keys
}

// warmupWrite performs a PUT followed by a DELETE to force the leader to commit
// entries at the current term (including its no-op entry). This ensures the
// ReadIndex pipeline is operational before tests issue reads. The key is deleted
// so it doesn't pollute test assertions on key counts.
func warmupWrite(t *testing.T, ca *testCA, port int, timeout time.Duration) {
	t.Helper()
	const warmupKey = "__warmup__"
	url := fmt.Sprintf("https://127.0.0.1:%d/kv/%s", port, warmupKey)
	client := mtlsHTTPClient(t, ca, 5*time.Second)
	var lastStatus int
	var lastErr error
	var lastBody string
	if pollUntil(timeout, 200*time.Millisecond, func() bool {
		req, _ := http.NewRequest(http.MethodPut, url, bytes.NewReader([]byte("1")))
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			return false
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		lastStatus = resp.StatusCode
		lastBody = string(body)
		lastErr = nil
		return resp.StatusCode == http.StatusNoContent
	}) {
		// Clean up the warmup key.
		delReq, _ := http.NewRequest(http.MethodDelete, url, nil)
		delResp, delErr := client.Do(delReq)
		if delErr == nil {
			delResp.Body.Close()
		}
		return
	}
	if lastErr != nil {
		t.Fatalf("timed out after %v waiting for warmup write on port %d: last error: %v", timeout, port, lastErr)
	}
	t.Fatalf("timed out after %v waiting for warmup write on port %d: last status %d, body: %s", timeout, port, lastStatus, lastBody)
}

// waitForKV polls GET /kv/{key} until the value matches expected or timeout.
func waitForKV(t *testing.T, ca *testCA, port int, key string, expected []byte, timeout time.Duration) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/kv/%s", port, key)
	client := mtlsHTTPClient(t, ca, 2*time.Second)
	last := "no answer"
	if pollUntil(timeout, 100*time.Millisecond, func() bool {
		resp, err := client.Get(url)
		if err != nil {
			last = err.Error()
			return false
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode == http.StatusOK && bytes.Equal(body, expected) {
			return true
		}
		last = fmt.Sprintf("status %d, body %q", resp.StatusCode, body)
		return false
	}) {
		return
	}
	t.Fatalf("timed out after %v waiting for key %q to equal %q; last answer: %s", timeout, key, expected, last)
}

// awaitClusterCondition runs check until it succeeds, failing the test with
// its last error once wait has passed.
func awaitClusterCondition(t *testing.T, wait time.Duration, what string, check func() error) {
	t.Helper()
	var err error
	if !pollUntil(wait, 300*time.Millisecond, func() bool {
		err = check()
		return err == nil
	}) {
		t.Fatalf("no %s after %v: %v", what, wait, err)
	}
}

// transportRetryInterval spaces the attempts of the http* request helpers,
// which retry only a transport error: the node not answering yet.
const transportRetryInterval = 500 * time.Millisecond

// pollUntil evaluates cond at once and then on every tick of interval until
// it holds or wait elapses, and reports whether it held. cond records the
// state it observed, so a caller that times out fails with the last state
// rather than only saying the condition never held.
func pollUntil(wait, interval time.Duration, cond func() bool) bool {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	expired := time.NewTimer(wait)
	defer expired.Stop()
	for {
		if cond() {
			return true
		}
		select {
		case <-ticker.C:
		case <-expired.C:
			return false
		}
	}
}

// pollAttempts yields at most n attempts of a poll whose bound is a count
// rather than a deadline: the first at once and each later one a full
// interval after the previous attempt ended. The caller's loop body is the
// condition check; it returns once the condition holds and continues
// otherwise.
func pollAttempts(n int, interval time.Duration) iter.Seq[int] {
	return func(yield func(int) bool) {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for attempt := range n {
			if attempt > 0 {
				<-ticker.C
			}
			if !yield(attempt) {
				return
			}
			ticker.Reset(interval)
		}
	}
}

// ---------------------------------------------------------------------------
// Batch helpers
// ---------------------------------------------------------------------------

// batchOp is the JSON representation of an operation in a batch or transaction.
type batchOp struct {
	Type     string `json:"type"`
	Key      string `json:"key"`
	Value    string `json:"value,omitempty"`
	RangeEnd string `json:"range_end,omitempty"`
	LeaseID  int64  `json:"lease_id,omitempty"`
}

// batchOpResponse is the JSON representation of an operation result.
type batchOpResponse struct {
	Kvs       []kvResult `json:"kvs,omitempty"`
	Count     int64      `json:"count,omitempty"`
	Succeeded bool       `json:"succeeded"`
}

// batchResult is the JSON payload returned by POST /batch.
type batchResult struct {
	Responses []batchOpResponse `json:"responses"`
}

// kvResult is the JSON representation of an MVCC key-value pair. Key and
// Value are []byte because that is the REST contract: kvResponse in
// pkg/api/rest encodes both through encoding/json's standard base64 for
// []byte so arbitrary byte-valued keys round-trip exactly, and the SDK's
// REST transport (sdk/go/transport/rest/transport_mvcc.go) decodes the
// same way. Compare with string(kv.Key) at the assertion site.
type kvResult struct {
	Key            []byte `json:"key"`
	Value          []byte `json:"value"`
	CreateRevision int64  `json:"create_revision"`
	ModRevision    int64  `json:"mod_revision"`
	Version        int64  `json:"version"`
	LeaseID        int64  `json:"lease_id"`
}

// httpBatch sends a POST request to /batch with the given operations and
// returns the batch result. Retries up to 3 times on transient errors.
func httpBatch(t *testing.T, ca *testCA, port int, ops []batchOp) batchResult {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/batch", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	payload := struct {
		Ops []batchOp `json:"ops"`
	}{Ops: ops}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("httpBatch: marshal: %v", err)
	}
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, doErr := client.Post(url, "application/json", bytes.NewReader(body))
		if doErr != nil {
			lastErr = doErr
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			respBody, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpBatch: status %d, body: %s", resp.StatusCode, respBody)
		}
		var result batchResult
		if decErr := json.NewDecoder(resp.Body).Decode(&result); decErr != nil {
			t.Fatalf("httpBatch: decode: %v", decErr)
		}
		return result
	}
	t.Fatalf("httpBatch: %v (after %d attempts)", lastErr, maxRetries)
	return batchResult{}
}

// ---------------------------------------------------------------------------
// Transaction helpers
// ---------------------------------------------------------------------------

// txCompare is the JSON representation of a transaction compare precondition.
type txCompare struct {
	Key            string `json:"key"`
	Target         string `json:"target"`
	Result         string `json:"result"`
	Value          string `json:"value,omitempty"`
	Version        int64  `json:"version,omitempty"`
	CreateRevision int64  `json:"create_revision,omitempty"`
	ModRevision    int64  `json:"mod_revision,omitempty"`
}

// txRequest is the JSON payload for POST /tx.
type txRequest struct {
	Compares   []txCompare `json:"compares"`
	SuccessOps []batchOp   `json:"success_ops"`
	FailureOps []batchOp   `json:"failure_ops"`
}

// txResult is the JSON payload returned by POST /tx.
type txResult struct {
	Succeeded bool              `json:"succeeded"`
	Revision  int64             `json:"revision"`
	Responses []batchOpResponse `json:"responses"`
}

// httpTx sends a POST request to /tx with the given transaction request and
// returns the result. Retries up to 3 times on transient errors.
func httpTx(t *testing.T, ca *testCA, port int, req txRequest) txResult {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/tx", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("httpTx: marshal: %v", err)
	}
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, doErr := client.Post(url, "application/json", bytes.NewReader(body))
		if doErr != nil {
			lastErr = doErr
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			respBody, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpTx: status %d, body: %s", resp.StatusCode, respBody)
		}
		var result txResult
		if decErr := json.NewDecoder(resp.Body).Decode(&result); decErr != nil {
			t.Fatalf("httpTx: decode: %v", decErr)
		}
		return result
	}
	t.Fatalf("httpTx: %v (after %d attempts)", lastErr, maxRetries)
	return txResult{}
}

// ---------------------------------------------------------------------------
// MVCC helpers
// ---------------------------------------------------------------------------

// rangeResult is the JSON payload returned by GET /kv/range.
type rangeResult struct {
	Kvs      []kvResult `json:"kvs"`
	Count    int64      `json:"count"`
	Revision int64      `json:"revision,omitempty"`
}

// revisionResult is the JSON payload returned by GET /kv/revision.
type revisionResult struct {
	Revision int64 `json:"revision"`
}

// httpRange sends a GET request to /kv/range with the given start and end
// keys and returns the range result. Retries up to 3 times on transient errors.
func httpRange(t *testing.T, ca *testCA, port int, start, end string) rangeResult {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/kv/range?start=%s", port, start)
	if end != "" {
		url += "&end=" + end
	}
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, err := client.Get(url)
		if err != nil {
			lastErr = err
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpRange: status %d, body: %s", resp.StatusCode, body)
		}
		var result rangeResult
		if decErr := json.NewDecoder(resp.Body).Decode(&result); decErr != nil {
			t.Fatalf("httpRange: decode: %v", decErr)
		}
		return result
	}
	t.Fatalf("httpRange: %v (after %d attempts)", lastErr, maxRetries)
	return rangeResult{}
}

// httpCompact sends a POST request to /kv/compact with the given revision.
// Retries up to 3 times on transient errors.
func httpCompact(t *testing.T, ca *testCA, port int, revision int64) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/kv/compact", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	payload := struct {
		Revision int64 `json:"revision"`
	}{Revision: revision}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("httpCompact: marshal: %v", err)
	}
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, doErr := client.Post(url, "application/json", bytes.NewReader(body))
		if doErr != nil {
			lastErr = doErr
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			respBody, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpCompact: status %d, body: %s", resp.StatusCode, respBody)
		}
		io.ReadAll(resp.Body)
		return
	}
	t.Fatalf("httpCompact: %v (after %d attempts)", lastErr, maxRetries)
}

// httpCurrentRevision sends a GET request to /kv/revision and returns the
// current MVCC revision. Retries up to 3 times on transient errors.
func httpCurrentRevision(t *testing.T, ca *testCA, port int) int64 {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/kv/revision", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, err := client.Get(url)
		if err != nil {
			lastErr = err
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpCurrentRevision: status %d, body: %s", resp.StatusCode, body)
		}
		var result revisionResult
		if decErr := json.NewDecoder(resp.Body).Decode(&result); decErr != nil {
			t.Fatalf("httpCurrentRevision: decode: %v", decErr)
		}
		return result.Revision
	}
	t.Fatalf("httpCurrentRevision: %v (after %d attempts)", lastErr, maxRetries)
	return 0
}

// httpGetWithRevision sends a GET request to /kv/{key}?revision=true and
// returns the full MVCC key-value result. Retries up to 3 times on transient
// errors.
func httpGetWithRevision(t *testing.T, ca *testCA, port int, key string) kvResult {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/kv/%s?revision=true", port, key)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, err := client.Get(url)
		if err != nil {
			lastErr = err
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpGetWithRevision %s: status %d, body: %s", key, resp.StatusCode, body)
		}
		var result kvResult
		if decErr := json.NewDecoder(resp.Body).Decode(&result); decErr != nil {
			t.Fatalf("httpGetWithRevision: decode: %v", decErr)
		}
		return result
	}
	t.Fatalf("httpGetWithRevision: %v (after %d attempts)", lastErr, maxRetries)
	return kvResult{}
}

// ---------------------------------------------------------------------------
// Lease helpers
// ---------------------------------------------------------------------------

// leaseResult is the JSON representation of a lease.
type leaseResult struct {
	ID           int64    `json:"id"`
	TTL          int64    `json:"ttl"`
	GrantedTTL   int64    `json:"granted_ttl"`
	RemainingTTL int64    `json:"remaining_ttl"`
	Keys         []string `json:"keys"`
}

// leasesResult is the JSON payload returned by GET /lease/list.
type leasesResult struct {
	Leases []leaseResult `json:"leases"`
}

// httpLeaseGrant sends a POST request to /lease/grant with the given TTL
// and returns the lease result. Retries up to 3 times on transient errors.
func httpLeaseGrant(t *testing.T, ca *testCA, port int, ttl int64) leaseResult {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/lease/grant", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	payload := struct {
		TTL int64 `json:"ttl"`
	}{TTL: ttl}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("httpLeaseGrant: marshal: %v", err)
	}
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, doErr := client.Post(url, "application/json", bytes.NewReader(body))
		if doErr != nil {
			lastErr = doErr
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			respBody, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpLeaseGrant: status %d, body: %s", resp.StatusCode, respBody)
		}
		var result leaseResult
		if decErr := json.NewDecoder(resp.Body).Decode(&result); decErr != nil {
			t.Fatalf("httpLeaseGrant: decode: %v", decErr)
		}
		return result
	}
	t.Fatalf("httpLeaseGrant: %v (after %d attempts)", lastErr, maxRetries)
	return leaseResult{}
}

// httpLeaseRevoke sends a POST request to /lease/revoke with the given
// lease ID. Retries up to 3 times on transient errors.
func httpLeaseRevoke(t *testing.T, ca *testCA, port int, leaseID int64) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/lease/revoke", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	payload := struct {
		LeaseID int64 `json:"lease_id"`
	}{LeaseID: leaseID}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("httpLeaseRevoke: marshal: %v", err)
	}
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, doErr := client.Post(url, "application/json", bytes.NewReader(body))
		if doErr != nil {
			lastErr = doErr
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			respBody, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpLeaseRevoke: status %d, body: %s", resp.StatusCode, respBody)
		}
		io.ReadAll(resp.Body)
		return
	}
	t.Fatalf("httpLeaseRevoke: %v (after %d attempts)", lastErr, maxRetries)
}

// httpLeaseKeepAlive sends a POST request to /lease/keepalive with the given
// lease ID and returns the refreshed lease result. Retries up to 3 times on
// transient errors.
func httpLeaseKeepAlive(t *testing.T, ca *testCA, port int, leaseID int64) leaseResult {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/lease/keepalive", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	payload := struct {
		LeaseID int64 `json:"lease_id"`
	}{LeaseID: leaseID}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("httpLeaseKeepAlive: marshal: %v", err)
	}
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, doErr := client.Post(url, "application/json", bytes.NewReader(body))
		if doErr != nil {
			lastErr = doErr
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			respBody, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpLeaseKeepAlive: status %d, body: %s", resp.StatusCode, respBody)
		}
		var result leaseResult
		if decErr := json.NewDecoder(resp.Body).Decode(&result); decErr != nil {
			t.Fatalf("httpLeaseKeepAlive: decode: %v", decErr)
		}
		return result
	}
	t.Fatalf("httpLeaseKeepAlive: %v (after %d attempts)", lastErr, maxRetries)
	return leaseResult{}
}

// httpLeaseTTL sends a GET request to /lease/ttl?lease_id=N and returns the
// lease with its remaining TTL. Retries up to 3 times on transient errors.
func httpLeaseTTL(t *testing.T, ca *testCA, port int, leaseID int64) leaseResult {
	t.Helper()
	result, err := httpLeaseTTLOrUnconfirmed(t, ca, port, leaseID)
	if err != nil {
		t.Fatalf("httpLeaseTTL: %v", err)
	}
	return result
}

// sealUnconfirmedError is the documented retryable refusal a node answers
// with while it cannot confirm the cluster seal state, returned as an error
// so a polling condition can retry it.
type sealUnconfirmedError struct {
	Port int
	Body string
}

func (e *sealUnconfirmedError) Error() string {
	return fmt.Sprintf("port %d refused with %s: %s", e.Port, replicaforward.ReasonSealStateUnconfirmed, e.Body)
}

// httpLeaseTTLOrUnconfirmed is httpLeaseTTL for a polling condition: a 503
// whose code field is exactly SEAL_STATE_UNCONFIRMED comes back as a
// *sealUnconfirmedError; any other non-200 still fails the test at once.
func httpLeaseTTLOrUnconfirmed(t *testing.T, ca *testCA, port int, leaseID int64) (leaseResult, error) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/lease/ttl?lease_id=%d", port, leaseID)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, err := client.Get(url)
		if err != nil {
			lastErr = err
			continue
		}
		result, err := classifyLeaseTTLResponse(port, resp)
		_ = resp.Body.Close()
		if unconfirmed := (*sealUnconfirmedError)(nil); errors.As(err, &unconfirmed) {
			return leaseResult{}, err
		}
		if err != nil {
			t.Fatalf("%v", err)
		}
		return result, nil
	}
	t.Fatalf("httpLeaseTTL: %v (after %d attempts)", lastErr, maxRetries)
	return leaseResult{}, nil
}

// classifyLeaseTTLResponse decodes a /lease/ttl response. A 503 whose JSON
// code is replicaforward.ReasonSealStateUnconfirmed comes back as
// *sealUnconfirmedError, which callers may retry; every other non-200 status
// and an undecodable 200 body come back as a plain error the caller must
// treat as fatal.
func classifyLeaseTTLResponse(port int, resp *http.Response) (leaseResult, error) {
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode == http.StatusServiceUnavailable {
			var refusal struct {
				Code string `json:"code"`
			}
			if json.Unmarshal(body, &refusal) == nil && refusal.Code == replicaforward.ReasonSealStateUnconfirmed {
				return leaseResult{}, &sealUnconfirmedError{Port: port, Body: string(body)}
			}
		}
		return leaseResult{}, fmt.Errorf("httpLeaseTTL: status %d, body: %s", resp.StatusCode, body)
	}
	var result leaseResult
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return leaseResult{}, fmt.Errorf("httpLeaseTTL: decode: %w", err)
	}
	return result, nil
}

// httpLeaseList sends a GET request to /lease/list and returns all active
// leases. Retries up to 3 times on transient errors.
func httpLeaseList(t *testing.T, ca *testCA, port int) []leaseResult {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/lease/list", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, err := client.Get(url)
		if err != nil {
			lastErr = err
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpLeaseList: status %d, body: %s", resp.StatusCode, body)
		}
		var result leasesResult
		if decErr := json.NewDecoder(resp.Body).Decode(&result); decErr != nil {
			t.Fatalf("httpLeaseList: decode: %v", decErr)
		}
		return result.Leases
	}
	t.Fatalf("httpLeaseList: %v (after %d attempts)", lastErr, maxRetries)
	return nil
}

// ---------------------------------------------------------------------------
// Time Series helpers
// ---------------------------------------------------------------------------

// tsDataPoint is the JSON representation of a time-series data point.
type tsDataPoint struct {
	Metric    string            `json:"metric"`
	Value     float64           `json:"value"`
	Timestamp int64             `json:"timestamp"`
	Tags      map[string]string `json:"tags,omitempty"`
}

// tsQueryResult is the JSON payload returned by GET /ts/query.
type tsQueryResult struct {
	Points []tsDataPoint `json:"points"`
}

// tsMetricsResult is the JSON payload returned by GET /ts/metrics.
type tsMetricsResult struct {
	Metrics []string `json:"metrics"`
}

// tsAggResult is the JSON representation of an aggregation result bucket.
type tsAggResult struct {
	Timestamp int64   `json:"timestamp"`
	Value     float64 `json:"value"`
	Count     int64   `json:"count"`
}

// tsAggregateResult is the JSON payload returned by GET /ts/aggregate.
type tsAggregateResult struct {
	Results []tsAggResult `json:"results"`
}

// httpTSWritePoint sends a POST request to /ts/write to store a single
// time-series data point. The timestamp is set to the current time in
// nanoseconds. Retries up to 3 times on transient errors.
func httpTSWritePoint(t *testing.T, ca *testCA, port int, metric string, value float64, tags map[string]string) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/ts/write", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	payload := struct {
		Metric    string            `json:"metric"`
		Value     float64           `json:"value"`
		Timestamp int64             `json:"timestamp"`
		Tags      map[string]string `json:"tags,omitempty"`
	}{
		Metric:    metric,
		Value:     value,
		Timestamp: time.Now().UnixNano(),
		Tags:      tags,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("httpTSWritePoint: marshal: %v", err)
	}
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, doErr := client.Post(url, "application/json", bytes.NewReader(body))
		if doErr != nil {
			lastErr = doErr
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			respBody, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpTSWritePoint: status %d, body: %s", resp.StatusCode, respBody)
		}
		io.ReadAll(resp.Body)
		return
	}
	t.Fatalf("httpTSWritePoint: %v (after %d attempts)", lastErr, maxRetries)
}

// httpTSQuery sends a GET request to /ts/query with the given metric name
// and time range (nanoseconds) and returns the data points. Retries up to
// 3 times on transient errors.
func httpTSQuery(t *testing.T, ca *testCA, port int, metric string, startNs, endNs int64) []tsDataPoint {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/ts/query?metric=%s&start_ns=%d&end_ns=%d",
		port, metric, startNs, endNs)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, err := client.Get(url)
		if err != nil {
			lastErr = err
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpTSQuery: status %d, body: %s", resp.StatusCode, body)
		}
		var result tsQueryResult
		if decErr := json.NewDecoder(resp.Body).Decode(&result); decErr != nil {
			t.Fatalf("httpTSQuery: decode: %v", decErr)
		}
		return result.Points
	}
	t.Fatalf("httpTSQuery: %v (after %d attempts)", lastErr, maxRetries)
	return nil
}

// httpTSListMetrics sends a GET request to /ts/metrics and returns the list
// of available metric names. Retries up to 3 times on transient errors.
func httpTSListMetrics(t *testing.T, ca *testCA, port int) []string {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/ts/metrics", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, err := client.Get(url)
		if err != nil {
			lastErr = err
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpTSListMetrics: status %d, body: %s", resp.StatusCode, body)
		}
		var result tsMetricsResult
		if decErr := json.NewDecoder(resp.Body).Decode(&result); decErr != nil {
			t.Fatalf("httpTSListMetrics: decode: %v", decErr)
		}
		return result.Metrics
	}
	t.Fatalf("httpTSListMetrics: %v (after %d attempts)", lastErr, maxRetries)
	return nil
}

// httpTSDeleteSeries sends a DELETE request to /ts/series/{metric} to remove
// all data for the given metric. Retries up to 3 times on transient errors.
func httpTSDeleteSeries(t *testing.T, ca *testCA, port int, metric string) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/ts/series/%s", port, metric)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		req, reqErr := http.NewRequest(http.MethodDelete, url, nil)
		if reqErr != nil {
			t.Fatalf("httpTSDeleteSeries: new request: %v", reqErr)
		}
		resp, doErr := client.Do(req)
		if doErr != nil {
			lastErr = doErr
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			respBody, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpTSDeleteSeries: status %d, body: %s", resp.StatusCode, respBody)
		}
		io.ReadAll(resp.Body)
		return
	}
	t.Fatalf("httpTSDeleteSeries: %v (after %d attempts)", lastErr, maxRetries)
}

// httpTSAggregate sends a GET request to /ts/aggregate with the given
// parameters and returns the aggregation results. Retries up to 3 times
// on transient errors.
func httpTSAggregate(t *testing.T, ca *testCA, port int, metric string, startNs, endNs int64, fn string, intervalNs int64) []tsAggResult {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/ts/aggregate?metric=%s&start_ns=%d&end_ns=%d&function=%s&interval_ns=%d",
		port, metric, startNs, endNs, fn, intervalNs)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, err := client.Get(url)
		if err != nil {
			lastErr = err
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpTSAggregate: status %d, body: %s", resp.StatusCode, body)
		}
		var result tsAggregateResult
		if decErr := json.NewDecoder(resp.Body).Decode(&result); decErr != nil {
			t.Fatalf("httpTSAggregate: decode: %v", decErr)
		}
		return result.Results
	}
	t.Fatalf("httpTSAggregate: %v (after %d attempts)", lastErr, maxRetries)
	return nil
}

// ---------------------------------------------------------------------------
// Index helpers
// ---------------------------------------------------------------------------

// indexQueryResult is the JSON payload returned by GET /index/query.
type indexQueryResult struct {
	Keys []string `json:"keys"`
}

// httpIndexCreate sends a POST request to /index/create to create a new
// secondary index. Retries up to 3 times on transient errors.
func httpIndexCreate(t *testing.T, ca *testCA, port int, name, fieldName string) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/index/create", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	payload := struct {
		Name      string `json:"name"`
		FieldName string `json:"field_name"`
	}{Name: name, FieldName: fieldName}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("httpIndexCreate: marshal: %v", err)
	}
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, doErr := client.Post(url, "application/json", bytes.NewReader(body))
		if doErr != nil {
			lastErr = doErr
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			respBody, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpIndexCreate: status %d, body: %s", resp.StatusCode, respBody)
		}
		io.ReadAll(resp.Body)
		return
	}
	t.Fatalf("httpIndexCreate: %v (after %d attempts)", lastErr, maxRetries)
}

// httpIndexDrop sends a POST request to /index/drop to remove a secondary
// index by name. Retries up to 3 times on transient errors.
func httpIndexDrop(t *testing.T, ca *testCA, port int, name string) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/index/drop", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	payload := struct {
		Name string `json:"name"`
	}{Name: name}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("httpIndexDrop: marshal: %v", err)
	}
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, doErr := client.Post(url, "application/json", bytes.NewReader(body))
		if doErr != nil {
			lastErr = doErr
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			respBody, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpIndexDrop: status %d, body: %s", resp.StatusCode, respBody)
		}
		io.ReadAll(resp.Body)
		return
	}
	t.Fatalf("httpIndexDrop: %v (after %d attempts)", lastErr, maxRetries)
}

// httpIndexQuery sends a GET request to /index/query with the given index
// name and value, and returns the matching entity IDs. Retries up to 3 times
// on transient errors.
func httpIndexQuery(t *testing.T, ca *testCA, port int, indexName, value string) []string {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/index/query?index_name=%s&value=%s",
		port, indexName, value)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, err := client.Get(url)
		if err != nil {
			lastErr = err
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpIndexQuery: status %d, body: %s", resp.StatusCode, body)
		}
		var result indexQueryResult
		if decErr := json.NewDecoder(resp.Body).Decode(&result); decErr != nil {
			t.Fatalf("httpIndexQuery: decode: %v", decErr)
		}
		return result.Keys
	}
	t.Fatalf("httpIndexQuery: %v (after %d attempts)", lastErr, maxRetries)
	return nil
}

// ---------------------------------------------------------------------------
// Vector helpers
// ---------------------------------------------------------------------------

// vectorSearchResult is the JSON representation of a vector search result.
type vectorSearchResult struct {
	ID       uint64                 `json:"id"`
	Score    float32                `json:"score"`
	Vector   []float32              `json:"vector,omitempty"`
	Metadata map[string]interface{} `json:"metadata,omitempty"`
	Distance float32                `json:"distance"`
	Rank     int                    `json:"rank"`
}

// vectorSearchResponse is the JSON payload returned by POST /vector/search/similar.
type vectorSearchResponse struct {
	Results       []vectorSearchResult `json:"results"`
	Timestamp     int64                `json:"timestamp"`
	QueryDuration int64                `json:"query_duration"`
}

// vectorDataResult is the JSON representation of a single stored vector.
type vectorDataResult struct {
	ID        uint64                 `json:"id"`
	Vector    []float32              `json:"vector"`
	Metadata  map[string]interface{} `json:"metadata,omitempty"`
	Version   uint64                 `json:"version"`
	CreatedAt int64                  `json:"created_at"`
	UpdatedAt int64                  `json:"updated_at"`
}

// vectorListNSResponse is the JSON payload returned by GET /vector/namespaces.
type vectorListNSResponse struct {
	Namespaces []vectorNamespaceInfo `json:"namespaces"`
	TotalCount int                   `json:"total_count"`
	Timestamp  int64                 `json:"timestamp"`
}

// vectorNamespaceInfo is the JSON representation of namespace info in lists.
type vectorNamespaceInfo struct {
	Namespace      string            `json:"namespace"`
	Dimension      uint32            `json:"dimension"`
	VectorCount    uint64            `json:"vector_count"`
	DistanceMetric string            `json:"distance_metric"`
	IndexType      string            `json:"index_type"`
	IndexConfig    map[string]string `json:"index_config,omitempty"`
	CreatedAt      int64             `json:"created_at"`
	UpdatedAt      int64             `json:"updated_at"`
}

// httpVectorCreateNS sends a POST request to /vector/namespace to create a
// new vector namespace. Retries up to 3 times on transient errors.
func httpVectorCreateNS(t *testing.T, ca *testCA, port int, namespace string, dimension int, metric string) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/vector/namespace", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	payload := struct {
		Namespace      string `json:"namespace"`
		Dimension      uint32 `json:"dimension"`
		DistanceMetric string `json:"distance_metric"`
	}{
		Namespace:      namespace,
		Dimension:      uint32(dimension),
		DistanceMetric: metric,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("httpVectorCreateNS: marshal: %v", err)
	}
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, doErr := client.Post(url, "application/json", bytes.NewReader(body))
		if doErr != nil {
			lastErr = doErr
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			respBody, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpVectorCreateNS: status %d, body: %s", resp.StatusCode, respBody)
		}
		io.ReadAll(resp.Body)
		return
	}
	t.Fatalf("httpVectorCreateNS: %v (after %d attempts)", lastErr, maxRetries)
}

// httpVectorDeleteNS sends a POST request to /vector/namespace/delete to
// remove a vector namespace and all its vectors. Retries up to 3 times on
// transient errors.
func httpVectorDeleteNS(t *testing.T, ca *testCA, port int, namespace string) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/vector/namespace/delete", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	payload := struct {
		Namespace string `json:"namespace"`
	}{Namespace: namespace}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("httpVectorDeleteNS: marshal: %v", err)
	}
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, doErr := client.Post(url, "application/json", bytes.NewReader(body))
		if doErr != nil {
			lastErr = doErr
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			respBody, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpVectorDeleteNS: status %d, body: %s", resp.StatusCode, respBody)
		}
		io.ReadAll(resp.Body)
		return
	}
	t.Fatalf("httpVectorDeleteNS: %v (after %d attempts)", lastErr, maxRetries)
}

// httpVectorUpsert sends a POST request to /vector/upsert to insert or
// update a vector in the given namespace. Retries up to 3 times on transient
// errors.
func httpVectorUpsert(t *testing.T, ca *testCA, port int, namespace string, id uint64, vector []float32, metadata map[string]interface{}) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/vector/upsert", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	payload := struct {
		Namespace string                 `json:"namespace"`
		ID        uint64                 `json:"id"`
		Vector    []float32              `json:"vector"`
		Metadata  map[string]interface{} `json:"metadata,omitempty"`
	}{
		Namespace: namespace,
		ID:        id,
		Vector:    vector,
		Metadata:  metadata,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("httpVectorUpsert: marshal: %v", err)
	}
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, doErr := client.Post(url, "application/json", bytes.NewReader(body))
		if doErr != nil {
			lastErr = doErr
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			respBody, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpVectorUpsert: status %d, body: %s", resp.StatusCode, respBody)
		}
		io.ReadAll(resp.Body)
		return
	}
	t.Fatalf("httpVectorUpsert: %v (after %d attempts)", lastErr, maxRetries)
}

// httpVectorSearch sends a POST request to /vector/search/similar to perform
// a k-nearest-neighbor search and returns the results. Retries up to 3 times
// on transient errors.
func httpVectorSearch(t *testing.T, ca *testCA, port int, namespace string, vector []float32, topK int) []vectorSearchResult {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/vector/search/similar", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	payload := struct {
		Namespace   string    `json:"namespace"`
		QueryVector []float32 `json:"query_vector"`
		K           int       `json:"k"`
	}{
		Namespace:   namespace,
		QueryVector: vector,
		K:           topK,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("httpVectorSearch: marshal: %v", err)
	}
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, doErr := client.Post(url, "application/json", bytes.NewReader(body))
		if doErr != nil {
			lastErr = doErr
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			respBody, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpVectorSearch: status %d, body: %s", resp.StatusCode, respBody)
		}
		var result vectorSearchResponse
		if decErr := json.NewDecoder(resp.Body).Decode(&result); decErr != nil {
			t.Fatalf("httpVectorSearch: decode: %v", decErr)
		}
		return result.Results
	}
	t.Fatalf("httpVectorSearch: %v (after %d attempts)", lastErr, maxRetries)
	return nil
}

// httpVectorGet sends a GET request to /vector/get?namespace=N&id=I and
// returns the stored vector data. Retries up to 3 times on transient errors.
func httpVectorGet(t *testing.T, ca *testCA, port int, namespace string, id uint64) vectorDataResult {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/vector/get?namespace=%s&id=%d", port, namespace, id)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, err := client.Get(url)
		if err != nil {
			lastErr = err
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpVectorGet: status %d, body: %s", resp.StatusCode, body)
		}
		var result vectorDataResult
		if decErr := json.NewDecoder(resp.Body).Decode(&result); decErr != nil {
			t.Fatalf("httpVectorGet: decode: %v", decErr)
		}
		return result
	}
	t.Fatalf("httpVectorGet: %v (after %d attempts)", lastErr, maxRetries)
	return vectorDataResult{}
}

// httpVectorDeleteVec sends a POST request to /vector/batch/delete to remove
// vectors by their IDs from the given namespace. Retries up to 3 times on
// transient errors.
func httpVectorDeleteVec(t *testing.T, ca *testCA, port int, namespace string, ids []uint64) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/vector/batch/delete", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	payload := struct {
		Namespace string   `json:"namespace"`
		IDs       []uint64 `json:"ids"`
	}{
		Namespace: namespace,
		IDs:       ids,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("httpVectorDeleteVec: marshal: %v", err)
	}
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, doErr := client.Post(url, "application/json", bytes.NewReader(body))
		if doErr != nil {
			lastErr = doErr
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			respBody, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpVectorDeleteVec: status %d, body: %s", resp.StatusCode, respBody)
		}
		io.ReadAll(resp.Body)
		return
	}
	t.Fatalf("httpVectorDeleteVec: %v (after %d attempts)", lastErr, maxRetries)
}

// httpVectorListNS sends a GET request to /vector/namespaces and returns the
// list of namespace names. Retries up to 3 times on transient errors.
func httpVectorListNS(t *testing.T, ca *testCA, port int) []string {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/vector/namespaces", port)
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	const maxRetries = 3
	var lastErr error
	for range pollAttempts(maxRetries, transportRetryInterval) {
		resp, err := client.Get(url)
		if err != nil {
			lastErr = err
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("httpVectorListNS: status %d, body: %s", resp.StatusCode, body)
		}
		var result vectorListNSResponse
		if decErr := json.NewDecoder(resp.Body).Decode(&result); decErr != nil {
			t.Fatalf("httpVectorListNS: decode: %v", decErr)
		}
		names := make([]string, len(result.Namespaces))
		for i, ns := range result.Namespaces {
			names[i] = ns.Namespace
		}
		return names
	}
	t.Fatalf("httpVectorListNS: %v (after %d attempts)", lastErr, maxRetries)
	return nil
}

// ---------------------------------------------------------------------------
// Phase 4c (IsolationRaft) helpers
// ---------------------------------------------------------------------------

// generateNodeCertWithSPIFFE creates a leaf certificate signed by this CA
// with a SPIFFE URI SAN of the form spiffe://<trustDomain>/node/<raftAddr>.
// This is required for Phase 4c-1c cluster key delivery: the sender's
// fetchNodeKey verifies the recipient certificate carries the SPIFFE SAN and
// rejects the transfer when it is absent (ErrRecipientUntrusted).
func (ca *testCA) generateNodeCertWithSPIFFE(t *testing.T, raftAddr, trustDomain string) (certPath, keyPath string) {
	t.Helper()
	ca.useClusterTrustDomain(t, trustDomain)
	kp := ca.issue(t, t.TempDir(),
		qrdbdharness.WithSubject("test-node", ""),
		qrdbdharness.WithServerAuth(),
		qrdbdharness.WithSPIFFEID(trustDomain, "node/"+raftAddr),
	)
	return kp.CertPath, kp.KeyPath
}

// generateClientCertForTenant creates a client certificate signed by this CA
// with CN=admin and OU=<tenantID>. The mTLS authenticator derives the caller
// identity from the certificate fields: OU becomes the tenant ID and CN
// becomes the username. This cert is used to invoke tenant-scoped REST
// endpoints (e.g. POST /v1/databases) as the given tenant.
func (ca *testCA) generateClientCertForTenant(t *testing.T, tenantID string) (certPath, keyPath string) {
	t.Helper()
	kp := ca.issue(t, t.TempDir(), qrdbdharness.WithSubject(adminUser, tenantID))
	return kp.CertPath, kp.KeyPath
}

// mtlsHTTPClientFromFiles creates an mTLS HTTP client using cert/key PEM
// files rather than generating an in-memory admin cert. Use this when a test
// needs a non-system-tenant identity (e.g. OU=t1 for IsolationRaft flows).
func mtlsHTTPClientFromFiles(t *testing.T, ca *testCA, certPath, keyPath string, timeout time.Duration) *http.Client {
	t.Helper()

	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		t.Fatalf("mtlsHTTPClientFromFiles: load key pair: %v", err)
	}
	return qrdbdharness.HTTPSClient(ca.Pool, &cert, timeout)
}

// writeIsolationRaftConfig writes a minimal qrdbd YAML configuration file
// that enables IsolationRaft tenant databases. It sets:
//   - seal.enabled: true with passphrase strategy (required for barrier-isolated
//     tenants; the sealed-window phase must be driven through init/unseal before
//     the full server starts — see initAndUnsealBarrier)
//   - storage.volume_pools with the given volumePoolDir as the sole path
//   - tenant.default_entitlements allowing raft isolation + dedicated raft
//   - system-managed barriers
//   - tenant.default_quotas with unlimited databases/raft-groups/replicas
//   - auth.peer_admin_urls mapping each peer's Raft address to its admin HTTPS
//     URL (required for Phase 4c-1c key delivery in single-host test clusters
//     where each node uses a distinct admin port)
//
// peerAdminURLs maps raftAddr (e.g. "127.0.0.1:24576") to adminURL (e.g.
// "https://127.0.0.1:24579"). Pass nil to omit the mapping (uses fallback).
//
// Returns the path to the written config file.
func writeIsolationRaftConfig(t *testing.T, volumePoolDir string, peerAdminURLs map[string]string) string {
	t.Helper()
	return writeIsolationRaftConfigWithPolicy(t, volumePoolDir, peerAdminURLs, "")
}

// writeIsolationRaftConfigWithPolicy is writeIsolationRaftConfig with the
// cluster isolation floor (tenant.isolation_policy) set to policy; an empty
// policy leaves the key out.
func writeIsolationRaftConfigWithPolicy(t *testing.T, volumePoolDir string, peerAdminURLs map[string]string, policy string) string {
	t.Helper()

	policySection := ""
	if policy != "" {
		policySection = fmt.Sprintf("  isolation_policy: %s\n", policy)
	}

	// Build the peer_admin_urls YAML block as a list of {raft_addr, admin_url}
	// structs. A list is required because Viper uses "." as its internal key
	// delimiter, which causes dotted IP addresses used as YAML map keys to be
	// parsed as nested path components and decoded incorrectly.
	peerAdminSection := ""
	if len(peerAdminURLs) > 0 {
		lines := "  peer_admin_urls:\n"
		for raftAddr, adminURL := range peerAdminURLs {
			lines += fmt.Sprintf("    - raft_addr: %q\n      admin_url: %q\n", raftAddr, adminURL)
		}
		peerAdminSection = "auth:\n" + lines
	}

	yaml := fmt.Sprintf(`seal:
  enabled: true
  strategy: passphrase
storage:
  volume_pools:
    - name: default
      path: %s
tenant:
%s  default_entitlements:
    allowed_isolation_modes:
      - prefix
      - raft
    allow_dedicated_raft: true
    allow_system_managed_barrier: true
    allow_dedicated_wal: true
    allowed_volume_pools:
      - default
  default_quotas:
    max_databases: -1
    max_raft_groups: -1
    max_replicas_per_group: -1
    max_total_replicas: -1
    max_dedicated_wal_groups: -1
%s`, volumePoolDir, policySection, peerAdminSection)

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "qrdbd.yaml")
	if err := os.WriteFile(cfgPath, []byte(yaml), 0600); err != nil {
		t.Fatalf("writeIsolationRaftConfig: write: %v", err)
	}
	return cfgPath
}

// waitForBarrierStatusReachable polls GET /v1/barrier/status on the given
// admin port until it answers 200 (unsealed, or sealed with its initialized
// flag) or the typed sealed refusal (503, code SEALED) of a node the cluster
// seal holds, either of which means the server is up and accepting
// requests. Uses mtlsHTTPClient because the server requires
// a client certificate for TLS even during the sealed-window phase.
func waitForBarrierStatusReachable(t *testing.T, ca *testCA, port int, timeout time.Duration) {
	t.Helper()

	rawURL := fmt.Sprintf("https://127.0.0.1:%d/v1/barrier/status", port)
	client := mtlsHTTPClient(t, ca, 5*time.Second)
	last := "no answer"
	if pollUntil(timeout, 100*time.Millisecond, func() bool {
		resp, err := client.Get(rawURL)
		if err != nil {
			last = err.Error()
			return false
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		last = fmt.Sprintf("status %d, body %q", resp.StatusCode, body)
		return resp.StatusCode == http.StatusOK || qrdbdharness.IsSealedRefusal(resp.StatusCode, body)
	}) {
		return
	}
	t.Fatalf("timed out after %v waiting for barrier status at port %d; last answer: %s", timeout, port, last)
}

// harnessSOPIN and harnessUserPIN are the PIN pair initAndUnsealBarrier
// provisions on every node it initializes. A test that drives an SO-gated
// operation (seal, rekey, recovery) on such a node presents harnessSOPIN.
const (
	harnessSOPIN   = "integration-harness-so-pin"
	harnessUserPIN = "integration-harness-user-pin"
)

// initAndUnsealBarrier brings up the system barrier on the given admin port
// and returns this CA's one shared bootstrap admin identity's certificate
// and key paths (see adminIdentity). "qrdb init" is the only system
// bootstrap (go-qrdb#548): this calls POST /v1/ceremony/initialize, which
// brings the barrier up itself (secret, when passphrase is non-empty -- the
// daemon's own seal.strategy YAML decides whether one is required, exactly
// as it always has) in the same request that runs the ceremony. The admin
// credential is bring-your-own-certificate: adminIdentity's cert, the SAME
// one mtlsHTTPClient presents and generateAdminClientCert's callers hold a
// path to, rather than generated. That matters most for a multi-node
// cluster, where each node runs its own independent, local ceremony during
// its own sealed window (since each node's barrier is local) -- calling
// this function once per node, all with the same ca, hands every one of
// them the identical certificate: first boot on whichever node's write
// lands first binds it, and the others' writes are idempotent no-ops, so it
// authenticates against every node once all of them have reached full
// boot. The sealed-window server (which starts before the Raft host when
// seal.enabled=true) accepts this call without RBAC because auth
// middleware is absent there — the SO/user PIN pair is this helper's own
// fixed constant, not a caller-supplied secret, because no caller in this
// package asserts on it.
func initAndUnsealBarrier(t *testing.T, ca *testCA, port int, passphrase string) (certPath, keyPath string) {
	t.Helper()
	return initAndUnsealBarrierWith(t, ca, port, passphrase, nil)
}

// initAndUnsealBarrierWith is initAndUnsealBarrier with extra
// CeremonyInitializeRequest fields, such as the system SO a strict
// separation node names (startMultiProtocolNodeWithConfig).
func initAndUnsealBarrierWith(t *testing.T, ca *testCA, port int, passphrase string, extra map[string]any) (certPath, keyPath string) {
	t.Helper()
	return initAndUnsealBarrierCeremony(t, ca, port, passphrase, extra, true)
}

// initAndUnsealBarrierWithoutSO runs the first-boot ceremony with no
// security officer at all: no so_username/so_cert_pem field reaches
// /v1/ceremony/initialize, so the node boots with no SO holder (docs/SPEC.md:
// the SO is optional in both postures). extra must not name an SO.
func initAndUnsealBarrierWithoutSO(t *testing.T, ca *testCA, port int, passphrase string, extra map[string]any) (certPath, keyPath string) {
	t.Helper()
	for _, k := range []string{"so_username", "so_cert_pem"} {
		if _, named := extra[k]; named {
			t.Fatalf("initAndUnsealBarrierWithoutSO: extra names %q; the no-SO ceremony must carry no SO field", k)
		}
	}
	return initAndUnsealBarrierCeremony(t, ca, port, passphrase, extra, false)
}

// initAndUnsealBarrierCeremony is the shared body of initAndUnsealBarrierWith
// and initAndUnsealBarrierWithoutSO. enrollSO is the explicit choice: when it
// is true and extra names no SO, the harness's default system SO
// (systemSOFields) is enrolled; when it is false no SO field is sent.
func initAndUnsealBarrierCeremony(t *testing.T, ca *testCA, port int, passphrase string, extra map[string]any, enrollSO bool) (certPath, keyPath string) {
	t.Helper()

	_, certPath, keyPath = ca.adminIdentity(t, t.TempDir())
	adminCertPEM, err := os.ReadFile(certPath)
	if err != nil {
		t.Fatalf("initAndUnsealBarrier: read %s: %v", certPath, err)
	}

	fields := map[string]any{
		"so_pin":         harnessSOPIN,
		"user_pin":       harnessUserPIN,
		"admin_cert_pem": string(adminCertPEM),
		// []byte, not the bare string: CeremonyInitializeRequest.Secret is
		// []byte (go-qrdb#560 review item 7), and encoding/json renders a
		// []byte as base64 on marshal -- the wire shape the REST decoder on
		// the other end expects, matching every other "secret" literal in
		// this package (cluster_seal_test.go, enable_encryption_test.go,
		// etc.). A bare string marshals as plain JSON text instead, which
		// is not valid base64 and the decoder rejects.
		"secret": []byte(passphrase),
	}
	if _, named := extra["so_username"]; enrollSO && !named {
		for k, v := range systemSOFields(t, ca) {
			fields[k] = v
		}
	}
	for k, v := range extra {
		fields[k] = v
	}
	body, err := json.Marshal(fields)
	if err != nil {
		t.Fatalf("initAndUnsealBarrier: marshal: %v", err)
	}

	url := fmt.Sprintf("https://127.0.0.1:%d/v1/ceremony/initialize", port)
	statusClient := mtlsHTTPClient(t, ca, 5*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), barrierBootTimeout)
	defer cancel()
	// No per-request timeout shorter than the budget: the ceremony derives
	// keys and runs well past ten seconds on a loaded runner, and a client
	// that gives up early cannot just retry. The server finishes the
	// ceremony anyway, unseals the barrier and tears the sealed-window
	// listener down, so every retry is refused until the full server is up.
	client := mtlsHTTPClient(t, ca, barrierBootTimeout)
	var lastErr error
	for ctx.Err() == nil {
		req, reqErr := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
		if reqErr != nil {
			t.Fatalf("initAndUnsealBarrier: build request: %v", reqErr)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, postErr := client.Do(req)
		if postErr == nil {
			respBody, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode < 300 {
				return certPath, keyPath
			}
			// A retry after the ceremony already completed on this node
			// (e.g. a second call racing the same node) is the same fact as
			// success for this helper's purpose: the barrier is unsealed and
			// an admin is bound either way.
			if bytes.Contains(respBody, []byte("already")) {
				return certPath, keyPath
			}
			lastErr = fmt.Errorf("status %d, body: %s", resp.StatusCode, respBody)
		} else {
			lastErr = postErr
		}
		// The condition is the barrier's state, not the POST's reply: a
		// ceremony whose reply was lost (the listener closing under it, or a
		// node that was not listening yet) is settled by what the node
		// reports, on whichever listener is serving the port by then.
		if barrierUnsealedOn(ctx, statusClient, port) {
			return certPath, keyPath
		}
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
	t.Fatalf("ceremony initialize on port %d never unsealed the barrier within %v: %v", port, barrierBootTimeout, lastErr)
	return "", ""
}

// barrierBootTimeout bounds initAndUnsealBarrier end to end. It is the
// budget the cluster tests give a node to reach its sealed window
// (waitForBarrierStatusReachable) and its full boot (waitForAdmin), because
// the ceremony spans both: the sealed-window listener serves it, and once it
// unseals the barrier its outcome is visible only on the full server.
const barrierBootTimeout = 90 * time.Second

// barrierUnsealedOn reports whether the node on the given admin port answers
// GET /v1/barrier/status with sealed=false. Any other outcome -- no listener,
// a listener mid-teardown, a full server that does not yet authenticate the
// bootstrap admin, or a barrier still sealed -- is false.
func barrierUnsealedOn(ctx context.Context, client *http.Client, port int) bool {
	rawURL := fmt.Sprintf("https://127.0.0.1:%d/v1/barrier/status", port)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return false
	}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false
	}
	var status struct {
		Sealed *bool `json:"sealed"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&status); err != nil || status.Sealed == nil {
		return false
	}
	return !*status.Sealed
}

// bootstrapNodes takes freshly started "none"-strategy nodes through their
// first boot. A node started without --auth-enabled=false comes up in the
// sealed window, and "qrdb init" is the only system bootstrap (go-qrdb#548),
// so each node in adminPorts waits for its sealed-window listener and then
// runs the ceremony through initAndUnsealBarrier. The nodes run in parallel
// because each node's system barrier is local and a cluster's first boot
// needs every member's Raft host up; all of them receive this CA's one shared
// bootstrap admin certificate, which the first node to finish first boot binds.
func bootstrapNodes(t *testing.T, ca *testCA, adminPorts ...int) {
	t.Helper()
	forEachPort(adminPorts, func(port int) {
		waitForBarrierStatusReachable(t, ca, port, 90*time.Second)
		initAndUnsealBarrier(t, ca, port, "")
	})
}

// waitForNodesSelfUnsealed waits, in parallel for the same reason
// bootstrapNodes is, until restarted "none"-strategy nodes whose barrier
// state survived the restart report their barrier unsealed. Such a node
// unseals itself at boot (docs/barrier-seal/cli.md), so no unseal is sent.
func waitForNodesSelfUnsealed(t *testing.T, ca *testCA, adminPorts ...int) {
	t.Helper()
	forEachPort(adminPorts, func(port int) {
		waitForSelfUnsealed(t, ca, port)
	})
}

// createBoundUser creates a user through POST /users with client and then
// enrols the certificate at certPath as that user's mTLS binding through
// POST /users/{id}/cert-bindings. auth.mtls_binding_policy defaults to
// "required", so a CA-issued certificate naming a user authenticates as that
// user only once an administrator has bound it; this is the enrolment an
// operator performs for every non-bootstrap identity. It returns the new
// user's ID.
//
// A loaded node may refuse the create with 503 or 504 after it has already
// committed it, so the retry is idempotent: a 409 that follows a refusal is
// this helper's own earlier write, read back by username, never a fresh
// create. A 409 on the first attempt is still a failure.
func createBoundUser(t *testing.T, client *http.Client, port int, fields map[string]any, certPath string) uint64 {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/users", port)
	refused := false
	var body []byte
	var status int
	pollUntil(retryableCreateWindow, 250*time.Millisecond, func() bool {
		body, status = iraftAPIPost(t, client, url, fields)
		if !retryableStatus(status) {
			return true
		}
		refused = true
		t.Logf("createBoundUser: POST %s refused for now (%d), retrying: %s", url, status, body)
		return false
	})
	switch {
	case status == http.StatusCreated || status == http.StatusOK:
		var created transport.User
		if err := json.Unmarshal(body, &created); err != nil || created.ID == 0 {
			t.Fatalf("createBoundUser: decode user: %v body=%s", err, body)
		}
		bindUserCert(t, client, port, created.ID, certPath)
		return created.ID
	case status == http.StatusConflict && refused:
		// A refused attempt may still have committed: a 503 says the
		// node could not confirm the write in time, not that the write
		// did not happen. The user that answers 409 is then this
		// helper's own, so read it back rather than fail.
		id := lookupUserByUsername(t, client, port, fields)
		bindUserCert(t, client, port, id, certPath)
		return id
	default:
		t.Fatalf("createBoundUser: create user: status %d, body: %s", status, body)
		return 0
	}
}

// lookupUserByUsername reads back the user createBoundUser's fields name, by
// its tenant-scoped username, and returns its ID.
func lookupUserByUsername(t *testing.T, client *http.Client, port int, fields map[string]any) uint64 {
	t.Helper()
	username, _ := fields["username"].(string)
	tenantID, _ := fields["tenant_id"].(string)
	lookup := fmt.Sprintf("https://127.0.0.1:%d/users/by-username/%s?tenantID=%s",
		port, neturl.PathEscape(username), neturl.QueryEscape(tenantID))
	var body []byte
	var status int
	pollUntil(retryableCreateWindow, 250*time.Millisecond, func() bool {
		body, status = iraftAPIGet(t, client, lookup)
		return !retryableStatus(status)
	})
	if status != http.StatusOK {
		t.Fatalf("createBoundUser: read back user %q after 409: status %d, body: %s", username, status, body)
	}
	var existing transport.User
	if err := json.Unmarshal(body, &existing); err != nil || existing.ID == 0 {
		t.Fatalf("createBoundUser: decode user %q read back: %v body=%s", username, err, body)
	}
	return existing.ID
}

// bindUserCert enrols the certificate at certPath as an mTLS binding of user
// userID through POST /users/{id}/cert-bindings, bounded by the certificate's
// own expiry. See createBoundUser.
func bindUserCert(t *testing.T, client *http.Client, port int, userID uint64, certPath string) {
	t.Helper()
	certPEM, err := os.ReadFile(certPath)
	if err != nil {
		t.Fatalf("bindUserCert: read %s: %v", certPath, err)
	}
	block, _ := pem.Decode(certPEM)
	if block == nil {
		t.Fatalf("bindUserCert: %s holds no PEM block", certPath)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("bindUserCert: parse %s: %v", certPath, err)
	}
	url := fmt.Sprintf("https://127.0.0.1:%d/users/%d/cert-bindings", port, userID)
	// AddCertBinding is idempotent for an identical binding, so a refused
	// attempt that did commit is safe to send again.
	body, status := postRetryingRetryable(t, client, url, retryableCreateWindow, map[string]any{
		"thumbprint":     user.ComputeSPKIThumbprint(cert),
		"not_after_unix": cert.NotAfter.Unix(),
	})
	if status != http.StatusOK {
		t.Fatalf("bindUserCert: bind %s to user %d: status %d, body: %s", certPath, userID, status, body)
	}
}

// forEachPort runs fn once per port, concurrently, and returns when every
// call has returned.
func forEachPort(ports []int, fn func(port int)) {
	var wg sync.WaitGroup
	for _, port := range ports {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fn(port)
		}()
	}
	wg.Wait()
}

// iraftAPIPost sends a JSON POST to the given URL using the provided client and
// body. It returns the response body bytes and status code without fataling on
// non-2xx responses, allowing callers to inspect errors.
func iraftAPIPost(t *testing.T, client *http.Client, rawURL string, body interface{}) ([]byte, int) {
	t.Helper()

	b, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("iraftAPIPost marshal: %v", err)
	}

	resp, err := client.Post(rawURL, "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatalf("iraftAPIPost %s: %v", rawURL, err)
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)
	return respBody, resp.StatusCode
}

// iraftCreateDatabase posts a database create and posts it again while the
// cluster answers 503 FEATURE_NOT_ACTIVE, until timeout. A fresh cluster
// activates its features one at a time after it reports healthy, and an
// IsolationRaft tenant's database waits for strict-isolation, which comes
// late in that order. The refusal happens before anything is created, so
// posting again is safe; any other answer is returned at once.
func iraftCreateDatabase(t *testing.T, client *http.Client, rawURL string, body interface{}, timeout time.Duration) ([]byte, int) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		respBody, status := iraftAPIPost(t, client, rawURL, body)
		notActive := status == http.StatusServiceUnavailable && bytes.Contains(respBody, []byte(`"FEATURE_NOT_ACTIVE"`))
		if !notActive || time.Now().After(deadline) {
			return respBody, status
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// createRaftTenant creates an IsolationRaft tenant with barrier_auto_unseal
// through the real tenant-onboarding API (POST /v1/tenants), which now
// requires every tenant's first admin -- admin_username plus admin_csr_pem
// or admin_cert_pem -- at creation time, not as a follow-up call. It returns
// the onboarded admin's private key alongside the response body: the system
// tenant can no longer provision records inside another tenant's IAM at all
// (owner ruling, 2026-10-01), so a caller that needs a "db-admin" role and
// bound user in the new tenant must authenticate AS this admin (see
// raftTenantAdminClient) to create them, not as the system admin.
//
// A refusal the server marks retryable is retried (postRetryingRetryable).
func createRaftTenant(t *testing.T, client *http.Client, leaderPort int, tenantID, name string) (adminKeyPEM, body []byte, status int) {
	t.Helper()

	adminKeyPEM, adminCSRPEM, err := certtest.NewCSR(tenantID + "-admin")
	if err != nil {
		t.Fatalf("createRaftTenant: certtest.NewCSR: %v", err)
	}
	body, status = postRetryingRetryable(t, tenantCreateClient(client),
		fmt.Sprintf("https://127.0.0.1:%d/v1/tenants", leaderPort), tenantCreateWindow,
		map[string]interface{}{
			"id":                  tenantID,
			"name":                name,
			"isolation_type":      "raft",
			"barrier_auto_unseal": true,
			"admin_username":      tenantID + "-admin",
			"admin_csr_pem":       string(adminCSRPEM),
		})
	return adminKeyPEM, body, status
}

// retryableCreateWindow bounds how long postRetryingRetryable retries.
const retryableCreateWindow = 60 * time.Second

// postRetryingRetryable POSTs body to rawURL and returns the first answer
// that is not the server's typed "retry": 503, a consensus group between
// leaders or a create rolled back inside the server's deadline, or 504, a
// consensus step that timed out. After retryableCreateWindow it returns the
// last retryable answer. Retrying cannot mask a create that half-happened:
// one that committed before its answer timed out, or was undone part-way and
// retired its id, answers the retry with 409.
func postRetryingRetryable(t *testing.T, client *http.Client, rawURL string, window time.Duration, body interface{}) ([]byte, int) {
	t.Helper()
	var respBody []byte
	var status int
	pollUntil(window, 250*time.Millisecond, func() bool {
		respBody, status = iraftAPIPost(t, client, rawURL, body)
		if !retryableStatus(status) {
			return true
		}
		t.Logf("POST %s refused for now (%d), retrying: %s", rawURL, status, respBody)
		return false
	})
	return respBody, status
}

// retryableStatus reports whether status is the server's typed "retry" that
// postRetryingRetryable and its SDK-level counterparts wait out: 503, a
// consensus group between leaders (pkg/api/errclass's
// NotLeaderError->Unavailable rule), or 504, a consensus step that timed out.
func retryableStatus(status int) bool {
	return status == http.StatusServiceUnavailable || status == http.StatusGatewayTimeout
}

// tenantCreateResponseBound bounds the wait for one POST /v1/tenants answer:
// the service's own onboarding deadline (service.DefaultTenantOnboardingTimeout;
// qrdbd does not override it) plus the 5 s on which the handler settles the
// onboarding's audit outcome before it answers (tenantOnboardingSettleTimeout
// in pkg/service). The server answers 503 within it, having undone the
// create; a client that gives up sooner turns that answer into a transport
// error and fails the test on a slow commit the server would have reported.
const tenantCreateResponseBound = service.DefaultTenantOnboardingTimeout + 5*time.Second

// tenantCreateWindow bounds a retried tenant create: one attempt answered
// 503 at tenantCreateResponseBound, then one more attempt with a fresh id.
const tenantCreateWindow = 2 * tenantCreateResponseBound

// tenantCreateClient returns a copy of client, sharing its transport, whose
// timeout admits the server's own tenant-create bound.
func tenantCreateClient(client *http.Client) *http.Client {
	c := *client
	c.Timeout = max(c.Timeout, tenantCreateResponseBound)
	return &c
}

// raftTenantAdminClient builds an mTLS client for the admin createRaftTenant
// onboarded, by pairing the private key it returned with the signed
// certificate the tenant-create response carries in its "admin.cert_pem"
// field. The create issues that certificate; the auto-unseal tenant's admin
// account behind it is completed just after the create answers, which
// seatTenantProvisioner waits for.
func raftTenantAdminClient(t *testing.T, ca *testCA, adminKeyPEM, tenantCreateBody []byte) *http.Client {
	t.Helper()
	var resp struct {
		Admin struct {
			CertPEM string `json:"cert_pem"`
		} `json:"admin"`
	}
	if err := json.Unmarshal(tenantCreateBody, &resp); err != nil || resp.Admin.CertPEM == "" {
		t.Fatalf("raftTenantAdminClient: decode tenant create admin cert: %v body=%s", err, tenantCreateBody)
	}
	cert, err := tls.X509KeyPair([]byte(resp.Admin.CertPEM), adminKeyPEM)
	if err != nil {
		t.Fatalf("raftTenantAdminClient: X509KeyPair: %v", err)
	}
	return qrdbdharness.HTTPSClient(ca.Pool, &cert, 15*time.Second)
}

// iraftAPIGet performs a GET request using the provided client and returns the
// response body bytes and status code.
func iraftAPIGet(t *testing.T, client *http.Client, rawURL string) ([]byte, int) {
	t.Helper()

	resp, err := client.Get(rawURL)
	if err != nil {
		t.Fatalf("iraftAPIGet %s: %v", rawURL, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return body, resp.StatusCode
}

// iraftAPIGetTolerant is iraftAPIGet for a poll loop. A request that gets no
// answer before the client's timeout -- the shard electing a leader, a
// ReadIndex that has not come back -- is logged and returned as status 0 for
// the loop to try again under its own deadline; iraftAPIGet would end the test
// on that first attempt, leaving the loop's deadline nothing to wait out.
func iraftAPIGetTolerant(t *testing.T, client *http.Client, rawURL string) ([]byte, int) {
	t.Helper()

	resp, err := client.Get(rawURL)
	if err != nil {
		t.Logf("iraftAPIGetTolerant %s: %v (polling again)", rawURL, err)
		return nil, 0
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return body, resp.StatusCode
}

// waitForNodeToTrustClient waits until the node at adminPort completes a TLS
// handshake with client's certificate: GET /health answers with any HTTP
// status. A node verifies a presented client certificate at the handshake on
// every route, and it verifies a tenant-issued one only once that tenant's
// trust anchor has replicated to it, so this is the observable point at which
// the node serves the tenant's identities. Only this wait tolerates transport
// errors; a request made after it that fails on the transport is a defect.
func waitForNodeToTrustClient(t *testing.T, client *http.Client, adminPort int, timeout time.Duration) {
	t.Helper()

	url := fmt.Sprintf("https://127.0.0.1:%d/health", adminPort)
	var lastErr error
	ok := pollUntil(timeout, 250*time.Millisecond, func() bool {
		resp, err := client.Get(url)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			return true
		}
		lastErr = err
		return false
	})
	if ok {
		return
	}
	t.Fatalf("node on port %d did not accept the client certificate within %v: %v", adminPort, timeout, lastErr)
}

// fixtureVolumePoolCapacityBytes is the explicit capacity every fixture pool
// is created with. A pool created without one derives its capacity from the
// smallest filesystem a healthy node reports (decision D4), and a fixture's
// pool path is a t.TempDir: its capacity would be the size of whatever /tmp
// the suite happens to run on. In the integration image that is a 3 GiB
// tmpfs, and with every tenant reserving its 1 GiB default quota the fourth
// tenant create failed with 0 bytes available. Reservations are catalog
// accounting only -- nothing is allocated on disk -- so a large fixed figure
// costs nothing and makes the suites independent of the host.
const fixtureVolumePoolCapacityBytes int64 = 1 << 40 // 1 TiB

// createVolumePoolREST registers a named pool in the replicated catalog via
// POST /v1/volume-pools against the given admin port, ahead of any tenant
// placement onto it. docs/volume-pools/architecture.md decision D2: a
// pool's catalog record always comes from an explicit API call, never
// implicitly from a node's storage.volume_pools config -- every fixture
// that configures a volume pool and then creates a volume/raft-isolation
// tenant against it must call this (or createVolumePoolCLI) first.
//
// The pool is created at fixtureVolumePoolCapacityBytes, never derived.
func createVolumePoolREST(t *testing.T, client *http.Client, adminPort int, name string) {
	t.Helper()
	body, status := iraftAPIPost(t, client,
		fmt.Sprintf("https://127.0.0.1:%d/v1/volume-pools", adminPort),
		map[string]interface{}{"name": name, "capacityBytes": fixtureVolumePoolCapacityBytes},
	)
	if status != http.StatusCreated && status != http.StatusOK {
		t.Fatalf("create volume pool %q: status %d, body: %s", name, status, body)
	}
}

// waitForVolumePoolReady blocks until the volume pool's detail reports
// nodes rows, every one "ready". Those rows are exactly what raft placement's
// volume-pool filter admits a node on, so a test that places replicas right
// after creating the pool waits on this rather than racing each node's first
// report.
func waitForVolumePoolReady(t *testing.T, client *http.Client, adminPort int, name string, nodes int, timeout time.Duration) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/v1/volume-pools/%s", adminPort, name)
	var body []byte
	var status int
	if pollUntil(timeout, 200*time.Millisecond, func() bool {
		body, status = iraftAPIGet(t, client, url)
		if status != http.StatusOK {
			return false
		}
		var detail struct {
			NodeReports []struct {
				NodeID string `json:"nodeId"`
				State  string `json:"state"`
			} `json:"nodeReports"`
		}
		if err := json.Unmarshal(body, &detail); err != nil {
			t.Fatalf("decode volume pool %q: %v, body: %s", name, err, body)
		}
		ready := 0
		for _, row := range detail.NodeReports {
			if row.State == "ready" {
				ready++
			}
		}
		return ready >= nodes
	}) {
		return
	}
	t.Fatalf("volume pool %q: %d node(s) not all ready after %v, last status %d, body: %s",
		name, nodes, timeout, status, body)
}

// createVolumePoolCLI registers a named pool in the replicated catalog via
// the CLI's "volume-pool create" verb. Same rationale as
// createVolumePoolREST, for fixtures that drive tenant placement through
// the CLI binary rather than raw REST calls.
func createVolumePoolCLI(t *testing.T, cli string, connArgs []string, name string) {
	t.Helper()
	// A propose that times out is answered 503 and may still commit
	// (pkg/api/errclass/table.go: quicraft.ErrTimeout is Unavailable, and a
	// client retries only a write it has made idempotent). Create is a
	// put-if-absent (pkg/volume/catalog.go CreatePool), so after such a
	// timeout the retry's 409 already-exists is this create having committed.
	// Any other error fails at once.
	deadline := time.Now().Add(volumePoolCreateRetryWindow)
	timedOut := false
	for {
		out, err := runQRDB(t, cli, connArgs, "volume-pool", "create", name,
			"--capacity", fmt.Sprint(fixtureVolumePoolCapacityBytes))
		switch {
		case err == nil:
			return
		case timedOut && strings.Contains(out, "(status 409)"):
			return
		case strings.Contains(out, "(status 503)") && strings.Contains(out, "quicraft: timeout") &&
			time.Now().Before(deadline):
			timedOut = true
			continue
		}
		t.Fatalf("volume-pool create %q: %v\noutput: %s", name, err, out)
	}
}

// volumePoolCreateRetryWindow bounds how long createVolumePoolCLI keeps
// retrying a create whose propose timed out.
const volumePoolCreateRetryWindow = 60 * time.Second

// ---------------------------------------------------------------------------
// Dedicated-raft database scoped KV helpers
// ---------------------------------------------------------------------------

// dbScopedPutTolerant sends a single PUT /kv/{key} with the
// X-QRDB-Database header set to dbName using the provided client. The header
// causes the REST service registry to route the request to the tenant's
// dedicated Raft shard (IsolationRaft path in restServiceRegistry.resolve).
//
// It returns (statusCode, error) without fataling on transient failures
// (network errors, 5xx, 503 forwarding). It calls t.Fatalf immediately on
// HTTP 401/403 since those indicate a configuration error (wrong role
// permissions), not a transient condition. Use this function inside polling
// loops to allow the dedicated group time to elect a leader.
func dbScopedPutTolerant(t *testing.T, client *http.Client, port int, dbName, key string, value []byte) (int, error) {
	t.Helper()
	rawURL := fmt.Sprintf("https://127.0.0.1:%d/kv/%s", port, key)
	req, err := http.NewRequest(http.MethodPut, rawURL, bytes.NewReader(value))
	if err != nil {
		return 0, err
	}
	req.Header.Set("X-QRDB-Database", dbName)
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		t.Fatalf("dbScopedPutTolerant %s (db=%s): auth error status=%d body=%s",
			key, dbName, resp.StatusCode, body)
	}
	return resp.StatusCode, nil
}

// dbScopedGetTolerant sends a single GET /kv/{key} with the
// X-QRDB-Database header set to dbName using the provided client.
//
// It returns (body, statusCode) without fataling on transient failures
// (network errors, 404 while the dedicated group is recovering). It calls
// t.Fatalf immediately on HTTP 401/403. Use this function inside polling
// loops to wait for keys to become visible on a restarted dedicated shard.
func dbScopedGetTolerant(t *testing.T, client *http.Client, port int, dbName, key string) ([]byte, int) {
	t.Helper()
	rawURL := fmt.Sprintf("https://127.0.0.1:%d/kv/%s", port, key)
	req, err := http.NewRequest(http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, 0
	}
	req.Header.Set("X-QRDB-Database", dbName)
	resp, err := client.Do(req)
	if err != nil {
		return nil, 0
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		t.Fatalf("dbScopedGetTolerant %s (db=%s): auth error status=%d body=%s",
			key, dbName, resp.StatusCode, body)
	}
	return body, resp.StatusCode
}

// waitForShardCount polls GET /admin/topology on the given port until
// ShardCount >= wantCount, or the deadline expires. It is used to verify that
// the reconciler (Phase 4c-1d) has started the dedicated raft shard — which it
// only does once the tenant barrier is unsealed — proving barrier key delivery
// (Phase 4c-1c) also succeeded.
func waitForShardCount(t *testing.T, client *http.Client, port int, wantCount int, timeout time.Duration) {
	t.Helper()

	rawURL := fmt.Sprintf("https://127.0.0.1:%d/admin/topology", port)
	var lastCount int
	var lastBody string
	if pollUntil(timeout, 200*time.Millisecond, func() bool {
		body, status := iraftAPIGetTolerant(t, client, rawURL)
		lastBody = string(body)
		if status != http.StatusOK {
			return false
		}
		var topo struct {
			ShardCount int `json:"shard_count"`
		}
		if err := json.Unmarshal(body, &topo); err != nil {
			return false
		}
		lastCount = topo.ShardCount
		return topo.ShardCount >= wantCount
	}) {
		return
	}
	t.Fatalf("timed out after %v waiting for shard count >= %d on port %d (last count: %d, last body: %s)",
		timeout, wantCount, port, lastCount, lastBody)
}

// nodeHostsShard reads GET /admin/topology on port and reports whether the
// node hosts shardID; ok is false when the node did not answer, so a poll
// loop tries again under its own deadline (iraftAPIGetTolerant). A node's
// shard COUNT says nothing about which shards it hosts: every isolated
// tenant has a home group of its own beside its databases, so a count
// threshold passes for a node that does not host the database's shard.
func nodeHostsShard(t *testing.T, client *http.Client, port int, shardID uint64) (hosts, ok bool) {
	t.Helper()
	body, status := iraftAPIGetTolerant(t, client, fmt.Sprintf("https://127.0.0.1:%d/admin/topology", port))
	if status != http.StatusOK {
		return false, false
	}
	var topo struct {
		Shards []struct {
			ShardID uint64 `json:"shard_id"`
		} `json:"shards"`
	}
	if err := json.Unmarshal(body, &topo); err != nil {
		return false, false
	}
	for _, s := range topo.Shards {
		if s.ShardID == shardID {
			return true, true
		}
	}
	return false, true
}
