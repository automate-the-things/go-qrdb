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

package clustertls_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clustertls"
)

// TestGenerateCABundle_ValidMaterial verifies that GenerateCABundle produces a
// self-signed CA and a leaf certificate with the expected KeyUsage and
// ExtKeyUsage values.
func TestGenerateCABundle_ValidMaterial(t *testing.T) {
	t.Parallel()

	m, err := clustertls.GenerateCABundle()
	if err != nil {
		t.Fatalf("GenerateCABundle: %v", err)
	}
	if m == nil {
		t.Fatal("expected non-nil Material")
	}
	if len(m.CACertPEM) == 0 {
		t.Error("CACertPEM is empty")
	}
	if len(m.CAKeyPEM) == 0 {
		t.Error("CAKeyPEM is empty")
	}
	if len(m.CertPEM) == 0 {
		t.Error("CertPEM is empty")
	}
	if len(m.KeyPEM) == 0 {
		t.Error("KeyPEM is empty")
	}

	// Parse and validate CA certificate.
	caBlock, _ := pem.Decode(m.CACertPEM)
	if caBlock == nil {
		t.Fatal("no PEM block in CACertPEM")
	}
	caCert, err := x509.ParseCertificate(caBlock.Bytes)
	if err != nil {
		t.Fatalf("ParseCertificate(CA): %v", err)
	}
	if !caCert.IsCA {
		t.Error("CA certificate IsCA = false")
	}
	if caCert.KeyUsage&x509.KeyUsageCertSign == 0 {
		t.Error("CA cert missing KeyUsageCertSign")
	}
	if caCert.KeyUsage&x509.KeyUsageCRLSign == 0 {
		t.Error("CA cert missing KeyUsageCRLSign")
	}

	// Parse and validate leaf certificate.
	leafBlock, _ := pem.Decode(m.CertPEM)
	if leafBlock == nil {
		t.Fatal("no PEM block in CertPEM")
	}
	leafCert, err := x509.ParseCertificate(leafBlock.Bytes)
	if err != nil {
		t.Fatalf("ParseCertificate(leaf): %v", err)
	}
	if leafCert.IsCA {
		t.Error("leaf certificate IsCA = true")
	}
	if leafCert.KeyUsage&x509.KeyUsageDigitalSignature == 0 {
		t.Error("leaf cert missing KeyUsageDigitalSignature")
	}

	hasServer := false
	hasClient := false
	for _, eku := range leafCert.ExtKeyUsage {
		switch eku {
		case x509.ExtKeyUsageServerAuth:
			hasServer = true
		case x509.ExtKeyUsageClientAuth:
			hasClient = true
		}
	}
	if !hasServer {
		t.Error("leaf cert missing ExtKeyUsageServerAuth")
	}
	if !hasClient {
		t.Error("leaf cert missing ExtKeyUsageClientAuth")
	}

	// Leaf must be verifiable against the CA.
	pool := x509.NewCertPool()
	pool.AddCert(caCert)
	if _, err := leafCert.Verify(x509.VerifyOptions{
		Roots:     pool,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny},
	}); err != nil {
		t.Errorf("leaf cert verification failed: %v", err)
	}
}

// TestGenerateCABundle_SPIFFENodeURIPresent verifies that a nodeURI is embedded
// as a URI SAN in the leaf certificate when provided.
func TestGenerateCABundle_SPIFFENodeURIPresent(t *testing.T) {
	t.Parallel()

	const nodeURI = "spiffe://test.cluster/node/127.0.0.1:63001"
	m, err := clustertls.GenerateCABundle(nodeURI)
	if err != nil {
		t.Fatalf("GenerateCABundle: %v", err)
	}

	block, _ := pem.Decode(m.CertPEM)
	if block == nil {
		t.Fatal("no PEM block in CertPEM")
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}

	found := false
	for _, u := range cert.URIs {
		if u.String() == nodeURI {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("expected URI SAN %q not found in cert.URIs: %v", nodeURI, cert.URIs)
	}
}

// TestGenerateCABundle_InvalidURIReturnsGenerateError verifies that a
// syntactically invalid (non-empty) nodeURI returns a *GenerateError.
func TestGenerateCABundle_InvalidURIReturnsGenerateError(t *testing.T) {
	t.Parallel()

	// A null byte embedded in the host component is an ASCII control character
	// that url.Parse rejects.
	invalidURI := "spiffe://\x00host/node/127.0.0.1:63001"

	_, err := clustertls.GenerateCABundle(invalidURI)
	if err == nil {
		t.Fatal("expected error for invalid URI, got nil")
	}
	var genErr *clustertls.GenerateError
	if !errors.As(err, &genErr) {
		t.Errorf("expected *clustertls.GenerateError, got %T: %v", err, err)
	}
}

// TestPersistAndLoadFromDir verifies that PersistMaterial writes all files
// and that LoadFromDir round-trips the full Material.
func TestPersistAndLoadFromDir(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	m, err := clustertls.GenerateCABundle()
	if err != nil {
		t.Fatalf("GenerateCABundle: %v", err)
	}

	if err := clustertls.PersistMaterial(m, dir); err != nil {
		t.Fatalf("PersistMaterial: %v", err)
	}

	// Verify file permissions.
	for _, name := range []string{"ca.pem", "node-cert.pem", "node-key.pem", "ca-key.pem"} {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			t.Errorf("stat %s: %v", name, err)
			continue
		}
		if info.Mode().Perm() != 0o600 {
			t.Errorf("%s permissions = %o, want 0o600", name, info.Mode().Perm())
		}
	}

	loaded, err := clustertls.LoadFromDir(dir)
	if err != nil {
		t.Fatalf("LoadFromDir: %v", err)
	}
	if loaded == nil {
		t.Fatal("expected non-nil Material from LoadFromDir")
	}

	if string(loaded.CACertPEM) != string(m.CACertPEM) {
		t.Error("CACertPEM mismatch after round-trip")
	}
	if string(loaded.CAKeyPEM) != string(m.CAKeyPEM) {
		t.Error("CAKeyPEM mismatch after round-trip")
	}
	if string(loaded.CertPEM) != string(m.CertPEM) {
		t.Error("CertPEM mismatch after round-trip")
	}
	if string(loaded.KeyPEM) != string(m.KeyPEM) {
		t.Error("KeyPEM mismatch after round-trip")
	}
}

// TestPersistMaterial_CreatesTheDirectory0700 covers the directory it makes
// when the data directory does not exist yet: cluster CA material including the
// CA signing key lands there, so a mode that let another local account list or
// traverse it would defeat the 0600 on the files themselves.
//
// This assertion moved here from cmd/qrdbd, which had it only as a side effect
// of testing a wrapper that had no production caller and was deleted with
// go-qrdb#264. The property belongs to PersistMaterial, so it is asserted
// against PersistMaterial.
func TestPersistMaterial_CreatesTheDirectory0700(t *testing.T) {
	t.Parallel()

	// A path that does not exist yet, so PersistMaterial has to create it.
	dir := filepath.Join(t.TempDir(), "certs")

	m, err := clustertls.GenerateCABundle()
	if err != nil {
		t.Fatalf("GenerateCABundle: %v", err)
	}
	if err := clustertls.PersistMaterial(m, dir); err != nil {
		t.Fatalf("PersistMaterial: %v", err)
	}

	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat %s: %v", dir, err)
	}
	if info.Mode().Perm() != 0o700 {
		t.Errorf("data directory permissions = %o, want 0o700", info.Mode().Perm())
	}
}

// TestPersistMaterial_WriteError verifies that PersistMaterial returns a
// *WriteError when the target path cannot be created (e.g. it is a regular
// file, not a directory).
func TestPersistMaterial_WriteError(t *testing.T) {
	t.Parallel()

	tmp := t.TempDir()
	// Create a regular file at the path we want as the dataDir so MkdirAll fails.
	badDir := filepath.Join(tmp, "blockfile")
	if err := os.WriteFile(badDir, []byte("block"), 0o600); err != nil {
		t.Fatal(err)
	}

	m := &clustertls.Material{
		CACertPEM: []byte("ca"),
		CertPEM:   []byte("cert"),
		KeyPEM:    []byte("key"),
	}
	err := clustertls.PersistMaterial(m, badDir)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var writeErr *clustertls.WriteError
	if !errors.As(err, &writeErr) {
		t.Errorf("expected *clustertls.WriteError, got %T: %v", err, err)
	}
}

// TestPersistMaterial_WithoutCAKey verifies that PersistMaterial omits
// ca-key.pem when CAKeyPEM is empty and that LoadFromDir returns empty CAKeyPEM.
func TestPersistMaterial_WithoutCAKey(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	m := &clustertls.Material{}
	orig, err := clustertls.GenerateCABundle()
	if err != nil {
		t.Fatalf("GenerateCABundle: %v", err)
	}
	m.CACertPEM = orig.CACertPEM
	m.CertPEM = orig.CertPEM
	m.KeyPEM = orig.KeyPEM
	// CAKeyPEM intentionally left empty.

	if err := clustertls.PersistMaterial(m, dir); err != nil {
		t.Fatalf("PersistMaterial: %v", err)
	}

	if _, err := os.Stat(filepath.Join(dir, "ca-key.pem")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("ca-key.pem should not exist when CAKeyPEM is empty")
	}

	loaded, err := clustertls.LoadFromDir(dir)
	if err != nil {
		t.Fatalf("LoadFromDir: %v", err)
	}
	if len(loaded.CAKeyPEM) != 0 {
		t.Error("expected empty CAKeyPEM when ca-key.pem absent")
	}
}

// TestGenerateCA_ValidCert verifies that GenerateCA produces a self-signed
// CA certificate with the correct attributes.
func TestGenerateCA_ValidCert(t *testing.T) {
	t.Parallel()

	caCertPEM, caKeyPEM, caCert, caKey, err := clustertls.GenerateCA(time.Hour)
	if err != nil {
		t.Fatalf("GenerateCA: %v", err)
	}
	if len(caCertPEM) == 0 {
		t.Error("caCertPEM is empty")
	}
	if len(caKeyPEM) == 0 {
		t.Error("caKeyPEM is empty")
	}
	if caCert == nil {
		t.Error("caCert is nil")
	}
	if caKey == nil {
		t.Error("caKey is nil")
	}
	if !caCert.IsCA {
		t.Error("generated certificate IsCA = false")
	}
}

// TestGenerateClientCert_ClientAuthOnly verifies that GenerateClientCert
// produces a certificate with only ExtKeyUsageClientAuth.
func TestGenerateClientCert_ClientAuthOnly(t *testing.T) {
	t.Parallel()

	_, _, caCert, caKey, err := clustertls.GenerateCA(time.Hour)
	if err != nil {
		t.Fatalf("GenerateCA: %v", err)
	}

	certPEM, keyPEM, err := clustertls.GenerateClientCert(caCert, caKey, "db.example.com", "tenant-1", "admin", time.Hour)
	if err != nil {
		t.Fatalf("GenerateClientCert: %v", err)
	}
	if len(certPEM) == 0 || len(keyPEM) == 0 {
		t.Error("empty PEM output")
	}

	block, _ := pem.Decode(certPEM)
	if block == nil {
		t.Fatal("no PEM block in certPEM")
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}

	if cert.Subject.CommonName != "admin" {
		t.Errorf("CN = %q, want %q", cert.Subject.CommonName, "admin")
	}
	if len(cert.Subject.OrganizationalUnit) == 0 || cert.Subject.OrganizationalUnit[0] != "tenant-1" {
		t.Errorf("OU = %v, want [tenant-1]", cert.Subject.OrganizationalUnit)
	}
	if len(cert.URIs) != 1 || cert.URIs[0].String() != "spiffe://tenant-1/user/admin" {
		t.Errorf("URIs = %v, want the one agreeing tenant SPIFFE ID", cert.URIs)
	}

	for _, eku := range cert.ExtKeyUsage {
		if eku == x509.ExtKeyUsageServerAuth {
			t.Error("client cert must not have ExtKeyUsageServerAuth")
		}
	}
	hasClientAuth := false
	for _, eku := range cert.ExtKeyUsage {
		if eku == x509.ExtKeyUsageClientAuth {
			hasClientAuth = true
		}
	}
	if !hasClientAuth {
		t.Error("client cert missing ExtKeyUsageClientAuth")
	}
}

// TestGenerateClientCert_RefusesAnIdentityWithoutASPIFFEID verifies that a
// client certificate whose tenant SPIFFE ID cannot be formed is never signed.
func TestGenerateClientCert_RefusesAnIdentityWithoutASPIFFEID(t *testing.T) {
	t.Parallel()

	_, _, caCert, caKey, err := clustertls.GenerateCA(time.Hour)
	if err != nil {
		t.Fatalf("GenerateCA: %v", err)
	}
	for name, td := range map[string]string{"empty trust domain": "", "malformed trust domain": "Not A Domain"} {
		certPEM, _, err := clustertls.GenerateClientCert(caCert, caKey, td, "tenant-1", "admin", time.Hour)
		var genErr *clustertls.GenerateError
		if !errors.As(err, &genErr) || certPEM != nil {
			t.Errorf("%s: GenerateClientCert = (%d bytes, %v), want *GenerateError and no certificate", name, len(certPEM), err)
		}
	}
}

// ---------------------------------------------------------------------------
// IssueLeafForKey tests
// ---------------------------------------------------------------------------

// TestIssueLeafForKey_VerifiesAgainstCA verifies that IssueLeafForKey produces
// a node leaf certificate whose public key matches the supplied external key
// and that the certificate chains to the CA.
func TestIssueLeafForKey_VerifiesAgainstCA(t *testing.T) {
	t.Parallel()

	caCertPEM, caKeyPEM, _, _, err := clustertls.GenerateCA(time.Hour)
	if err != nil {
		t.Fatalf("GenerateCA: %v", err)
	}

	externalKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}

	certPEM, err := clustertls.IssueLeafForKey(caCertPEM, caKeyPEM, &externalKey.PublicKey)
	if err != nil {
		t.Fatalf("IssueLeafForKey: %v", err)
	}
	if len(certPEM) == 0 {
		t.Fatal("expected non-empty certPEM")
	}

	// Parse CA cert for pool.
	caBlock, _ := pem.Decode(caCertPEM)
	if caBlock == nil {
		t.Fatal("no PEM block in caCertPEM")
	}
	caCert, err := x509.ParseCertificate(caBlock.Bytes)
	if err != nil {
		t.Fatalf("ParseCertificate(CA): %v", err)
	}

	// Parse leaf cert.
	leafBlock, _ := pem.Decode(certPEM)
	if leafBlock == nil {
		t.Fatal("no PEM block in certPEM")
	}
	leafCert, err := x509.ParseCertificate(leafBlock.Bytes)
	if err != nil {
		t.Fatalf("ParseCertificate(leaf): %v", err)
	}

	// Leaf must chain to the CA.
	pool := x509.NewCertPool()
	pool.AddCert(caCert)
	if _, err := leafCert.Verify(x509.VerifyOptions{
		Roots:     pool,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny},
	}); err != nil {
		t.Errorf("leaf cert verification failed: %v", err)
	}

	// Leaf public key must match the supplied external key.
	leafPub, ok := leafCert.PublicKey.(*ecdsa.PublicKey)
	if !ok {
		t.Fatal("leaf cert public key is not *ecdsa.PublicKey")
	}
	if !leafPub.Equal(&externalKey.PublicKey) {
		t.Error("leaf cert public key does not match the supplied external public key")
	}
}

// TestIssueLeafForKey_SPIFFESANPresent verifies that IssueLeafForKey embeds
// the nodeURI as a URI SAN when one is provided.
func TestIssueLeafForKey_SPIFFESANPresent(t *testing.T) {
	t.Parallel()

	caCertPEM, caKeyPEM, _, _, err := clustertls.GenerateCA(time.Hour)
	if err != nil {
		t.Fatalf("GenerateCA: %v", err)
	}

	externalKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}

	const nodeURI = "spiffe://hw.cluster/node/10.0.0.1:63001"
	certPEM, err := clustertls.IssueLeafForKey(caCertPEM, caKeyPEM, &externalKey.PublicKey, nodeURI)
	if err != nil {
		t.Fatalf("IssueLeafForKey: %v", err)
	}

	leafBlock, _ := pem.Decode(certPEM)
	if leafBlock == nil {
		t.Fatal("no PEM block in certPEM")
	}
	cert, err := x509.ParseCertificate(leafBlock.Bytes)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}

	found := false
	for _, u := range cert.URIs {
		if u.String() == nodeURI {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("expected URI SAN %q not found in cert.URIs: %v", nodeURI, cert.URIs)
	}
}

// TestIdentityLeafTemplate_IPAddressSAN verifies that a node SPIFFE URI whose
// embedded address is an IP produces a leaf template carrying that IP as an
// IPAddress SAN (and no DNSName SAN) alongside the URI SAN -- the fix that
// lets go-quicraft's Raft QUIC transport, which dials a peer by this exact
// address and runs the standard x509 SAN check, actually verify a
// member-side CSR-join leaf.
func TestIdentityLeafTemplate_IPAddressSAN(t *testing.T) {
	t.Parallel()

	const nodeURI = "spiffe://qrdb.cluster/node/10.0.0.2:9000"
	tmpl, err := clustertls.IdentityLeafTemplate(time.Hour, nodeURI)
	if err != nil {
		t.Fatalf("IdentityLeafTemplate: %v", err)
	}
	if !slices.Equal(tmpl.DNSNames, []string{"localhost"}) {
		t.Fatalf("DNSNames = %v, want only the loopback name for an IP address", tmpl.DNSNames)
	}
	if got := ipStrings(tmpl.IPAddresses); !slices.Equal(got, []string{"10.0.0.2", "127.0.0.1", "::1"}) {
		t.Fatalf("IPAddresses = %v, want [10.0.0.2 127.0.0.1 ::1]", got)
	}
	if len(tmpl.URIs) != 1 || tmpl.URIs[0].String() != nodeURI {
		t.Fatalf("URIs = %v, want exactly [%s]", tmpl.URIs, nodeURI)
	}
}

// ipStrings renders addresses for comparison.
func ipStrings(ips []net.IP) []string {
	out := make([]string, 0, len(ips))
	for _, ip := range ips {
		out = append(out, ip.String())
	}
	return out
}

// TestIdentityLeafTemplate_JoinedNodeCarriesLoopbackSANs covers the joined
// node's leaf: gRPC dials a unix socket with "localhost" as the server name,
// so the leaf carries every loopback name beside its bound address and URI.
func TestIdentityLeafTemplate_JoinedNodeCarriesLoopbackSANs(t *testing.T) {
	t.Parallel()

	const nodeURI = "spiffe://qrdb.cluster/node/node3.internal:9000"
	tmpl, err := clustertls.IdentityLeafTemplate(time.Hour, nodeURI)
	if err != nil {
		t.Fatalf("IdentityLeafTemplate: %v", err)
	}
	if !slices.Equal(tmpl.DNSNames, []string{"node3.internal", "localhost"}) {
		t.Fatalf("DNSNames = %v, want [node3.internal localhost]", tmpl.DNSNames)
	}
	if got := ipStrings(tmpl.IPAddresses); !slices.Equal(got, []string{"127.0.0.1", "::1"}) {
		t.Fatalf("IPAddresses = %v, want [127.0.0.1 ::1]", got)
	}
	if len(tmpl.URIs) != 1 || tmpl.URIs[0].String() != nodeURI {
		t.Fatalf("URIs = %v, want exactly [%s]", tmpl.URIs, nodeURI)
	}
}

// TestIdentityLeafTemplate_LoopbackAddressNotDuplicated covers a node bound to
// a loopback address: the address SAN and the loopback set are one entry.
func TestIdentityLeafTemplate_LoopbackAddressNotDuplicated(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct{ uri, wantDNS, wantIPs string }{
		{"spiffe://qrdb.cluster/node/127.0.0.1:9000", "[localhost]", "[127.0.0.1 ::1]"},
		{"spiffe://qrdb.cluster/node/localhost:9000", "[localhost]", "[127.0.0.1 ::1]"},
	} {
		tmpl, err := clustertls.IdentityLeafTemplate(time.Hour, tc.uri)
		if err != nil {
			t.Fatalf("IdentityLeafTemplate(%s): %v", tc.uri, err)
		}
		if got := fmt.Sprint(tmpl.DNSNames); got != tc.wantDNS {
			t.Errorf("%s: DNSNames = %s, want %s", tc.uri, got, tc.wantDNS)
		}
		if got := fmt.Sprint(ipStrings(tmpl.IPAddresses)); got != tc.wantIPs {
			t.Errorf("%s: IPAddresses = %s, want %s", tc.uri, got, tc.wantIPs)
		}
	}
}

// TestLoopbackSANs covers the shared set and that callers get a copy.
func TestLoopbackSANs(t *testing.T) {
	t.Parallel()

	got := clustertls.LoopbackSANs()
	if !slices.Equal(got, []string{"localhost", "127.0.0.1", "::1"}) {
		t.Fatalf("LoopbackSANs() = %v, want [localhost 127.0.0.1 ::1]", got)
	}
	got[0] = "mutated"
	if clustertls.LoopbackSANs()[0] != "localhost" {
		t.Fatal("LoopbackSANs() returned the shared slice, want a copy")
	}
}

// TestIdentityLeafTemplate_HostnameSAN verifies that a node SPIFFE URI whose
// embedded address is a hostname (not an IP) produces a leaf template
// carrying that hostname as a DNSName SAN, not an IPAddress SAN.
func TestIdentityLeafTemplate_HostnameSAN(t *testing.T) {
	t.Parallel()

	const nodeURI = "spiffe://qrdb.cluster/node/node3.internal:9000"
	tmpl, err := clustertls.IdentityLeafTemplate(time.Hour, nodeURI)
	if err != nil {
		t.Fatalf("IdentityLeafTemplate: %v", err)
	}
	if slices.Contains(ipStrings(tmpl.IPAddresses), "node3.internal") {
		t.Fatalf("IPAddresses = %v, want no address for a hostname", tmpl.IPAddresses)
	}
	if len(tmpl.DNSNames) == 0 || tmpl.DNSNames[0] != "node3.internal" {
		t.Fatalf("DNSNames = %v, want node3.internal first", tmpl.DNSNames)
	}
}

// TestIdentityLeafTemplate_NoURI_NoAddressSAN verifies that calling
// IdentityLeafTemplate with no nodeURI produces a template with no SANs at
// all, unchanged from before address recovery existed.
func TestIdentityLeafTemplate_NoURI_NoAddressSAN(t *testing.T) {
	t.Parallel()

	tmpl, err := clustertls.IdentityLeafTemplate(time.Hour)
	if err != nil {
		t.Fatalf("IdentityLeafTemplate: %v", err)
	}
	if !slices.Equal(tmpl.DNSNames, []string{"localhost"}) ||
		!slices.Equal(ipStrings(tmpl.IPAddresses), []string{"127.0.0.1", "::1"}) || len(tmpl.URIs) != 0 {
		t.Fatalf("template = %+v, want only the loopback SANs with no nodeURI", tmpl)
	}
}

// ---------------------------------------------------------------------------
// PersistCA / LoadCAFromDir tests
// ---------------------------------------------------------------------------

// TestPersistCA_LoadCAFromDir_RoundTrip verifies that PersistCA writes ca.pem
// and ca-key.pem with 0o600 permissions and that LoadCAFromDir round-trips the
// bytes exactly.
func TestPersistCA_LoadCAFromDir_RoundTrip(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	caCertPEM, caKeyPEM, _, _, err := clustertls.GenerateCA(time.Hour)
	if err != nil {
		t.Fatalf("GenerateCA: %v", err)
	}

	if err := clustertls.PersistCA(caCertPEM, caKeyPEM, dir); err != nil {
		t.Fatalf("PersistCA: %v", err)
	}

	// Verify file permissions.
	for _, name := range []string{"ca.pem", "ca-key.pem"} {
		info, statErr := os.Stat(filepath.Join(dir, name))
		if statErr != nil {
			t.Errorf("stat %s: %v", name, statErr)
			continue
		}
		if info.Mode().Perm() != 0o600 {
			t.Errorf("%s permissions = %o, want 0o600", name, info.Mode().Perm())
		}
	}

	loadedCert, loadedKey, err := clustertls.LoadCAFromDir(dir)
	if err != nil {
		t.Fatalf("LoadCAFromDir: %v", err)
	}
	if len(loadedCert) == 0 {
		t.Fatal("expected non-empty caCertPEM from LoadCAFromDir")
	}
	if len(loadedKey) == 0 {
		t.Fatal("expected non-empty caKeyPEM from LoadCAFromDir")
	}

	if string(loadedCert) != string(caCertPEM) {
		t.Error("caCertPEM mismatch after round-trip")
	}
	if string(loadedKey) != string(caKeyPEM) {
		t.Error("caKeyPEM mismatch after round-trip")
	}
}

// TestLoadCAFromDir_AbsentFilesReturnsNil verifies that LoadCAFromDir returns
// (nil, nil, nil) when neither ca.pem nor ca-key.pem is present.
func TestLoadCAFromDir_AbsentFilesReturnsNil(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	caCertPEM, caKeyPEM, err := clustertls.LoadCAFromDir(dir)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if caCertPEM != nil {
		t.Error("expected nil caCertPEM when files absent")
	}
	if caKeyPEM != nil {
		t.Error("expected nil caKeyPEM when files absent")
	}
}

// TestLoadCAFromDir_OnlyOneMissing verifies that LoadCAFromDir returns
// (nil, nil, nil) when only one of ca.pem / ca-key.pem is present, so a
// partial CA write is not treated as a valid cached state.
func TestLoadCAFromDir_OnlyOneMissing(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	// Write ca.pem but not ca-key.pem.
	if err := os.WriteFile(filepath.Join(dir, "ca.pem"), []byte("cert"), 0o600); err != nil {
		t.Fatal(err)
	}

	caCertPEM, caKeyPEM, err := clustertls.LoadCAFromDir(dir)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if caCertPEM != nil {
		t.Error("expected nil caCertPEM when ca-key.pem absent")
	}
	if caKeyPEM != nil {
		t.Error("expected nil caKeyPEM when ca-key.pem absent")
	}
}

// TestPersistCA_WriteError verifies that PersistCA returns a *WriteError when
// the data directory path is an existing regular file (so MkdirAll fails).
func TestPersistCA_WriteError(t *testing.T) {
	t.Parallel()

	tmp := t.TempDir()
	badDir := filepath.Join(tmp, "blockfile")
	if err := os.WriteFile(badDir, []byte("block"), 0o600); err != nil {
		t.Fatal(err)
	}

	err := clustertls.PersistCA([]byte("cert"), []byte("key"), badDir)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var writeErr *clustertls.WriteError
	if !errors.As(err, &writeErr) {
		t.Errorf("expected *clustertls.WriteError, got %T: %v", err, err)
	}
}

// blockFile puts a non-empty directory at dataDir/name, so writing a file
// there fails.
func blockFile(t *testing.T, dataDir, name string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dataDir, name, "occupied"), 0o700); err != nil {
		t.Fatal(err)
	}
}

// TestPersistMaterial_WritesCAPEMLast: ca.pem marks the set complete. A write
// that fails before it leaves no ca.pem, and the CA key is already on disk
// when ca.pem is written.
func TestPersistMaterial_WritesCAPEMLast(t *testing.T) {
	t.Parallel()

	m := &clustertls.Material{
		CACertPEM: []byte("ca"),
		CertPEM:   []byte("cert"),
		KeyPEM:    []byte("key"),
		CAKeyPEM:  []byte("ca-key"),
	}
	for _, earlier := range []string{"ca-key.pem", "node-key.pem", "node-cert.pem"} {
		dir := t.TempDir()
		blockFile(t, dir, earlier)
		if err := clustertls.PersistMaterial(m, dir); err == nil {
			t.Fatalf("%s blocked: expected a write error", earlier)
		}
		if _, err := os.Stat(filepath.Join(dir, "ca.pem")); !os.IsNotExist(err) {
			t.Errorf("%s blocked: ca.pem written before it (stat err = %v)", earlier, err)
		}
	}

	dir := t.TempDir()
	blockFile(t, dir, "ca.pem")
	if err := clustertls.PersistMaterial(m, dir); err == nil {
		t.Fatal("ca.pem blocked: expected a write error")
	}
	for _, f := range []string{"ca-key.pem", "node-key.pem", "node-cert.pem"} {
		if _, err := os.Stat(filepath.Join(dir, f)); err != nil {
			t.Errorf("ca.pem blocked: %s not written before it: %v", f, err)
		}
	}
}

// TestPersistCA_WritesCAPEMLast: PersistCA writes the key before ca.pem, so a
// reader that sees ca.pem sees the key, and a failed key write leaves no
// ca.pem.
func TestPersistCA_WritesCAPEMLast(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	blockFile(t, dir, "ca-key.pem")
	if err := clustertls.PersistCA([]byte("cert"), []byte("key"), dir); err == nil {
		t.Fatal("ca-key.pem blocked: expected a write error")
	}
	if _, err := os.Stat(filepath.Join(dir, "ca.pem")); !os.IsNotExist(err) {
		t.Errorf("ca-key.pem blocked: ca.pem written before it (stat err = %v)", err)
	}

	dir = t.TempDir()
	blockFile(t, dir, "ca.pem")
	if err := clustertls.PersistCA([]byte("cert"), []byte("key"), dir); err == nil {
		t.Fatal("ca.pem blocked: expected a write error")
	}
	if got, err := os.ReadFile(filepath.Join(dir, "ca-key.pem")); err != nil || string(got) != "key" {
		t.Errorf("ca.pem blocked: ca-key.pem = %q, %v; want it written first", got, err)
	}
}
