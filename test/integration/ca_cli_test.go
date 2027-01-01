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

//go:build integration

// ca_cli_test.go drives the `qrdb ca` COMMAND TREE (info, bundle, list,
// issue, enroll, csr, revoke, export-bundle) through the real client CLI
// binary (cmd/qrdb), against every transport (REST, gRPC, QUIC, MCP, Unix)
// sharing the multi_protocol_helpers_test.go harness.
//
// The "ca" group is qrdb's canonical post-init CA surface backed by the
// daemon's internal ceremony CA (pkg/cert.DefaultCertProvider, barrier-sealed
// key material, exposed via sdk/go/transport.CertClient on every network
// transport) -- NOT xkms-delegated; see cmd/qrdb/ca.go's doc comment ("The
// command is the canonical post-init CA surface"). Per cmd/qrdb/ca.go,
// "info" and "bundle" are thin aliases of "list" (newCAInfoCmd/newCABundleCmd
// literally return newCertsListCmd() with the Use string renamed) pending
// real per-CA introspection, so this file asserts that documented alias
// behavior rather than distinct CA-metadata output.
//
// Server-side keygen is retired (go-qrdb tenant-onboarding refactor): "ca
// issue" signs a CSR for an EXISTING account of the caller's own tenant and
// never sees a private key. Every username this file issues for is created
// first via "users create"; the CSR either comes from "ca csr" (the --csr
// form) or is generated locally by "ca issue" itself when --csr is omitted
// (the --out form, exercised for export-bundle's PEM inputs below).
package integration_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// caEnrolledCertCLIJSON mirrors transport.EnrolledCert, decoded from the
// unwrapped JSON `ca issue`/`ca enroll` print (cmd/qrdb/certs.go's
// printEnrolledCert marshals the bare value). There is no key: the server
// never holds the caller's private key.
type caEnrolledCertCLIJSON struct {
	UserID     uint64 `json:"userID,string"`
	Username   string `json:"username"`
	TenantID   string `json:"tenantID"`
	CertPEM    string `json:"certPEM"`
	Serial     string `json:"serial,omitempty"`
	Thumbprint string `json:"thumbprint"`
	NotAfter   string `json:"notAfter"`
}

// caCertRecordCLIJSON mirrors transport.CertRecord.
type caCertRecordCLIJSON struct {
	Serial    string `json:"serial"`
	Username  string `json:"username"`
	TenantID  string `json:"tenantID"`
	IssuedAt  string `json:"issuedAt"`
	ExpiresAt string `json:"expiresAt"`
	Revoked   bool   `json:"revoked"`
}

// caListCertsCLIJSON mirrors transport.ListCertsResponse, the (wrapped)
// shape `ca list|info|bundle --output json` actually prints.
type caListCertsCLIJSON struct {
	Certs []caCertRecordCLIJSON `json:"certs"`
}

// TestCA_CLI_Lifecycle_PerProtocol drives the full `qrdb ca` surface --
// issue, list, info, bundle, revoke, export-bundle -- through the CLI binary
// against every transport sharing one multiProtoNode.
func TestCA_CLI_Lifecycle_PerProtocol(t *testing.T) {
	t.Parallel()
	node := startMultiProtocolNode(t)

	for _, proto := range multiProtocols {
		proto := proto
		t.Run(proto.name, func(t *testing.T) {
			testCALifecycleOverProtocol(t, node, proto)
			testCAListDefaultsToCallerTenant(t, node, proto)
		})
	}
}

// testCAListDefaultsToCallerTenant drives `qrdb ca list` with no --tenant-id
// as a tenant's own Admin. certs:list is ScopeSelfStrict, so the only tenant
// any caller may list is its own, and the flag's default is that tenant: the
// list succeeds, holds the certificate the Admin just issued, and names no
// other tenant. Naming the system tenant is refused.
func testCAListDefaultsToCallerTenant(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()
	suffix := fmt.Sprintf("%s-%d", proto.name, time.Now().UnixNano())
	tenantID := "cal-" + suffix
	conn := tenantAdminConn(t, node, proto, tenantID)

	username := "cal-user-" + suffix
	if out, err := runQRDB(t, node.cli, conn, "users", "create", "--without-email-login-key", "--username", username); err != nil {
		t.Fatalf("[%s] tenant users create (%s): %v\noutput: %s", proto.name, username, err, out)
	}
	csrDir := t.TempDir()
	if out, err := runQRDB(t, node.cli, conn, "ca", "csr", "--username", username, "--out", csrDir); err != nil {
		t.Fatalf("[%s] tenant ca csr: %v\noutput: %s", proto.name, err, out)
	}
	out, err := runQRDB(t, node.cli, conn, "--output", "json", "ca", "issue",
		"--username", username, "--csr", filepath.Join(csrDir, "csr.pem"), "--ttl", "24h")
	if err != nil {
		t.Fatalf("[%s] tenant ca issue: %v\noutput: %s", proto.name, err, out)
	}
	var enrolled caEnrolledCertCLIJSON
	if jerr := json.Unmarshal([]byte(out), &enrolled); jerr != nil || enrolled.Serial == "" {
		t.Fatalf("[%s] decode tenant ca issue JSON (err %v): %s", proto.name, jerr, out)
	}

	out, err = runQRDB(t, node.cli, conn, "--output", "json", "ca", "list")
	if err != nil {
		t.Fatalf("[%s] tenant ca list with no --tenant-id: %v\noutput: %s", proto.name, err, out)
	}
	var listed caListCertsCLIJSON
	if jerr := json.Unmarshal([]byte(out), &listed); jerr != nil {
		t.Fatalf("[%s] decode tenant ca list JSON: %v\noutput: %s", proto.name, jerr, out)
	}
	if rec, found := findCertRecord(listed.Certs, enrolled.Serial); !found || rec.Username != username {
		t.Fatalf("[%s] tenant ca list lacks the certificate issued for %s (serial %s, found=%v): %+v", proto.name, username, enrolled.Serial, found, listed.Certs)
	}
	for _, rec := range listed.Certs {
		if rec.TenantID != tenantID {
			t.Fatalf("[%s] tenant ca list returned a record of tenant %q, want only %q: %+v", proto.name, rec.TenantID, tenantID, rec)
		}
	}

	if out, err := runQRDB(t, node.cli, conn, "--output", "json", "ca", "list", "--tenant-id", "system"); err == nil {
		t.Fatalf("[%s] tenant admin listed the system tenant's certificates: %s", proto.name, out)
	}
}

func testCALifecycleOverProtocol(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()

	username := fmt.Sprintf("cac-%s-%d", proto.name, time.Now().UnixNano())

	// "ca issue" signs a CSR for an EXISTING account; the account must be
	// created before anything is issued for it.
	out, err := runCLIProto(t, node, proto, "users", "create", "--without-email-login-key", "--username", username)
	if err != nil {
		t.Fatalf("[%s] users create (%s): %v\noutput: %s", proto.name, username, err, out)
	}

	// --- csr: generate a key and CSR locally, no server involved -----------
	csrDir := t.TempDir()
	out, err = runCLIProto(t, node, proto, "ca", "csr", "--username", username, "--out", csrDir)
	if err != nil {
		t.Fatalf("[%s] ca csr: %v\noutput: %s", proto.name, err, out)
	}
	csrPath := filepath.Join(csrDir, "csr.pem")
	if _, statErr := os.Stat(csrPath); statErr != nil {
		t.Fatalf("[%s] ca csr did not write %s: %v", proto.name, csrPath, statErr)
	}
	if _, statErr := os.Stat(filepath.Join(csrDir, "key.pem")); statErr != nil {
		t.Fatalf("[%s] ca csr did not write key.pem: %v", proto.name, statErr)
	}

	// --- issue (JSON print form: --csr, no --out) ---------------------------
	out, err = runCLIProto(t, node, proto, "--output", "json", "ca", "issue",
		"--username", username,
		"--csr", csrPath,
		"--ttl", "24h",
	)
	if err != nil {
		t.Fatalf("[%s] ca issue (json): %v\noutput: %s", proto.name, err, out)
	}
	var enrolled caEnrolledCertCLIJSON
	if jerr := json.Unmarshal([]byte(out), &enrolled); jerr != nil {
		t.Fatalf("[%s] decode ca issue JSON: %v\noutput: %s", proto.name, jerr, out)
	}
	if enrolled.Serial == "" || !strings.Contains(enrolled.CertPEM, "BEGIN CERTIFICATE") {
		t.Fatalf("[%s] ca issue (json) result = %+v, want non-empty serial and PEM cert", proto.name, enrolled)
	}
	if enrolled.Username != username {
		t.Fatalf("[%s] ca issue (json) username = %q, want %q", proto.name, enrolled.Username, username)
	}
	serial := enrolled.Serial

	// --- list: the freshly-issued cert appears, not revoked ----------------
	out, err = runCLIProto(t, node, proto, "--output", "json", "ca", "list")
	if err != nil {
		t.Fatalf("[%s] ca list: %v\noutput: %s", proto.name, err, out)
	}
	var listed caListCertsCLIJSON
	if jerr := json.Unmarshal([]byte(out), &listed); jerr != nil {
		t.Fatalf("[%s] decode ca list JSON: %v\noutput: %s", proto.name, jerr, out)
	}
	rec, found := findCertRecord(listed.Certs, serial)
	if !found || rec.Username != username || rec.Revoked {
		t.Fatalf("[%s] ca list does not contain the expected unrevoked record for serial %s (found=%v): %+v", proto.name, serial, found, rec)
	}

	// --- info / bundle: documented aliases of list, same shape --------------
	for _, alias := range []string{"info", "bundle"} {
		out, err = runCLIProto(t, node, proto, "--output", "json", "ca", alias)
		if err != nil {
			t.Fatalf("[%s] ca %s: %v\noutput: %s", proto.name, alias, err, out)
		}
		var aliasListed caListCertsCLIJSON
		if jerr := json.Unmarshal([]byte(out), &aliasListed); jerr != nil {
			t.Fatalf("[%s] decode ca %s JSON: %v\noutput: %s", proto.name, alias, jerr, out)
		}
		if _, found := findCertRecord(aliasListed.Certs, serial); !found {
			t.Fatalf("[%s] ca %s (alias of list) does not contain serial %s: %+v", proto.name, alias, serial, aliasListed.Certs)
		}
	}

	// --- issue (file form: no --csr, --out, for export-bundle's PEM inputs)
	// A fresh key is generated locally here; the account must exist first.
	exportUsername := username + "-export"
	out, err = runCLIProto(t, node, proto, "users", "create", "--without-email-login-key", "--username", exportUsername)
	if err != nil {
		t.Fatalf("[%s] users create (%s): %v\noutput: %s", proto.name, exportUsername, err, out)
	}
	outDir := t.TempDir()
	out, err = runCLIProto(t, node, proto, "ca", "issue",
		"--username", exportUsername,
		"--out", outDir,
	)
	if err != nil {
		t.Fatalf("[%s] ca issue (--out): %v\noutput: %s", proto.name, err, out)
	}
	certPath := filepath.Join(outDir, "cert.pem")
	keyPath := filepath.Join(outDir, "key.pem")
	if _, statErr := os.Stat(certPath); statErr != nil {
		t.Fatalf("[%s] ca issue (--out) did not write %s: %v", proto.name, certPath, statErr)
	}
	if _, statErr := os.Stat(keyPath); statErr != nil {
		t.Fatalf("[%s] ca issue (--out) did not write %s: %v", proto.name, keyPath, statErr)
	}

	// --- export-bundle -------------------------------------------------
	p12Path := filepath.Join(outDir, "bundle.p12")
	out, err = runCLIProto(t, node, proto, "ca", "export-bundle",
		"--cert-pem", certPath,
		"--key-pem", keyPath,
		"--passphrase", "ca-cli-test-passphrase",
		"--out", p12Path,
	)
	if err != nil {
		t.Fatalf("[%s] ca export-bundle: %v\noutput: %s", proto.name, err, out)
	}
	if info, statErr := os.Stat(p12Path); statErr != nil || info.Size() == 0 {
		t.Fatalf("[%s] ca export-bundle did not write a non-empty PKCS#12 archive to %s (stat err: %v)", proto.name, p12Path, statErr)
	}

	// --- revoke ----------------------------------------------------------
	out, err = runCLIProto(t, node, proto, "ca", "revoke", "--serial", serial)
	if err != nil {
		t.Fatalf("[%s] ca revoke: %v\noutput: %s", proto.name, err, out)
	}
	if !strings.Contains(out, "OK") {
		t.Fatalf("[%s] ca revoke: expected OK, got: %s", proto.name, out)
	}

	// --- list (post-revoke): the record persists, now marked revoked --------
	out, err = runCLIProto(t, node, proto, "--output", "json", "ca", "list")
	if err != nil {
		t.Fatalf("[%s] ca list (post-revoke): %v\noutput: %s", proto.name, err, out)
	}
	var listedAfterRevoke caListCertsCLIJSON
	if jerr := json.Unmarshal([]byte(out), &listedAfterRevoke); jerr != nil {
		t.Fatalf("[%s] decode ca list JSON (post-revoke): %v\noutput: %s", proto.name, jerr, out)
	}
	recAfter, found := findCertRecord(listedAfterRevoke.Certs, serial)
	if !found || !recAfter.Revoked {
		t.Fatalf("[%s] ca list (post-revoke) record for serial %s (found=%v) = %+v, want revoked=true", proto.name, serial, found, recAfter)
	}
}

// findCertRecord returns the record with the given serial.
func findCertRecord(certs []caCertRecordCLIJSON, serial string) (caCertRecordCLIJSON, bool) {
	for _, c := range certs {
		if c.Serial == serial {
			return c, true
		}
	}
	return caCertRecordCLIJSON{}, false
}
