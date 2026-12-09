// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build integration

// registration_cli_test.go drives the registration-policy row (#1861) end
// to end through the real qrdb and qrdbd binaries: `qrdb tenant
// registration set|get` (authenticated, the tenant Admin self-scoped and
// the system Admin cross-tenant) and `qrdb register` (no credential at
// all), on every transport. The node of the per-protocol test is the
// multi-protocol harness node, which runs its data plane on raft; the
// node-default test runs the same flow on a raft node and on a standalone
// node, so the tenant record's registration mode is read and written
// through both storage paths.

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

// registrationClosedText is the one refusal an invite_only, unknown,
// inactive or system tenant gives `qrdb register` (service.ErrRegistrationClosed).
const registrationClosedText = "registration is closed"

// registrationCallsPerProtocol bounds the `qrdb register` calls one protocol
// makes below; each one, refused or not, draws the per-source limiter that
// registration shares with invitation redemption.
const registrationCallsPerProtocol = 12

// registrationLimitYAML lifts the per-source limiter so every protocol's
// calls, all from 127.0.0.1, fit in one node's bucket. With open set it
// also makes the node default (auth.registration_mode) open.
func registrationLimitYAML(nodeDefault string) string {
	yaml := fmt.Sprintf("auth:\n  invitation_redeem_limit:\n    per_source:\n      burst: %d\n",
		len(multiProtocols)*registrationCallsPerProtocol)
	if nodeDefault != "" {
		yaml += "  registration_mode: " + nodeDefault + "\n"
	}
	return yaml
}

// tenantRegistrationJSON is `qrdb tenant registration set|get --output json`.
type tenantRegistrationJSON struct {
	TenantID  string `json:"tenant_id"`
	Mode      string `json:"mode"`
	Effective string `json:"effective"`
}

// registerResultJSON is `qrdb register --output json`.
type registerResultJSON struct {
	UserID      uint64          `json:"userID,string"`
	Username    string          `json:"username"`
	TenantID    string          `json:"tenantID"`
	Pending     bool            `json:"pending"`
	Certificate json.RawMessage `json:"certificate"`
}

// TestRegistrationPolicy_CLI_PerProtocol: under the invite_only node
// default a new tenant inherits invite_only and refuses `qrdb register`;
// its Admin opens it and a caller with no credential registers an active
// account whose certificate authenticates; invite_only and inherit close it
// again; the system tenant can never be opened; the tenant Admin cannot set
// another tenant's mode. Every step runs on every transport.
func TestRegistrationPolicy_CLI_PerProtocol(t *testing.T) {
	t.Parallel()
	node := startMultiProtocolNodeWithConfig(t, "", registrationLimitYAML(""))

	for _, proto := range multiProtocols {
		proto := proto
		t.Run(proto.name, func(t *testing.T) {
			testRegistrationPolicyOverProtocol(t, node, proto)
		})
	}
}

func testRegistrationPolicyOverProtocol(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()
	suffix := fmt.Sprintf("%s-%d", proto.name, time.Now().UnixNano())
	tenantID := "rgp-" + suffix
	other := "rgo-" + suffix
	admin := tenantAdminConn(t, node, proto, tenantID)
	tenantAdminConn(t, node, proto, other)

	// A new tenant inherits the node default, invite_only.
	requireTenantRegistration(t, node, proto, admin, tenantID, "inherit", "invite_only")
	requireRegisterClosed(t, node, proto, tenantID, "early-"+suffix, "a tenant inheriting invite_only")

	// The tenant Admin opens its own tenant; the read agrees.
	setTenantRegistration(t, node, proto, admin, tenantID, "open", "open")
	requireTenantRegistration(t, node, proto, admin, tenantID, "open", "open")

	// The open tenant registers a caller holding no credential: an active
	// account with a certificate the node then authenticates.
	username := "self-" + suffix
	res, certPath, keyPath := registerOK(t, node, proto, tenantID, username)
	if res.Pending || res.Username != username || res.TenantID != tenantID || res.UserID == 0 {
		t.Fatalf("[%s] register result = %+v, want an active account %q in %q", proto.name, res, username, tenantID)
	}
	if out, err := runQRDB(t, node.cli, tenantCLIArgsForProto(node, proto, certPath, keyPath), "roles", "own-permissions"); err != nil {
		t.Fatalf("[%s] the registered account's certificate did not authenticate: %v\noutput: %s", proto.name, err, out)
	}
	// The username is taken now: registering it again is refused.
	if out, err := runCLI(t, node.cli, registerArgs(node, proto, tenantID, username, t.TempDir())...); err == nil {
		t.Fatalf("[%s] a second registration of %q succeeded: %s", proto.name, username, out)
	}

	// Every other tenant refuses with the one indistinguishable error: an
	// invite_only one, one that does not exist, and the system tenant.
	requireRegisterClosed(t, node, proto, other, "other-"+suffix, "another invite_only tenant")
	requireRegisterClosed(t, node, proto, "rgx-"+suffix, "ghost-"+suffix, "a tenant that does not exist")
	requireRegisterClosed(t, node, proto, "system", "sys-"+suffix, "the system tenant")

	// The tenant Admin's permission is self-scoped: it cannot open another
	// tenant, and the other tenant stays invite_only.
	if out, err := runQRDB(t, node.cli, admin, "tenant", "registration", "set", other, "open"); err == nil {
		t.Fatalf("[%s] tenant %s's Admin set tenant %s's registration mode: %s", proto.name, tenantID, other, out)
	}
	requireTenantRegistration(t, node, proto, nil, other, "inherit", "invite_only")

	// invite_only closes the tenant again.
	setTenantRegistration(t, node, proto, admin, tenantID, "invite_only", "invite_only")
	requireRegisterClosed(t, node, proto, tenantID, "late-"+suffix, "a tenant set back to invite_only")

	// inherit clears the tenant's own value: it follows the node default.
	setTenantRegistration(t, node, proto, admin, tenantID, "inherit", "invite_only")
	requireRegisterClosed(t, node, proto, tenantID, "inherit-"+suffix, "a tenant inheriting invite_only")

	// The system Admin sets any tenant's mode (the cross permission).
	setTenantRegistration(t, node, proto, nil, other, "open", "open")
	registerOK(t, node, proto, other, "cross-"+suffix)

	// The system tenant is always invite_only, and a mode outside the three
	// is refused.
	if out, err := runCLIProto(t, node, proto, "tenant", "registration", "set", "system", "open"); err == nil || !strings.Contains(out, "always invite_only") {
		t.Fatalf("[%s] opening the system tenant: err=%v output=%s, want the system-tenant refusal", proto.name, err, out)
	}
	requireTenantRegistration(t, node, proto, nil, "system", "inherit", "invite_only")
	if out, err := runQRDB(t, node.cli, admin, "tenant", "registration", "set", tenantID, "public"); err == nil || !strings.Contains(out, "registration mode must be") {
		t.Fatalf("[%s] mode %q: err=%v output=%s, want the invalid-mode refusal", proto.name, "public", err, out)
	}
}

// TestRegistrationPolicy_CLI_NodeDefaultOpen_StandaloneAndRaft: with
// auth.registration_mode open a new tenant inherits open and registers a
// caller with no credential; a tenant's own invite_only overrides the
// default; inherit restores it; the system tenant stays closed. It runs on
// a raft node and on a standalone node, every transport each.
func TestRegistrationPolicy_CLI_NodeDefaultOpen_StandaloneAndRaft(t *testing.T) {
	t.Parallel()
	modes := []struct {
		name  string
		start func(t *testing.T, yaml string) *multiProtoNode
	}{
		{"raft", func(t *testing.T, yaml string) *multiProtoNode {
			return startMultiProtocolNodeWithConfig(t, "", yaml)
		}},
		{"standalone", func(t *testing.T, yaml string) *multiProtoNode {
			return startStandaloneModeNodeWithConfig(t, "pebble", yaml)
		}},
	}
	for _, mode := range modes {
		mode := mode
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			node := mode.start(t, registrationLimitYAML("open"))
			for _, proto := range multiProtocols {
				proto := proto
				t.Run(proto.name, func(t *testing.T) {
					testNodeDefaultOpenOverProtocol(t, node, proto)
				})
			}
		})
	}
}

func testNodeDefaultOpenOverProtocol(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()
	suffix := fmt.Sprintf("%s-%d", proto.name, time.Now().UnixNano())
	tenantID := "rgd-" + suffix
	admin := tenantAdminConn(t, node, proto, tenantID)

	requireTenantRegistration(t, node, proto, admin, tenantID, "inherit", "open")
	registerOK(t, node, proto, tenantID, "dflt-"+suffix)

	setTenantRegistration(t, node, proto, admin, tenantID, "invite_only", "invite_only")
	requireTenantRegistration(t, node, proto, admin, tenantID, "invite_only", "invite_only")
	requireRegisterClosed(t, node, proto, tenantID, "own-"+suffix, "a tenant whose own invite_only overrides an open default")

	setTenantRegistration(t, node, proto, admin, tenantID, "inherit", "open")
	registerOK(t, node, proto, tenantID, "back-"+suffix)

	// The node default never applies to the system tenant.
	requireTenantRegistration(t, node, proto, nil, "system", "inherit", "invite_only")
	requireRegisterClosed(t, node, proto, "system", "sys-"+suffix, "the system tenant under an open default")
}

// registerArgs is `qrdb register` with no credential at all: runCLIProto
// would prepend the admin's mTLS identity, so the args are built here.
func registerArgs(node *multiProtoNode, proto multiProtocol, tenantID, username, outDir string, extra ...string) []string {
	args := append([]string{}, unauthenticatedArgsFor(node, proto)...)
	args = append(args, extra...)
	return append(args, "register", "--tenant-id", tenantID, "--username", username, "--out", outDir)
}

// registerOK registers username in tenantID and returns the result and the
// written certificate and key.
func registerOK(t *testing.T, node *multiProtoNode, proto multiProtocol, tenantID, username string) (registerResultJSON, string, string) {
	t.Helper()
	outDir := t.TempDir()
	out, err := runCLI(t, node.cli, registerArgs(node, proto, tenantID, username, outDir, "--output", "json")...)
	if err != nil {
		t.Fatalf("[%s] register %s in %s: %v\noutput: %s", proto.name, username, tenantID, err, out)
	}
	var res registerResultJSON
	if jerr := json.Unmarshal([]byte(out), &res); jerr != nil {
		t.Fatalf("[%s] decode register JSON: %v\noutput: %s", proto.name, jerr, out)
	}
	if res.Pending || len(res.Certificate) == 0 || string(res.Certificate) == "null" {
		t.Fatalf("[%s] register %s in %s = %s, want an active account with a certificate", proto.name, username, tenantID, out)
	}
	certPath := filepath.Join(outDir, "cert.pem")
	keyPath := filepath.Join(outDir, "key.pem")
	certPEM, rerr := os.ReadFile(certPath)
	if rerr != nil || !strings.Contains(string(certPEM), "BEGIN CERTIFICATE") {
		t.Fatalf("[%s] register did not write a certificate to %s: %v", proto.name, certPath, rerr)
	}
	if _, serr := os.Stat(keyPath); serr != nil {
		t.Fatalf("[%s] register did not write %s: %v", proto.name, keyPath, serr)
	}
	return res, certPath, keyPath
}

// requireRegisterClosed asserts `qrdb register` in tenantID is refused with
// the registration-closed error and writes no certificate.
func requireRegisterClosed(t *testing.T, node *multiProtoNode, proto multiProtocol, tenantID, username, what string) {
	t.Helper()
	outDir := t.TempDir()
	out, err := runCLI(t, node.cli, registerArgs(node, proto, tenantID, username, outDir)...)
	if err == nil {
		t.Fatalf("[%s] register in %s (%s) succeeded, want %q: %s", proto.name, tenantID, what, registrationClosedText, out)
	}
	if !strings.Contains(out, registrationClosedText) {
		t.Fatalf("[%s] register in %s (%s): output %s, want %q", proto.name, tenantID, what, out, registrationClosedText)
	}
	if _, serr := os.Stat(filepath.Join(outDir, "cert.pem")); serr == nil {
		t.Fatalf("[%s] a refused register in %s (%s) wrote a certificate", proto.name, tenantID, what)
	}
}

// runRegistrationCmd runs `qrdb tenant registration ...` as JSON, as conn
// (nil: the system Admin), and decodes the result.
func runRegistrationCmd(t *testing.T, node *multiProtoNode, proto multiProtocol, conn []string, args ...string) tenantRegistrationJSON {
	t.Helper()
	full := append([]string{"--output", "json", "tenant", "registration"}, args...)
	var (
		out string
		err error
	)
	if conn == nil {
		out, err = runCLIProto(t, node, proto, full...)
	} else {
		out, err = runQRDB(t, node.cli, conn, full...)
	}
	if err != nil {
		t.Fatalf("[%s] tenant registration %v: %v\noutput: %s", proto.name, args, err, out)
	}
	var got tenantRegistrationJSON
	if jerr := json.Unmarshal([]byte(out), &got); jerr != nil {
		t.Fatalf("[%s] decode tenant registration JSON: %v\noutput: %s", proto.name, jerr, out)
	}
	return got
}

func setTenantRegistration(t *testing.T, node *multiProtoNode, proto multiProtocol, conn []string, tenantID, mode, wantEffective string) {
	t.Helper()
	got := runRegistrationCmd(t, node, proto, conn, "set", tenantID, mode)
	if got.TenantID != tenantID || got.Mode != mode || got.Effective != wantEffective {
		t.Fatalf("[%s] tenant registration set %s %s = %+v, want mode %q effective %q", proto.name, tenantID, mode, got, mode, wantEffective)
	}
}

func requireTenantRegistration(t *testing.T, node *multiProtoNode, proto multiProtocol, conn []string, tenantID, wantMode, wantEffective string) {
	t.Helper()
	got := runRegistrationCmd(t, node, proto, conn, "get", tenantID)
	if got.TenantID != tenantID || got.Mode != wantMode || got.Effective != wantEffective {
		t.Fatalf("[%s] tenant registration get %s = %+v, want mode %q effective %q", proto.name, tenantID, got, wantMode, wantEffective)
	}
}
