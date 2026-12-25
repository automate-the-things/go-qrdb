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

package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// signedInitTenantService answers both halves of a signed init and records
// what the CLI sent.
type signedInitTenantService struct {
	*mockTenantService
	begin    *tenant.TenantBarrierInitBeginRequest
	complete *tenant.TenantBarrierInitCompleteRequest
}

func (m *signedInitTenantService) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	return tenant.ClusterIsolationPolicyOperatorAccess, nil
}

func (m *signedInitTenantService) SetClusterIsolationPolicy(context.Context, tenant.ClusterIsolationPolicy) error {
	return nil
}

func (s *signedInitTenantService) TenantBarrierInitBegin(_ context.Context, req *tenant.TenantBarrierInitBeginRequest) (*tenant.TenantBarrierInitBeginResult, error) {
	s.begin = req
	return &tenant.TenantBarrierInitBeginResult{
		TenantID:  req.TenantID,
		Strategy:  string(req.Strategy),
		Reference: []byte{0xde, 0xad},
		Statement: []byte("the statement"),
		ExpiresAt: time.Unix(1700000000, 0).UTC(),
	}, nil
}

func (s *signedInitTenantService) TenantBarrierInitComplete(_ context.Context, req *tenant.TenantBarrierInitCompleteRequest) (*tenant.TenantBarrierInitResult, error) {
	s.complete = req
	if !bytes.Equal(req.Reference, []byte{0xde, 0xad}) {
		return nil, &tenant.SignedInitError{TenantID: req.TenantID, Reason: tenant.SignedInitUnknown}
	}
	return &tenant.TenantBarrierInitResult{TenantID: req.TenantID, Strategy: "none"}, nil
}

// executeSignedInit runs `qrdb tenant <args>` against svc over the embedded
// transport and returns what it printed.
func executeSignedInit(t *testing.T, svc tenant.TenantServicer, format string, args ...string) (string, error) {
	t.Helper()
	tr, err := embedded.New(&noopKVService{}, newMockAdminService(), embedded.WithTenantService(svc))
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	sdkClient, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = sdkClient.Close() })

	var out bytes.Buffer
	oldClient, oldWriter, oldFormat := client, outputWriter, outputFormat
	t.Cleanup(func() { client, outputWriter, outputFormat = oldClient, oldWriter, oldFormat })
	client, outputWriter, outputFormat = sdkClient, &out, format

	root := &cobra.Command{Use: "qrdb", SilenceUsage: true, SilenceErrors: true}
	root.AddCommand(newTenantCmd())
	root.SetOut(io.Discard)
	root.SetErr(io.Discard)
	root.SetArgs(append([]string{"tenant"}, args...))
	err = root.ExecuteContext(context.Background())
	return out.String(), err
}

func writePublicKeyPEM(t *testing.T, blockType string, der []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "signer.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestTenantBarrierInitBegin_SendsTheCertificatesKeyAndPrintsTheStatement(t *testing.T) {
	certFile, _, pair := writeProofKeyPair(t)
	svc := &signedInitTenantService{mockTenantService: &mockTenantService{}}
	statementOut := filepath.Join(t.TempDir(), "statement.bin")

	out, err := executeSignedInit(t, svc, "json", "barrier-init-begin", "--id", "acme", "--strategy", "none",
		"--public-key", certFile, "--statement-out", statementOut)
	if err != nil {
		t.Fatalf("barrier-init-begin: %v", err)
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(svc.begin.SignerPublicKey, leaf.RawSubjectPublicKeyInfo) || svc.begin.TenantID != "acme" || svc.begin.Strategy != "none" {
		t.Fatalf("begin request = %+v", svc.begin)
	}
	var printed signedInitBeginOutput
	if err := json.Unmarshal([]byte(out), &printed); err != nil {
		t.Fatalf("json output %q: %v", out, err)
	}
	if printed.ReferenceHex != "dead" || printed.StatementHex != hex.EncodeToString([]byte("the statement")) {
		t.Fatalf("printed = %+v", printed)
	}
	if got, err := os.ReadFile(statementOut); err != nil || string(got) != "the statement" {
		t.Fatalf("--statement-out = %q, %v", got, err)
	}
}

func TestTenantBarrierInitBegin_PublicKeyBlockAndTableOutput(t *testing.T) {
	_, _, pair := writeProofKeyPair(t)
	spki, err := x509.MarshalPKIXPublicKey(pair.Leaf.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	svc := &signedInitTenantService{mockTenantService: &mockTenantService{}}
	out, err := executeSignedInit(t, svc, "table", "barrier-init-begin", "--id", "acme",
		"--public-key", writePublicKeyPEM(t, "PUBLIC KEY", spki))
	if err != nil {
		t.Fatalf("barrier-init-begin: %v", err)
	}
	if !bytes.Equal(svc.begin.SignerPublicKey, spki) {
		t.Fatal("a PUBLIC KEY block must be sent as its DER")
	}
	if !strings.Contains(out, "ReferenceHex: dead") || !strings.Contains(out, "StatementHex: ") {
		t.Fatalf("table output = %q", out)
	}
}

func TestTenantBarrierInitBegin_RefusesAnUnusablePublicKey(t *testing.T) {
	cases := map[string]string{
		"missing file":    filepath.Join(t.TempDir(), "absent.pem"),
		"not PEM":         writeRaw(t, "not pem"),
		"wrong block":     writePublicKeyPEM(t, "PRIVATE KEY", []byte{1}),
		"bad SPKI":        writePublicKeyPEM(t, "PUBLIC KEY", []byte{1}),
		"bad certificate": writePublicKeyPEM(t, "CERTIFICATE", []byte{1}),
	}
	for name, path := range cases {
		t.Run(name, func(t *testing.T) {
			svc := &signedInitTenantService{mockTenantService: &mockTenantService{}}
			if _, err := executeSignedInit(t, svc, "table", "barrier-init-begin", "--id", "acme", "--public-key", path); err == nil {
				t.Fatal("an unusable --public-key must be refused")
			}
			if svc.begin != nil {
				t.Fatal("a refused --public-key must not reach the node")
			}
		})
	}
}

func writeRaw(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "raw")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestTenantBarrierInitComplete_SendsTheSignature(t *testing.T) {
	svc := &signedInitTenantService{mockTenantService: &mockTenantService{}}
	out, err := executeSignedInit(t, svc, "table", "barrier-init-complete", "--id", "acme",
		"--reference-hex", "dead", "--sig-file", writeRaw(t, "sig"), "--passphrase", "pw")
	if err != nil {
		t.Fatalf("barrier-init-complete: %v", err)
	}
	if string(svc.complete.Signature) != "sig" || svc.complete.TenantID != "acme" {
		t.Fatalf("complete request = %+v", svc.complete)
	}
	if !strings.Contains(out, "OK") {
		t.Fatalf("output = %q; want OK", out)
	}
}

func TestTenantBarrierInitComplete_RefusesBadInput(t *testing.T) {
	svc := &signedInitTenantService{mockTenantService: &mockTenantService{}}
	if _, err := executeSignedInit(t, svc, "table", "barrier-init-complete", "--id", "acme",
		"--reference-hex", "zz", "--sig-file", writeRaw(t, "sig")); err == nil {
		t.Fatal("a non-hex reference must be refused")
	}
	var fre *FileReadError
	if _, err := executeSignedInit(t, svc, "table", "barrier-init-complete", "--id", "acme",
		"--reference-hex", "dead", "--sig-file", filepath.Join(t.TempDir(), "absent")); !errors.As(err, &fre) {
		t.Fatalf("a missing --sig-file err = %v; want *FileReadError", err)
	}
	if svc.complete != nil {
		t.Fatal("refused input must not reach the node")
	}
	var se *tenant.SignedInitError
	if _, err := executeSignedInit(t, svc, "table", "barrier-init-complete", "--id", "acme",
		"--reference-hex", "beef", "--sig-file", writeRaw(t, "sig")); !errors.As(err, &se) {
		t.Fatalf("an unknown reference err = %v; want *tenant.SignedInitError", err)
	}
}

func TestTenantBarrierRoster_SharesMustMatch(t *testing.T) {
	if _, err := tenantBarrierRoster(nil, nil, 3); err != nil {
		t.Fatalf("no roster: %v", err)
	}
	var iae *InvalidArgError
	if _, err := tenantBarrierRoster([]string{"alice"}, nil, 1); !errors.As(err, &iae) {
		t.Fatalf("a malformed --officers entry err = %v; want *InvalidArgError", err)
	}
}

// cliPlacementPolicies is the placement policy service behind the CLI
// tests: it records what was set and answers Get with what the test sets.
type cliPlacementPolicies struct {
	set    []placementpolicy.Policy
	setErr error
	policy placementpolicy.Policy
	found  bool
	getErr error
}

func (s *cliPlacementPolicies) Set(_ context.Context, p placementpolicy.Policy) (placementpolicy.Policy, error) {
	s.set = append(s.set, p)
	if s.setErr != nil {
		return placementpolicy.Policy{}, s.setErr
	}
	return p, nil
}

func (s *cliPlacementPolicies) Get(_ context.Context, _ string) (placementpolicy.Policy, bool, error) {
	return s.policy, s.found, s.getErr
}

// executePlacement runs `qrdb tenant placement <args>` against svc over the
// embedded transport and returns what it printed.
func executePlacement(t *testing.T, svc placementpolicy.Servicer, format string, args ...string) (string, error) {
	t.Helper()
	tr, err := embedded.New(&noopKVService{}, newMockAdminService(),
		embedded.WithTenantService(&mockTenantService{}), embedded.WithPlacementPolicies(svc))
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	sdkClient, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = sdkClient.Close() })

	var out bytes.Buffer
	oldClient, oldWriter, oldFormat := client, outputWriter, outputFormat
	t.Cleanup(func() { client, outputWriter, outputFormat = oldClient, oldWriter, oldFormat })
	client, outputWriter, outputFormat = sdkClient, &out, format

	root := &cobra.Command{Use: "qrdb", SilenceUsage: true, SilenceErrors: true}
	root.AddCommand(newTenantCmd())
	root.SetOut(io.Discard)
	root.SetErr(io.Discard)
	root.SetArgs(append([]string{"tenant", "placement"}, args...))
	err = root.ExecuteContext(context.Background())
	return out.String(), err
}

// placementFixture is acme's unsigned epoch 1 policy file and a P-256 key
// to sign it with, as PEM private and public key files.
type placementFixture struct {
	policyFile, keyFile, publicKeyFile string
	key                                *ecdsa.PrivateKey
}

func newPlacementFixture(t *testing.T) placementFixture {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	spki, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	f := placementFixture{
		policyFile: writeRaw(t, `{"tenant":"acme","epoch":1,"issued_at":1700000000,"nodes":["node-a","node-b","node-c"]}`),
		keyFile:    writeRaw(t, string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}))),
		key:        key,
	}
	f.publicKeyFile = writePublicKeyPEM(t, "PUBLIC KEY", spki)
	return f
}

func TestTenantPlacementPrepare_NamesTheSignerAndWritesTheMessage(t *testing.T) {
	f := newPlacementFixture(t)
	dir := t.TempDir()
	policyOut, messageOut := filepath.Join(dir, "named.json"), filepath.Join(dir, "message.bin")
	out, err := executePlacement(t, &cliPlacementPolicies{}, "json", "prepare",
		"--policy-file", f.policyFile, "--public-key", f.publicKeyFile, "--policy-out", policyOut, "--message-out", messageOut)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	var got struct {
		Policy     map[string]any `json:"policy"`
		MessageHex string         `json:"message_hex"`
	}
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("output %q: %v", out, err)
	}
	msg, err := os.ReadFile(messageOut)
	if err != nil || hex.EncodeToString(msg) != got.MessageHex || len(msg) == 0 {
		t.Fatalf("message file %x (%v), printed %s", msg, err, got.MessageHex)
	}
	named, err := os.ReadFile(policyOut)
	if err != nil {
		t.Fatal(err)
	}
	p, err := sdk.ParsePlacementPolicy(named)
	if err != nil || p.Tenant != "acme" || len(p.SignerSPKI) == 0 || p.Algorithm == "" {
		t.Fatalf("policy-out %+v (%v), want acme naming its signer", p, err)
	}
	if !bytes.Equal(p.Message(), msg) {
		t.Fatal("the message written is not the named policy's message")
	}

	yamlOut, err := executePlacement(t, &cliPlacementPolicies{}, "yaml", "prepare",
		"--policy-file", f.policyFile, "--public-key", f.publicKeyFile)
	if err != nil || !strings.Contains(yamlOut, "message_hex:") {
		t.Fatalf("prepare -o yaml = %q, %v", yamlOut, err)
	}
}

// TestTenantPlacementPrepare_NeedsNoServer runs prepare through the real
// root, whose PersistentPreRunE builds the client every other command uses,
// with no server listening: prepare reads and writes local files only, so on
// an offline signing workstation it still writes both outputs.
func TestTenantPlacementPrepare_NeedsNoServer(t *testing.T) {
	f := newPlacementFixture(t)
	dir := t.TempDir()
	policyOut, messageOut := filepath.Join(dir, "named.json"), filepath.Join(dir, "message.bin")

	var buf bytes.Buffer
	oldWriter := outputWriter
	outputWriter = &buf
	t.Cleanup(func() { outputWriter = oldWriter })
	root := newRootCmd()
	root.SetArgs([]string{"--server", "unix://" + filepath.Join(dir, "no-server.sock"), "--output", "json",
		"tenant", "placement", "prepare",
		"--policy-file", f.policyFile, "--public-key", f.publicKeyFile, "--policy-out", policyOut, "--message-out", messageOut})
	root.SetOut(&buf)
	root.SetErr(&buf)
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("prepare with no server: %v", err)
	}
	for _, path := range []string{policyOut, messageOut} {
		if info, err := os.Stat(path); err != nil || info.Size() == 0 {
			t.Fatalf("%s not written: %v", path, err)
		}
	}
	if !strings.Contains(buf.String(), "message_hex") {
		t.Fatalf("output %q; want the json prepare output", buf.String())
	}
}

func TestTenantPlacementPrepare_RefusesBadInput(t *testing.T) {
	f := newPlacementFixture(t)
	dir := t.TempDir()
	// An X25519 key's SPKI, written out as bytes: FIPS 140-only mode refuses
	// to generate or parse X25519 keys, and the FIPS job runs this test. Outside
	// it prepare parses the key and refuses it for naming no signature
	// algorithm; under it prepare refuses it at the parse.
	xspki := append([]byte{
		0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x6e, 0x03, 0x21, 0x00,
	}, bytes.Repeat([]byte{0x09}, 32)...)
	cases := map[string]struct {
		args []string
		want func(error) bool
	}{
		"missing policy file": {
			args: []string{"--policy-file", filepath.Join(dir, "absent.json"), "--public-key", f.publicKeyFile},
			want: func(err error) bool { var e *FileReadError; return errors.As(err, &e) },
		},
		"undecodable policy": {
			args: []string{"--policy-file", writeRaw(t, "{"), "--public-key", f.publicKeyFile},
			want: func(err error) bool { return err != nil },
		},
		"public key not PEM": {
			args: []string{"--policy-file", f.policyFile, "--public-key", writeRaw(t, "nope")},
			want: func(err error) bool { var e *InvalidArgError; return errors.As(err, &e) },
		},
		"key with no signature algorithm": {
			args: []string{"--policy-file", f.policyFile, "--public-key", writePublicKeyPEM(t, "PUBLIC KEY", xspki)},
			want: func(err error) bool { return err != nil },
		},
		"policy-out unwritable": {
			args: []string{"--policy-file", f.policyFile, "--public-key", f.publicKeyFile, "--policy-out", filepath.Join(dir, "absent", "p.json")},
			want: func(err error) bool { var e *FileWriteError; return errors.As(err, &e) },
		},
		"message-out unwritable": {
			args: []string{"--policy-file", f.policyFile, "--public-key", f.publicKeyFile, "--message-out", filepath.Join(dir, "absent", "m.bin")},
			want: func(err error) bool { var e *FileWriteError; return errors.As(err, &e) },
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := executePlacement(t, &cliPlacementPolicies{}, "json", append([]string{"prepare"}, tc.args...)...); !tc.want(err) {
				t.Fatalf("prepare: got %T %v", err, err)
			}
		})
	}
}

func TestTenantPlacementSet_SignsWithKeyOrAttachesSignature(t *testing.T) {
	f := newPlacementFixture(t)

	t.Run("key", func(t *testing.T) {
		svc := &cliPlacementPolicies{}
		out, err := executePlacement(t, svc, "table", "set", "acme", "--policy-file", f.policyFile, "--key", f.keyFile)
		if err != nil {
			t.Fatalf("set --key: %v", err)
		}
		if len(svc.set) != 1 || len(svc.set[0].Signature) == 0 || len(svc.set[0].SignerSPKI) == 0 {
			t.Fatalf("service got %+v, want one signed policy", svc.set)
		}
		if !strings.Contains(out, "Tenant:  acme") || !strings.Contains(out, "Found:   true") || !strings.Contains(out, "Policy:  {") {
			t.Fatalf("table output %q", out)
		}
	})
	t.Run("sig-file", func(t *testing.T) {
		dir := t.TempDir()
		policyOut, messageOut := filepath.Join(dir, "named.json"), filepath.Join(dir, "message.bin")
		if _, err := executePlacement(t, &cliPlacementPolicies{}, "json", "prepare",
			"--policy-file", f.policyFile, "--public-key", f.publicKeyFile, "--policy-out", policyOut, "--message-out", messageOut); err != nil {
			t.Fatalf("prepare: %v", err)
		}
		msg, err := os.ReadFile(messageOut)
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256(msg)
		sig, err := ecdsa.SignASN1(rand.Reader, f.key, digest[:])
		if err != nil {
			t.Fatal(err)
		}
		svc := &cliPlacementPolicies{}
		out, err := executePlacement(t, svc, "json", "set", "acme", "--policy-file", policyOut,
			"--sig-file", writeRaw(t, string(sig)))
		if err != nil {
			t.Fatalf("set --sig-file: %v", err)
		}
		if len(svc.set) != 1 || !bytes.Equal(svc.set[0].Signature, sig) {
			t.Fatalf("service got %+v, want the detached signature attached", svc.set)
		}
		var got placementPolicyOutput
		if err := json.Unmarshal([]byte(out), &got); err != nil || got.TenantID != "acme" || !got.Found || got.Policy == nil {
			t.Fatalf("json output %q (%v)", out, err)
		}
	})
	t.Run("as signed", func(t *testing.T) {
		svc := &cliPlacementPolicies{}
		out, err := executePlacement(t, svc, "yaml", "set", "acme", "--policy-file", f.policyFile)
		if err != nil || len(svc.set) != 1 || len(svc.set[0].Signature) != 0 || !strings.Contains(out, "tenant_id: acme") {
			t.Fatalf("set without a signer = %q, %v (sent %+v)", out, err, svc.set)
		}
	})
}

func TestTenantPlacementSet_RefusesBadInput(t *testing.T) {
	f := newPlacementFixture(t)
	dir := t.TempDir()
	cases := map[string]struct {
		svc  *cliPlacementPolicies
		args []string
		want func(error) bool
	}{
		"missing policy file": {
			args: []string{"--policy-file", filepath.Join(dir, "absent.json")},
			want: func(err error) bool { var e *FileReadError; return errors.As(err, &e) },
		},
		"missing key file": {
			args: []string{"--policy-file", f.policyFile, "--key", filepath.Join(dir, "absent.key")},
			want: func(err error) bool { return err != nil },
		},
		"missing sig file": {
			args: []string{"--policy-file", f.policyFile, "--sig-file", filepath.Join(dir, "absent.sig")},
			want: func(err error) bool { var e *FileReadError; return errors.As(err, &e) },
		},
		"signature over a policy naming no signer": {
			args: []string{"--policy-file", f.policyFile, "--sig-file", writeRaw(t, "\x01\x02\x03")},
			want: func(err error) bool { return err != nil },
		},
		"policy for another tenant": {
			args: []string{"--policy-file", writeRaw(t, `{"tenant":"other","epoch":1}`)},
			want: func(err error) bool { return err != nil },
		},
		"node refuses": {
			svc:  &cliPlacementPolicies{setErr: &placementpolicy.EpochConflictError{Tenant: "acme", Epoch: 1, Current: 1}},
			args: []string{"--policy-file", f.policyFile, "--key", f.keyFile},
			want: func(err error) bool { return err != nil },
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			svc := tc.svc
			if svc == nil {
				svc = &cliPlacementPolicies{}
			}
			_, err := executePlacement(t, svc, "json", append([]string{"set", "acme"}, tc.args...)...)
			if !tc.want(err) {
				t.Fatalf("set: got %T %v", err, err)
			}
			if tc.svc == nil && len(svc.set) != 0 {
				t.Fatalf("service called for refused input: %+v", svc.set)
			}
		})
	}
}

func TestTenantPlacementGet(t *testing.T) {
	stored := placementpolicy.Policy{Tenant: "acme", Epoch: 2, Nodes: []string{"node-a"}}

	out, err := executePlacement(t, &cliPlacementPolicies{policy: stored, found: true}, "json", "get", "acme")
	var got placementPolicyOutput
	if err != nil || json.Unmarshal([]byte(out), &got) != nil || !got.Found || got.TenantID != "acme" {
		t.Fatalf("get found = %q, %v", out, err)
	}
	if doc, ok := got.Policy.(map[string]any); !ok || doc["epoch"] != float64(2) {
		t.Fatalf("policy %v, want epoch 2", got.Policy)
	}

	out, err = executePlacement(t, &cliPlacementPolicies{}, "table", "get", "acme")
	if err != nil || !strings.Contains(out, "Found:   false") || strings.Contains(out, "Policy:") {
		t.Fatalf("get none = %q, %v", out, err)
	}

	if _, err := executePlacement(t, &cliPlacementPolicies{getErr: errors.New("store down")}, "json", "get", "acme"); err == nil {
		t.Fatal("get: the service's failure was not returned")
	}
	if _, err := executePlacement(t, &cliPlacementPolicies{}, "json", "get"); err == nil {
		t.Fatal("get without a tenant id succeeded")
	}
}

func TestPrintTenantPlacementPolicy_RefusesAnUndecodablePolicy(t *testing.T) {
	if err := printTenantPlacementPolicy(&transport.TenantPlacementPolicy{TenantID: "acme", Found: true, Policy: []byte("{")}); err == nil {
		t.Fatal("an undecodable policy printed")
	}
}
