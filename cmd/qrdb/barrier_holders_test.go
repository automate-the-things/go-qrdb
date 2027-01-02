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
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/fips140"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/authfactors"
	"github.com/jeremyhahn/go-qrdb/pkg/authfactors/factortest"
	"github.com/jeremyhahn/go-qrdb/pkg/authfactors/mtls"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony/ceremonytest"
	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

const cliFIDO = "fido2"

// cliHolderStack is a real Shamir barrier behind a real ceremony service,
// wired the way a composer wires them: the CLI's holder verbs run against it
// through the embedded transport.
type cliHolderStack struct {
	svc service.BarrierServicer
	// barrier backs svc (ceremony-backed) and is kept so a caller that
	// needs to initialize Shamir custody can do so through a plain,
	// non-ceremony service instead: svc's ceremony now refuses
	// BarrierInitializeShamir (go-qrdb#560 review item 8), the same way
	// it already refused BarrierInitialize.
	barrier *seal.StorageBarrier
}

func newCLIHolderStack(t *testing.T, threshold, total int) *cliHolderStack {
	t.Helper()
	ca, _ := ceremonytest.NewCA(t, "CLI Holder CA")
	shamirStrategy, err := seal.NewShamirStrategy(threshold, total)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	barrier, err := seal.NewStorageBarrier(log, seal.NewMemoryBackend(), seal.BarrierConfig{
		RootKeyPath: "root-key",
		Shamir:      &seal.ShamirConfig{Threshold: threshold, TotalShares: total},
	}, shamirStrategy)
	if err != nil {
		t.Fatal(err)
	}
	factors := authfactors.NewFactorRegistry()
	if err := factors.Register(factortest.New(cliFIDO, time.Minute)); err != nil {
		t.Fatal(err)
	}
	core, err := ceremony.NewCeremonyService(&ceremony.CeremonyConfig{DataDir: t.TempDir()}, barrier, log)
	if err != nil {
		t.Fatal(err)
	}
	core.SetCA(ca)
	core.SetTrustDomain(authtest.ClientTrustDomain)
	core.SetFactorRegistry(factors)
	pins := pintest.NewBackend(t)
	if err := pins.SetSOPIN("", cliSOPIN); err != nil {
		t.Fatal(err)
	}
	core.SetPINBackend(pins)
	return &cliHolderStack{svc: service.NewBarrierServiceWithCeremony(barrier, core), barrier: barrier}
}

// cliSOPIN is the barrier SO PIN the CLI holder stack provisions; rekey and
// revocation of the system barrier present it.
const cliSOPIN = "so-pin-1234"

// cliHolder is one holder's files: its certificate key, CSR, the certificate
// it is issued, an optional separate X25519 envelope key and an optional
// assertion authenticator.
type cliHolder struct {
	name, role string
	dir        string
	keyFile    string
	csrFile    string
	envFile    string
	encKEM     string
	encPubFile string
	encPrvFile string
	fido       *factortest.Authenticator
	cert       *x509.Certificate
}

func newCLIHolder(t *testing.T, name, role string, x25519, fido bool) *cliHolder {
	t.Helper()
	h := &cliHolder{name: name, role: role, dir: t.TempDir()}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	h.keyFile = h.write(t, "key.pem", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}))
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: "ignored"}}, key)
	if err != nil {
		t.Fatal(err)
	}
	h.csrFile = h.write(t, "csr.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csr}))
	h.envFile = filepath.Join(h.dir, "envelope.json")
	if x25519 {
		// The X25519 suite is refused under GODEBUG=fips140=only
		// (keydelivery.LookupSuite); this holder just needs SOME
		// separate envelope key to drive the lifecycle under test, so
		// fall back to the always-approved P-256 suite there. See
		// docs/seal/fips140-mode.md.
		kem := keydelivery.KEMX25519
		if fips140.Enforced() {
			kem = keydelivery.KEMP256
		}
		h.encKEM = kem
		suite, err := keydelivery.LookupSuite(kem)
		if err != nil {
			t.Fatal(err)
		}
		sk, err := suite.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		priv, err := sk.Bytes()
		if err != nil {
			t.Fatal(err)
		}
		h.encPubFile = h.write(t, "enc.pub", sk.PublicKey().Bytes())
		h.encPrvFile = h.write(t, "enc.key", priv)
	}
	if fido {
		if h.fido, err = factortest.NewAuthenticator(); err != nil {
			t.Fatal(err)
		}
	}
	return h
}

func (h *cliHolder) write(t *testing.T, name string, data []byte) string {
	t.Helper()
	p := filepath.Join(h.dir, name)
	if err := os.WriteFile(p, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// ctx is a context carrying the holder's certificate as the verified TLS
// peer, as a transport would bind it.
func (h *cliHolder) ctx() context.Context {
	return auth.WithTLSState(context.Background(), &tls.ConnectionState{PeerCertificates: []*x509.Certificate{h.cert}})
}

// registerArgs are the holder's enrolment flags.
func (h *cliHolder) registerArgs() []string {
	args := []string{"--username", h.name, "--role", h.role, "--csr-file", h.csrFile}
	if h.encPubFile != "" {
		args = append(args, "--encryption-kem", h.encKEM, "--encryption-key-file", h.encPubFile)
	}
	if h.fido != nil {
		params, _ := json.Marshal(h.fido.EnrollParams())
		args = append(args, "--factor", cliFIDO+"="+string(params), "--designated", cliFIDO)
	}
	return args
}

// submitArgs submit the holder's share to op, answering mtls with --key.
func (h *cliHolder) submitArgs(op string) []string {
	args := []string{"--op", op, "--username", h.name, "--envelope", h.envFile, "--key", h.keyFile}
	if h.encPrvFile != "" {
		args = append(args, "--encryption-key-file", h.encPrvFile)
	}
	return args
}

// runCLI executes the root command with ctx, capturing its output.
func runCLI(root *cobra.Command, ctx context.Context, args ...string) (string, error) {
	var buf bytes.Buffer
	savedWriter, savedFormat, savedClient := outputWriter, outputFormat, client
	outputWriter = &buf
	defer func() { outputWriter, outputFormat, client = savedWriter, savedFormat, savedClient }()
	root.SetArgs(args)
	root.SetOut(&buf)
	root.SetErr(&buf)
	err := root.ExecuteContext(ctx)
	return buf.String(), err
}

// mustCLI runs the CLI and fails on an error.
func mustCLI(t *testing.T, ctx context.Context, root func() *cobra.Command, args ...string) string {
	t.Helper()
	out, err := runCLI(root(), ctx, args...)
	if err != nil {
		t.Fatalf("qrdb %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return out
}

// submitViaFIDO runs the external-factor path: quorum begin, answer with the
// authenticator, then quorum submit with the challenge id and response file.
func submitViaFIDO(t *testing.T, root func() *cobra.Command, h *cliHolder, op string) string {
	t.Helper()
	out := mustCLI(t, context.Background(), root, "--output", "json", "barrier", "quorum", "begin", "--op", op, "--username", h.name)
	var ch transport.QuorumChallenge
	if err := json.Unmarshal([]byte(out), &ch); err != nil {
		t.Fatalf("challenge %q: %v", out, err)
	}
	if ch.Factor != cliFIDO {
		t.Fatalf("challenge factor = %q, want the designated %q", ch.Factor, cliFIDO)
	}
	resp := h.write(t, "response.bin", h.fido.Assert(ch.Nonce))
	args := []string{"barrier", "quorum", "submit", "--op", op, "--username", h.name, "--envelope", h.envFile,
		"--challenge-id", ch.ChallengeID, "--factor", cliFIDO, "--response-file", resp,
		"--response-metadata", `{"client":"cli-test"}`}
	if h.encPrvFile != "" {
		args = append(args, "--encryption-key-file", h.encPrvFile)
	}
	return mustCLI(t, context.Background(), root, args...)
}

// claimViaSplitHandshake runs claim-begin, signs outside the CLI, and
// completes with claim-complete.
func claimViaSplitHandshake(t *testing.T, root func() *cobra.Command, h *cliHolder) {
	t.Helper()
	out := mustCLI(t, h.ctx(), root, "--output", "json", "barrier", "officer", "claim-begin", "--username", h.name)
	var begin transport.ShareClaimBeginResponse
	if err := json.Unmarshal([]byte(out), &begin); err != nil {
		t.Fatal(err)
	}
	signer, err := readSigner(h.keyFile)
	if err != nil {
		t.Fatal(err)
	}
	// The external signer signs exactly the message claim-begin printed.
	var printed claimBeginOutput
	if err := json.Unmarshal([]byte(out), &printed); err != nil {
		t.Fatal(err)
	}
	msg, err := hex.DecodeString(printed.SignMessageHex)
	if err != nil {
		t.Fatal(err)
	}
	if want := ceremony.ShareClaimMessage(ceremony.ScopeSystem.ClaimLabel(), h.name, mustHexNonce(t, begin.NonceHex)); !bytes.Equal(msg, want) {
		t.Fatalf("claim-begin printed message %x, want %x", msg, want)
	}
	sig, err := mtls.SignNonce(signer, msg)
	if err != nil {
		t.Fatal(err)
	}
	sigFile := h.write(t, "sig.bin", sig)
	mustCLI(t, h.ctx(), root, "barrier", "officer", "claim-complete", "--username", h.name,
		"--nonce-hex", begin.NonceHex, "--sig-file", sigFile, "--out", h.envFile)
}

// TestHolderCLI_Lifecycle drives every system holder verb against a real
// barrier and ceremony: enrolment of officers and custodians, Shamir
// initialization, both claim flows, root-token and rekey quorums answered by
// the mtls factor and by an external assertion factor, and revocation.
func TestHolderCLI_Lifecycle(t *testing.T) {
	stack := newCLIHolderStack(t, 2, 3)
	root := func() *cobra.Command {
		return newTestRootCmdWithOpts(newMockKVService(), newMockAdminService(),
			embedded.WithBarrierService(stack.svc), embedded.WithPINBackend(pintest.NewBackend(t)))
	}
	alice := newCLIHolder(t, "alice", transport.RoleSecurityOfficer, false, false)
	carol := newCLIHolder(t, "carol", transport.RoleCustodian, true, true)
	erin := newCLIHolder(t, "erin", transport.RoleCustodian, false, false)
	holders := []*cliHolder{alice, carol, erin}

	for _, h := range holders {
		out := mustCLI(t, context.Background(), root, append([]string{"--output", "json", "barrier", "officer", "register"}, h.registerArgs()...)...)
		var resp transport.OfficerRegisterResponse
		if err := json.Unmarshal([]byte(out), &resp); err != nil {
			t.Fatalf("register %s: %q: %v", h.name, out, err)
		}
		cert, err := mtls.ParseCertificatePEM([]byte(resp.CertPEM))
		if err != nil || cert.Subject.CommonName != h.name {
			t.Fatalf("%s certificate: %v (CN %q)", h.name, err, cert.Subject.CommonName)
		}
		h.cert = cert
	}
	if out := mustCLI(t, context.Background(), root, "barrier", "officer", "register", "--username", "table-only", "--csr-file", newCLIHolder(t, "x", "so", false, false).csrFile); !strings.Contains(out, "CertPEM:") {
		t.Fatalf("register table output = %q", out)
	}
	// A plain, non-ceremony BarrierService over the same barrier, wired
	// into its OWN command tree: stack.svc's ceremony now refuses
	// BarrierInitializeShamir (go-qrdb#560 review item 8), the same way
	// it already refused BarrierInitialize -- an operator's `barrier
	// init-shamir` against a real ceremony-backed system barrier must be
	// refused and pointed at `qrdb init` instead. This test is driving
	// the holder-custody LIFECYCLE (enrolment, claim, quorum, rekey,
	// revocation), not that bootstrap gate, so it initializes custody
	// through the plain path precisely as the fixed BarrierService
	// requires; `root` (stack.svc, ceremony-backed) is unaffected and
	// still used for every verb below.
	plainRoot := func() *cobra.Command {
		return newTestRootCmdWithOpts(newMockKVService(), newMockAdminService(),
			embedded.WithBarrierService(service.NewBarrierService(stack.barrier)), embedded.WithPINBackend(pintest.NewBackend(t)))
	}
	mustCLI(t, context.Background(), plainRoot, "barrier", "init-shamir", "--threshold", "2", "--total", "4")

	claimAll := func() {
		t.Helper()
		// A claim refuses to overwrite the envelope of an earlier split.
		for _, h := range holders {
			h.envFile = filepath.Join(t.TempDir(), "envelope.json")
		}
		mustCLI(t, alice.ctx(), root, "barrier", "officer", "claim", "--username", alice.name, "--key", alice.keyFile, "--out", alice.envFile)
		mustCLI(t, carol.ctx(), root, "barrier", "officer", "claim", "--username", carol.name, "--key", carol.keyFile, "--out", carol.envFile)
		claimViaSplitHandshake(t, root, erin)
	}
	claimAll()
	if out := mustCLI(t, context.Background(), root, "barrier", "officer", "list"); !strings.Contains(out, "carol") || !strings.Contains(out, "role=custodian") {
		t.Fatalf("list = %q", out)
	}

	// Root token: alice answers mtls, carol her FIDO2 assertion.
	mustCLI(t, context.Background(), root, append([]string{"barrier", "quorum", "submit"}, alice.submitArgs(transport.OpRootToken)...)...)
	if out := submitViaFIDO(t, root, carol, transport.OpRootToken); !strings.Contains(out, "RootToken:") {
		t.Fatalf("root-token completion = %q", out)
	}

	// A rekey needs a fresh quorum; the new split must be claimed again.
	if out := mustCLI(t, context.Background(), root, "barrier", "rekey", "--threshold", "2", "--so-pin-file", testPINFile(t, cliSOPIN)); !strings.Contains(out, "Round:") {
		t.Fatalf("rekey start = %q", out)
	}
	mustCLI(t, context.Background(), root, append([]string{"barrier", "quorum", "submit"}, alice.submitArgs(transport.OpRekey)...)...)
	if out := mustCLI(t, context.Background(), root, append([]string{"--output", "yaml", "barrier", "quorum", "submit"}, erin.submitArgs(transport.OpRekey)...)...); !strings.Contains(out, "complete: true") {
		t.Fatalf("rekey completion = %q", out)
	}
	claimAll()

	// Revoking erin is a quorum-gated rekey of the remaining holders.
	if out := mustCLI(t, context.Background(), root, "barrier", "officer", "revoke", "--username", "erin", "--threshold", "2", "--so-pin-file", testPINFile(t, cliSOPIN)); !strings.Contains(out, "Removing:   erin") {
		t.Fatalf("revoke = %q", out)
	}
	mustCLI(t, context.Background(), root, append([]string{"barrier", "quorum", "submit"}, alice.submitArgs(transport.OpRekey)...)...)
	if out := submitViaFIDO(t, root, carol, transport.OpRekey); !strings.Contains(out, "NewSplit:") {
		t.Fatalf("revocation completion = %q", out)
	}
	if out := mustCLI(t, context.Background(), root, "barrier", "officer", "list"); strings.Contains(out, "erin") {
		t.Fatalf("erin is still enrolled: %q", out)
	}
}

// TestHolderCLI_Refusals covers the verbs' local validation and file errors.
func TestHolderCLI_Refusals(t *testing.T) {
	stack := newCLIHolderStack(t, 2, 3)
	root := func() *cobra.Command {
		return newTestRootCmdWithOpts(newMockKVService(), newMockAdminService(), embedded.WithBarrierService(stack.svc))
	}
	h := newCLIHolder(t, "alice", transport.RoleSecurityOfficer, false, false)
	missing := filepath.Join(t.TempDir(), "missing")

	var invalid *InvalidArgError
	var fileErr *HolderFileError
	var missingArg *MissingArgError
	for name, tc := range map[string]struct {
		args   []string
		target any
	}{
		"bad domain":        {[]string{"barrier", "officer", "list", "--domain", "bogus"}, &invalid},
		"recovery listing":  {[]string{"barrier", "officer", "list", "--domain", "recovery"}, &invalid},
		"missing csr":       {[]string{"barrier", "officer", "register", "--username", "u", "--csr-file", missing}, &fileErr},
		"missing enc key":   {[]string{"barrier", "officer", "register", "--username", "u", "--csr-file", h.csrFile, "--encryption-key-file", missing}, &fileErr},
		"bad factor params": {[]string{"barrier", "officer", "register", "--username", "u", "--csr-file", h.csrFile, "--factor", "fido2={"}, &invalid},
		"missing key":       {[]string{"barrier", "officer", "claim", "--username", "u", "--key", missing, "--out", missing}, &fileErr},
		"missing sig":       {[]string{"barrier", "officer", "claim-complete", "--username", "u", "--nonce-hex", "ab", "--sig-file", missing, "--out", missing}, &fileErr},
		"missing envelope":  {[]string{"barrier", "quorum", "submit", "--op", "unseal", "--username", "u", "--envelope", missing}, &fileErr},
		"no factor answer":  {[]string{"barrier", "quorum", "submit", "--op", "unseal", "--username", "u", "--envelope", h.csrFile}, &missingArg},
		"challenge without response": {[]string{"barrier", "quorum", "submit", "--op", "unseal", "--username", "u", "--envelope", h.csrFile,
			"--challenge-id", "c1"}, &missingArg},
		"bad metadata": {[]string{"barrier", "quorum", "submit", "--op", "unseal", "--username", "u", "--envelope", h.csrFile,
			"--response-metadata", "[1]"}, &invalid},
		"missing response file": {[]string{"barrier", "quorum", "submit", "--op", "unseal", "--username", "u", "--envelope", h.csrFile,
			"--response-file", missing}, &fileErr},
		"missing submit key": {[]string{"barrier", "quorum", "submit", "--op", "unseal", "--username", "u", "--envelope", h.csrFile,
			"--key", missing}, &fileErr},
		"missing submit enc key": {[]string{"barrier", "quorum", "submit", "--op", "unseal", "--username", "u", "--envelope", h.csrFile,
			"--encryption-key-file", missing}, &fileErr},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := runCLI(root(), context.Background(), tc.args...)
			if err == nil || !errors.As(err, tc.target) {
				t.Fatalf("err = %v (%T)", err, err)
			}
		})
	}

	// A claim over a connection that presents no certificate is refused.
	if _, err := runCLI(root(), context.Background(), "barrier", "officer", "claim-begin", "--username", "alice"); err == nil {
		t.Fatal("a claim without a client certificate was answered")
	}
	// A key that signs is required to answer; a malformed envelope is refused.
	if _, err := openEnvelope([]byte("not an envelope"), nil, nil); err == nil {
		t.Fatal("a malformed envelope opened")
	}
	if _, err := signClaim(nil, systemHolders{domain: transport.DomainUnseal}, "alice", "zz"); err == nil {
		t.Fatal("a non-hex nonce was signed")
	}
	if _, err := claimMessageHex(systemHolders{domain: transport.DomainUnseal}, "alice", "zz"); err == nil {
		t.Fatal("a non-hex nonce produced a claim message")
	}
	if (&HolderFileError{Path: "p", Err: errors.New("x")}).Error() == "" {
		t.Fatal("HolderFileError must describe itself")
	}
}

// TestHolderCLI_TenantVerbs drives the tenant-scoped verbs through the tenant
// service, with a real envelope for the submission.
func TestHolderCLI_TenantVerbs(t *testing.T) {
	var submitted *seal.HolderSubmission
	svc := &mockTenantService{
		officerRegisterFn: func(_ context.Context, id string, r *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error) {
			if id != "acme" || r.Username != "carol" {
				t.Fatalf("register %s %+v", id, r)
			}
			return &ceremony.RegisterOfficerResult{CertPEM: []byte("cert"), Role: r.Role}, nil
		},
		officerListFn: func(context.Context, string) ([]*ceremony.OfficerStatus, error) {
			return []*ceremony.OfficerStatus{{Username: "carol", ClaimedAt: time.Now()}}, nil
		},
		shareClaimBeginFn: func(context.Context, string, string, string) (*ceremony.ChallengeResponse, error) {
			return &ceremony.ChallengeResponse{Nonce: []byte{0xab}}, nil
		},
		shareClaimCompleteFn: func(context.Context, string, string, string, []byte, string) (*ceremony.ShareClaimResult, error) {
			return &ceremony.ShareClaimResult{ShareIndex: 1, Envelope: []byte("sealed")}, nil
		},
		quorumBeginFn: func(_ context.Context, _ string, op seal.QuorumOp, u, f string) (*ceremony.QuorumChallenge, error) {
			return &ceremony.QuorumChallenge{ChallengeID: "c1", Op: op, Holder: u, Factor: "mtls", Nonce: []byte{1, 2, 3}}, nil
		},
		quorumSubmitFn: func(_ context.Context, _ string, sub *seal.HolderSubmission) (*seal.QuorumOutcome, error) {
			cp := *sub
			cp.Share = append([]byte(nil), sub.Share...)
			submitted = &cp
			return &seal.QuorumOutcome{Domain: sub.Domain, Op: sub.Op, Required: 2, Submitted: 1}, nil
		},
		rekeyStartFn: func(context.Context, string, int, seal.FactorPolicy) (*seal.QuorumRoundInfo, error) {
			return &seal.QuorumRoundInfo{Op: seal.OpRekey, Required: 2, NewThreshold: 2}, nil
		},
		officerRevokeFn: func(_ context.Context, _, u string, _ int) (*seal.QuorumRoundInfo, error) {
			return &seal.QuorumRoundInfo{Op: seal.OpRekey, Required: 2, Remove: []string{u}}, nil
		},
	}
	root := func() *cobra.Command {
		return newTestRootCmdWithOpts(newMockKVService(), newMockAdminService(), embedded.WithTenantService(svc))
	}
	carol := newCLIHolder(t, "carol", transport.RoleCustodian, false, false)
	carol.cert = selfSignedCert(t)

	mustCLI(t, context.Background(), root, append([]string{"tenant", "barrier-officer", "register", "--tenant-id", "acme"}, carol.registerArgs()...)...)
	if out := mustCLI(t, context.Background(), root, "tenant", "barrier-officer", "list", "--tenant-id", "acme"); !strings.Contains(out, "carol") {
		t.Fatalf("list = %q", out)
	}
	mustCLI(t, carol.ctx(), root, "tenant", "barrier-officer", "claim", "--tenant-id", "acme", "--username", "carol", "--key", carol.keyFile, "--out", carol.envFile)
	if env, err := os.ReadFile(carol.envFile); err != nil || string(env) != "sealed" {
		t.Fatalf("claimed envelope = %q, %v", env, err)
	}
	mustCLI(t, carol.ctx(), root, "tenant", "barrier-officer", "claim-begin", "--tenant-id", "acme", "--username", "carol")
	sig := carol.write(t, "sig", []byte("sig"))
	mustCLI(t, carol.ctx(), root, "tenant", "barrier-officer", "claim-complete", "--tenant-id", "acme", "--username", "carol",
		"--nonce-hex", hex.EncodeToString([]byte{0xab}), "--sig-file", sig, "--out", carol.envFile+".completed")
	mustCLI(t, context.Background(), root, "tenant", "barrier-quorum", "begin", "--tenant-id", "acme", "--op", "unseal", "--username", "carol")
	if out := mustCLI(t, context.Background(), root, "tenant", "barrier-rekey", "--tenant-id", "acme", "--threshold", "2"); !strings.Contains(out, "NewThreshold: 2") {
		t.Fatalf("rekey = %q", out)
	}
	if out := mustCLI(t, context.Background(), root, "tenant", "barrier-officer", "revoke", "--tenant-id", "acme", "--username", "erin"); !strings.Contains(out, "erin") {
		t.Fatalf("revoke = %q", out)
	}
	// The submission opens a real envelope: seal one to carol's key.
	envelope := realEnvelopeFor(t, carol)
	if err := os.WriteFile(carol.envFile, envelope, 0o600); err != nil {
		t.Fatal(err)
	}
	mustCLI(t, context.Background(), root, append([]string{"tenant", "barrier-quorum", "submit", "--tenant-id", "acme"}, carol.submitArgs(transport.OpUnseal)...)...)
	if submitted == nil || submitted.Holder != "carol" || len(submitted.Share) == 0 || submitted.Proof.Factor != mtls.Name {
		t.Fatalf("submission = %+v", submitted)
	}
}

// selfSignedCert returns a throwaway certificate for a TLS peer.
func selfSignedCert(t *testing.T) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(9), Subject: pkix.Name{CommonName: "peer"},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

// realEnvelopeFor enrols h on a real stack, initializes custody, and returns
// the envelope h claims there: a genuine envelope sealed to h's key.
func realEnvelopeFor(t *testing.T, h *cliHolder) []byte {
	t.Helper()
	stack := newCLIHolderStack(t, 2, 2)
	ctx := context.Background()
	other := newCLIHolder(t, "other", transport.RoleSecurityOfficer, false, false)
	var cert *x509.Certificate
	for _, holder := range []*cliHolder{h, other} {
		csr, err := os.ReadFile(holder.csrFile)
		if err != nil {
			t.Fatal(err)
		}
		res, err := stack.svc.BarrierOfficerRegister(ctx, seal.DomainUnseal, &service.BarrierOfficerRegisterRequest{Username: holder.name, CSRPEM: csr})
		if err != nil {
			t.Fatal(err)
		}
		if holder == h {
			if cert, err = mtls.ParseCertificatePEM(res.CertPEM); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := service.NewBarrierService(stack.barrier).BarrierInitializeShamir(ctx, 2, 2, ""); err != nil {
		t.Fatal(err)
	}
	return serviceClaim(t, stack.svc, h, cert)
}

// serviceClaim claims h's envelope straight from svc, presenting cert as the
// connection's certificate, and returns the envelope.
func serviceClaim(t *testing.T, svc service.BarrierServicer, h *cliHolder, cert *x509.Certificate) []byte {
	t.Helper()
	ctx := context.Background()
	thumb := mtls.Thumbprint(cert.Raw)
	begin, err := svc.BarrierShareClaimBegin(ctx, seal.DomainUnseal, h.name, thumb)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := readSigner(h.keyFile)
	if err != nil {
		t.Fatal(err)
	}
	sig, err := signClaim(signer, systemHolders{domain: transport.DomainUnseal}, h.name, begin.NonceHex)
	if err != nil {
		t.Fatal(err)
	}
	res, err := svc.BarrierShareClaimComplete(ctx, seal.DomainUnseal, h.name, begin.NonceHex, sig, thumb)
	if err != nil {
		t.Fatal(err)
	}
	return res.Envelope
}

// mustHexNonce decodes a hex claim nonce.
func mustHexNonce(t *testing.T, nonceHex string) []byte {
	t.Helper()
	nonce, err := hex.DecodeString(nonceHex)
	if err != nil {
		t.Fatal(err)
	}
	return nonce
}

// TestHolderCLI_EveryVerbRefusesABadDomain: each system holder verb resolves
// its target from --domain first, so an unknown domain is refused locally by
// every verb, before any file is read or any call is made.
func TestHolderCLI_EveryVerbRefusesABadDomain(t *testing.T) {
	stack := newCLIHolderStack(t, 2, 3)
	root := func() *cobra.Command {
		return newTestRootCmdWithOpts(newMockKVService(), newMockAdminService(), embedded.WithBarrierService(stack.svc))
	}
	for _, verb := range [][]string{
		{"officer", "register", "--username", "u", "--csr-file", "x"},
		{"officer", "claim", "--username", "u", "--key", "x", "--out", "x"},
		{"officer", "claim-begin", "--username", "u"},
		{"officer", "claim-complete", "--username", "u", "--nonce-hex", "ab", "--sig-file", "x", "--out", "x"},
		{"officer", "revoke", "--username", "u", "--threshold", "2"},
		{"rekey", "--threshold", "2"},
		{"quorum", "begin", "--op", "unseal", "--username", "u"},
		{"quorum", "submit", "--op", "unseal", "--username", "u", "--envelope", "x"},
	} {
		args := append(append([]string{"barrier"}, verb...), "--domain", "bogus")
		var invalid *InvalidArgError
		if _, err := runCLI(root(), context.Background(), args...); !errors.As(err, &invalid) || invalid.Arg != "--domain" {
			t.Errorf("qrdb %s = %v, want an InvalidArgError on --domain", strings.Join(args, " "), err)
		}
	}
}

// TestHolderCLI_ServerRefusalsReachTheCaller: what the barrier refuses --
// a duplicate enrolment, a claim by a name never enrolled, a quorum, rekey or
// revocation before custody is initialized, a submission whose challenge
// cannot be issued and an envelope that does not parse -- comes back from
// every verb as an error, never as output.
func TestHolderCLI_ServerRefusalsReachTheCaller(t *testing.T) {
	stack := newCLIHolderStack(t, 2, 3)
	root := func() *cobra.Command {
		return newTestRootCmdWithOpts(newMockKVService(), newMockAdminService(),
			embedded.WithBarrierService(stack.svc), embedded.WithPINBackend(pintest.NewBackend(t)))
	}
	alice := newCLIHolder(t, "alice", transport.RoleSecurityOfficer, false, false)
	out := mustCLI(t, context.Background(), root, append([]string{"--output", "json", "barrier", "officer", "register"}, alice.registerArgs()...)...)
	var resp transport.OfficerRegisterResponse
	if err := json.Unmarshal([]byte(out), &resp); err != nil {
		t.Fatal(err)
	}
	if alice.cert, _ = mtls.ParseCertificatePEM([]byte(resp.CertPEM)); alice.cert == nil {
		t.Fatal("alice's certificate did not parse")
	}
	sig := alice.write(t, "sig.bin", []byte("sig"))
	response := alice.write(t, "response.bin", []byte("response"))

	for name, tc := range map[string]struct {
		ctx  context.Context
		args []string
	}{
		"duplicate enrolment":   {context.Background(), append([]string{"barrier", "officer", "register"}, alice.registerArgs()...)},
		"claim of a stranger":   {alice.ctx(), []string{"barrier", "officer", "claim", "--username", "mallory", "--key", alice.keyFile, "--out", alice.envFile}},
		"begin by a stranger":   {alice.ctx(), []string{"barrier", "officer", "claim-begin", "--username", "mallory"}},
		"complete by stranger":  {alice.ctx(), []string{"barrier", "officer", "claim-complete", "--username", "mallory", "--nonce-hex", "ab", "--sig-file", sig, "--out", alice.envFile}},
		"quorum before custody": {context.Background(), []string{"barrier", "quorum", "begin", "--op", "unseal", "--username", "alice"}},
		"rekey before custody":  {context.Background(), []string{"barrier", "rekey", "--threshold", "2", "--so-pin-file", testPINFile(t, cliSOPIN)}},
		"revoke before custody": {context.Background(), []string{"barrier", "officer", "revoke", "--username", "alice", "--threshold", "2", "--so-pin-file", testPINFile(t, cliSOPIN)}},
		"submit, no challenge":  {context.Background(), []string{"barrier", "quorum", "submit", "--op", "unseal", "--username", "alice", "--envelope", alice.csrFile, "--key", alice.keyFile}},
		"submit, bad envelope": {context.Background(), []string{"barrier", "quorum", "submit", "--op", "unseal", "--username", "alice", "--envelope", alice.csrFile,
			"--challenge-id", "c1", "--factor", cliFIDO, "--response-file", response}},
	} {
		if out, err := runCLI(root(), tc.ctx, tc.args...); err == nil {
			t.Errorf("%s: answered %q, want a refusal", name, out)
		}
	}
}

// TestHolderCLI_RecoveryDomain: --domain recovery routes enrolment and both
// claim halves to the recovery holders, and the claim message the CLI prints
// for an external signer is bound to the recovery scope's label, not the
// unseal domain's.
func TestHolderCLI_RecoveryDomain(t *testing.T) {
	stack := newCLIHolderStack(t, 2, 3)
	root := func() *cobra.Command {
		return newTestRootCmdWithOpts(newMockKVService(), newMockAdminService(), embedded.WithBarrierService(stack.svc))
	}
	if got := (systemHolders{domain: transport.DomainRecovery}).claimLabel(); got != ceremony.ScopeRecovery.ClaimLabel() || got == ceremony.ScopeSystem.ClaimLabel() {
		t.Fatalf("recovery claim label = %q", got)
	}
	rita := newCLIHolder(t, "rita", transport.RoleCustodian, false, false)
	out := mustCLI(t, context.Background(), root, append([]string{"--output", "json", "barrier", "officer", "register", "--domain", "recovery"}, rita.registerArgs()...)...)
	var resp transport.OfficerRegisterResponse
	if err := json.Unmarshal([]byte(out), &resp); err != nil {
		t.Fatalf("recovery register %q: %v", out, err)
	}
	if rita.cert, _ = mtls.ParseCertificatePEM([]byte(resp.CertPEM)); rita.cert == nil {
		t.Fatal("rita's certificate did not parse")
	}
	// Before custody is initialized there is no share to claim: both halves
	// reach the recovery service, and it refuses.
	if _, err := runCLI(root(), rita.ctx(), "barrier", "officer", "claim-begin", "--domain", "recovery", "--username", "rita"); err == nil {
		t.Fatal("a recovery claim before custody was answered")
	}
	sig := rita.write(t, "sig.bin", []byte("sig"))
	if _, err := runCLI(root(), rita.ctx(), "barrier", "officer", "claim-complete", "--domain", "recovery", "--username", "rita",
		"--nonce-hex", "ab", "--sig-file", sig, "--out", rita.envFile); err == nil {
		t.Fatal("a recovery claim completion before custody was answered")
	}
}

// countingHolders counts the claim requests it is sent and answers a complete
// with an envelope, or with completeErr when it is set. onComplete runs first:
// it is what happens to --out while the claim is under way.
type countingHolders struct {
	holderTarget
	begins, completes int
	completeErr       error
	onComplete        func()
}

func (c *countingHolders) claimLabel() string { return "test" }

func (c *countingHolders) claimBegin(context.Context, string) (*transport.ShareClaimBeginResponse, error) {
	c.begins++
	return &transport.ShareClaimBeginResponse{NonceHex: "ab"}, nil
}

func (c *countingHolders) claimComplete(context.Context, string, string, []byte) (*transport.ShareClaimCompleteResponse, error) {
	c.completes++
	if c.onComplete != nil {
		c.onComplete()
	}
	if c.completeErr != nil {
		return nil, c.completeErr
	}
	return &transport.ShareClaimCompleteResponse{ShareIndex: 1, Envelope: []byte("sealed")}, nil
}

// lostEnvelope is an envelope whose bytes no text form carries as they are.
var lostEnvelope = &transport.ShareClaimCompleteResponse{ShareIndex: 3, Envelope: []byte("sea\x00\xff\nled")}

// holderFormats decodes the envelope printed in each output format.
var holderFormats = map[string]func(printed []byte) ([]byte, error){
	"table": func(printed []byte) ([]byte, error) {
		_, after, _ := strings.Cut(string(printed), "EnvelopeBase64: ")
		line, _, _ := strings.Cut(after, "\n")
		return base64.StdEncoding.DecodeString(line)
	},
	"json": func(printed []byte) ([]byte, error) {
		var out struct {
			Envelope string `json:"envelope"`
		}
		if err := json.Unmarshal(printed, &out); err != nil {
			return nil, err
		}
		return base64.StdEncoding.DecodeString(out.Envelope)
	},
	"yaml": func(printed []byte) ([]byte, error) {
		_, after, _ := strings.Cut(string(printed), "envelope: ")
		line, _, _ := strings.Cut(after, "\n")
		return base64.StdEncoding.DecodeString(strings.Trim(line, `"'`))
	},
}

// errWriteRefused is the write error of a faultyFile.
var errWriteRefused = errors.New("write refused")

// faultyFile is an --out file whose writes stop after one byte when failWrite
// is set. Closing it runs onClose on its path and returns closeErr.
type faultyFile struct {
	*os.File
	failWrite bool
	onClose   func(path string)
	closeErr  error
}

func (f *faultyFile) Write(p []byte) (int, error) {
	if !f.failWrite {
		return f.File.Write(p)
	}
	n, err := f.File.Write(p[:1])
	return n, errors.Join(errWriteRefused, err)
}

func (f *faultyFile) Close() error {
	err := f.File.Close()
	if f.onClose != nil {
		f.onClose(f.Name())
	}
	return errors.Join(err, f.closeErr)
}

// failWriteEnvelope runs writeEnvelope in format on a file that refuses the
// write, after between has run, with stdout as the command's output and stderr
// as its standard error. It returns the path and the error.
func failWriteEnvelope(t *testing.T, format string, stdout io.Writer, stderr *os.File, between func(path string)) (string, error) {
	t.Helper()
	file := &faultyFile{File: createTemp(t), failWrite: true}
	between(file.Name())
	return runWriteEnvelope(t, file, format, stdout, stderr)
}

// runWriteEnvelope runs writeEnvelope in format on file, which must fail, with
// stdout as the command's output and stderr as its standard error. It returns
// file's path and the error.
func runWriteEnvelope(t *testing.T, file outFile, format string, stdout io.Writer, stderr *os.File) (string, error) {
	t.Helper()
	path := file.Name()
	savedWriter, savedFormat, savedErr := outputWriter, outputFormat, os.Stderr
	outputWriter, outputFormat, os.Stderr = stdout, format, stderr
	defer func() { outputWriter, outputFormat, os.Stderr = savedWriter, savedFormat, savedErr }()
	err := writeEnvelope(file, lostEnvelope)
	var fileErr *HolderFileError
	if !errors.As(err, &fileErr) || fileErr.Path != path {
		t.Errorf("err = %v, want a HolderFileError on %s", err, path)
	}
	return path, err
}

// createTemp returns a new open file.
func createTemp(t *testing.T) *os.File {
	t.Helper()
	file, err := os.Create(filepath.Join(t.TempDir(), "file"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	return file
}

// refusingWriter fails every write with err.
type refusingWriter struct{ err error }

func (w refusingWriter) Write([]byte) (int, error) { return 0, w.err }

// TestWriteEnvelope_FailedWritePrintsTheEnvelope: the server gave the envelope
// out for the only time, so a write that fails prints it in a form that decodes
// to the same bytes, reports the error, and empties the file it leaves.
func TestWriteEnvelope_FailedWritePrintsTheEnvelope(t *testing.T) {
	for format, decode := range holderFormats {
		t.Run(format, func(t *testing.T) {
			var stdout bytes.Buffer
			path, err := failWriteEnvelope(t, format, &stdout, createTemp(t), func(string) {})
			if !errors.Is(err, errWriteRefused) || !errors.Is(err, errOutEmpty) {
				t.Errorf("err = %v, want the write error and %v", err, errOutEmpty)
			}
			if got, err := decode(stdout.Bytes()); err != nil || !bytes.Equal(got, lostEnvelope.Envelope) {
				t.Errorf("printed %q, which decodes to %q, %v; want the envelope", stdout.String(), got, err)
			}
			wantEmptyFile(t, path)
		})
	}
}

// TestWriteEnvelope_FailedWriteKeepsAnotherFile: a failed write touches only
// the file the command created, whenever another one takes its path.
func TestWriteEnvelope_FailedWriteKeepsAnotherFile(t *testing.T) {
	t.Run("before the write", func(t *testing.T) {
		path, err := failWriteEnvelope(t, "table", io.Discard, createTemp(t), func(path string) { replaceFile(t, path) })
		if !errors.Is(err, errOutReplaced) {
			t.Errorf("err = %v, want %v", err, errOutReplaced)
		}
		wantOtherFile(t, path)
	})
	for name, replace := range outReplacements {
		t.Run("during the cleanup, "+name, func(t *testing.T) {
			file := &faultyFile{File: createTemp(t), failWrite: true, onClose: func(path string) { replace(t, path) }}
			path, err := runWriteEnvelope(t, file, "table", io.Discard, createTemp(t))
			if !errors.Is(err, errOutReplaced) || errors.Is(err, errOutEmpty) {
				t.Errorf("err = %v, want %v and no advice to remove the file", err, errOutReplaced)
			}
			wantOtherFile(t, path)
		})
	}
}

// TestWriteEnvelope_ReplacedDuringClose: an envelope whose path names another
// file once it is closed is printed, not reported as written there.
func TestWriteEnvelope_ReplacedDuringClose(t *testing.T) {
	for name, replace := range outReplacements {
		t.Run(name, func(t *testing.T) {
			var stdout bytes.Buffer
			file := &faultyFile{File: createTemp(t), onClose: func(path string) { replace(t, path) }}
			path, err := runWriteEnvelope(t, file, "table", &stdout, createTemp(t))
			if !errors.Is(err, errOutReplaced) {
				t.Errorf("err = %v, want %v", err, errOutReplaced)
			}
			if got, err := holderFormats["table"](stdout.Bytes()); err != nil || !bytes.Equal(got, lostEnvelope.Envelope) {
				t.Errorf("printed %q, which decodes to %q, %v; want the envelope", stdout.String(), got, err)
			}
			wantOtherFile(t, path)
		})
	}
}

// TestWriteEnvelope_FileNotChecked: when the command cannot tell whether the
// path names its file, the error does not advise to remove what is there.
func TestWriteEnvelope_FileNotChecked(t *testing.T) {
	closed := createTemp(t)
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}
	_, err := runWriteEnvelope(t, closed, "table", io.Discard, createTemp(t))
	if !errors.Is(err, os.ErrClosed) || errors.Is(err, errOutEmpty) || errors.Is(err, errOutPartial) {
		t.Errorf("err = %v, want %v and no advice to remove the file", err, os.ErrClosed)
	}
}

// TestWriteEnvelope_FileNotEmptied: a file that can be neither written nor
// emptied, or that fails to close, is not reported as empty.
func TestWriteEnvelope_FileNotEmptied(t *testing.T) {
	readOnly, err := os.Open(createTemp(t).Name())
	if err != nil {
		t.Fatal(err)
	}
	for name, file := range map[string]outFile{
		"truncate fails": readOnly,
		"close fails":    &faultyFile{File: createTemp(t), closeErr: errors.New("close refused")},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := runWriteEnvelope(t, file, "table", io.Discard, createTemp(t))
			if !errors.Is(err, errOutPartial) || errors.Is(err, errOutEmpty) {
				t.Errorf("err = %v, want %v", err, errOutPartial)
			}
		})
	}
}

// TestWriteEnvelope_FailedPrintFallsBackToStderr: when the envelope can be
// neither written nor printed to standard output, it goes to standard error;
// when that fails too, the error says that nobody has it.
func TestWriteEnvelope_FailedPrintFallsBackToStderr(t *testing.T) {
	const undelivered = "envelope was not delivered"
	refusal := errors.New("output refused")
	for format, decode := range holderFormats {
		t.Run(format, func(t *testing.T) {
			stderr := createTemp(t)
			_, err := failWriteEnvelope(t, format, refusingWriter{refusal}, stderr, func(string) {})
			if !errors.Is(err, refusal) || strings.Contains(err.Error(), undelivered) {
				t.Errorf("err = %v, want the output's error and no word of a lost envelope", err)
			}
			printed, err := os.ReadFile(stderr.Name())
			if err != nil {
				t.Fatal(err)
			}
			if got, err := decode(printed); err != nil || !bytes.Equal(got, lostEnvelope.Envelope) {
				t.Errorf("standard error has %q, which decodes to %q, %v; want the envelope", printed, got, err)
			}
		})
		t.Run(format+" and stderr fails", func(t *testing.T) {
			closed := createTemp(t)
			if err := closed.Close(); err != nil {
				t.Fatal(err)
			}
			_, err := failWriteEnvelope(t, format, refusingWriter{refusal}, closed, func(string) {})
			if !errors.Is(err, refusal) || !errors.Is(err, os.ErrClosed) || !strings.Contains(err.Error(), undelivered) {
				t.Errorf("err = %v, want both print errors and %q", err, undelivered)
			}
		})
	}
}

// brokenStdoutEnv makes TestWriteEnvelope_BrokenStdoutPipe run as the command
// whose standard output has no reader.
const brokenStdoutEnv = "QRDB_TEST_BROKEN_STDOUT"

// TestWriteEnvelope_BrokenStdoutPipe: when the reader of standard output has
// gone, the envelope of a failed write reaches standard error in full. A later
// write to standard output ends the process with SIGPIPE, as before.
func TestWriteEnvelope_BrokenStdoutPipe(t *testing.T) {
	if os.Getenv(brokenStdoutEnv) != "" {
		_, err := failWriteEnvelope(t, "table", os.Stdout, os.Stderr, func(string) {})
		_, _ = fmt.Fprintln(os.Stderr, "Error:", err)
		_, err = os.Stdout.WriteString("more")
		t.Fatalf("a write to the broken standard output returned %v", err)
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Close() }()
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd := exec.Command(os.Args[0], "-test.run=^TestWriteEnvelope_BrokenStdoutPipe$")
	cmd.Env = append(os.Environ(), brokenStdoutEnv+"=1")
	cmd.Stdout, cmd.Stderr = writer, &stderr
	err = cmd.Run()
	if got, err := holderFormats["table"](stderr.Bytes()); err != nil || !bytes.Equal(got, lostEnvelope.Envelope) {
		t.Errorf("standard error has %q, which decodes to %q, %v; want the envelope", stderr.String(), got, err)
	}
	if !strings.Contains(stderr.String(), "the envelope is on standard error") {
		t.Errorf("standard error has %q, want it to say where the envelope is", stderr.String())
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("the command ended with %v, want SIGPIPE", err)
	}
	if status, ok := exit.Sys().(syscall.WaitStatus); !ok || status.Signal() != syscall.SIGPIPE {
		t.Errorf("the command ended with %v, want SIGPIPE", err)
	}
}

// replaceFile puts another file at path.
func replaceFile(t *testing.T, path string) {
	t.Helper()
	other := path + ".other"
	if err := os.WriteFile(other, []byte("other"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(other, path); err != nil {
		t.Fatal(err)
	}
}

// recreateFile unlinks the file at path and creates another one there. It tries
// again until the new file has the inode number of the unlinked one, which the
// file system can hand out once nothing holds the unlinked file open.
func recreateFile(t *testing.T, path string) {
	t.Helper()
	unlinked, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	for range 100 {
		if err := errors.Join(os.Remove(path), os.WriteFile(path, []byte("other"), 0o600)); err != nil {
			t.Fatal(err)
		}
		created, err := os.Lstat(path)
		if err != nil {
			t.Fatal(err)
		}
		if os.SameFile(unlinked, created) {
			return
		}
	}
}

// outReplacements are the ways another file takes the path of an --out file.
var outReplacements = map[string]func(t *testing.T, path string){
	"renamed over":           replaceFile,
	"unlinked and recreated": recreateFile,
}

// wantEmptyFile checks that the file at path is there and empty.
func wantEmptyFile(t *testing.T, path string) {
	t.Helper()
	if got, err := os.ReadFile(path); err != nil || len(got) != 0 {
		t.Errorf("the file left at %s = %q, %v; want it empty", path, got, err)
	}
}

// wantOtherFile checks that the file replaceFile put at path is untouched.
func wantOtherFile(t *testing.T, path string) {
	t.Helper()
	if got, err := os.ReadFile(path); err != nil || string(got) != "other" {
		t.Errorf("the other file = %q, %v; want it untouched", got, err)
	}
}

// TestHolderCLI_ClaimOutReplaced: --out is replaced while the claim is under
// way. The command removes nothing it did not create, and does not report an
// envelope as written to a path that holds something else: it prints it.
func TestHolderCLI_ClaimOutReplaced(t *testing.T) {
	h := newCLIHolder(t, "alice", transport.RoleSecurityOfficer, false, false)
	refusal := errors.New("refused")
	for name, tc := range map[string]struct {
		replace func(t *testing.T, out string)
		// survives is whether another file is at --out afterwards.
		survives bool
		// cleanupErr is what a refused claim reports besides the refusal.
		cleanupErr error
	}{
		"file": {replace: replaceFile, survives: true, cleanupErr: errOutReplaced},
		"directory": {survives: true, cleanupErr: errOutReplaced, replace: func(t *testing.T, out string) {
			dir := filepath.Dir(out)
			if err := errors.Join(os.Rename(dir, dir+".moved"), os.Mkdir(dir, 0o700)); err != nil {
				t.Fatal(err)
			}
			replaceFile(t, out)
		}},
		"removed": {replace: func(t *testing.T, out string) {
			if err := os.Remove(out); err != nil {
				t.Fatal(err)
			}
		}},
		"directory turned file": {cleanupErr: syscall.ENOTDIR, replace: func(t *testing.T, out string) {
			dir := filepath.Dir(out)
			if err := errors.Join(os.Rename(dir, dir+".moved"), os.WriteFile(dir, nil, 0o600)); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		claim := func(t *testing.T, completeErr error) (string, string, error) {
			t.Helper()
			dir := filepath.Join(t.TempDir(), "dir")
			if err := os.Mkdir(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			out := filepath.Join(dir, "env")
			target := &countingHolders{completeErr: completeErr, onComplete: func() { tc.replace(t, out) }}
			saved := holderTargets[holderSystem]
			holderTargets[holderSystem] = func(*sdk.Client, string) (holderTarget, error) { return target, nil }
			defer func() { holderTargets[holderSystem] = saved }()
			printed, err := runCLI(newTestRootCmdWithOpts(newMockKVService(), newMockAdminService()), context.Background(),
				"barrier", "officer", "claim", "--username", "alice", "--key", h.keyFile, "--out", out)
			return out, printed, err
		}
		t.Run(name+" before a refusal", func(t *testing.T) {
			out, _, err := claim(t, refusal)
			if !errors.Is(err, refusal) {
				t.Errorf("err = %v, want the server's refusal", err)
			}
			if tc.cleanupErr != nil && !errors.Is(err, tc.cleanupErr) {
				t.Errorf("err = %v, want it to report %v", err, tc.cleanupErr)
			}
			if tc.survives {
				wantOtherFile(t, out)
			}
		})
		t.Run(name+" before the answer", func(t *testing.T) {
			out, printed, err := claim(t, nil)
			var fileErr *HolderFileError
			if !errors.As(err, &fileErr) || fileErr.Path != out {
				t.Errorf("err = %v, want a HolderFileError on %s", err, out)
			}
			if !strings.Contains(printed, "EnvelopeBase64: c2VhbGVk\n") {
				t.Errorf("printed %q, want the envelope", printed)
			}
			if tc.survives {
				wantOtherFile(t, out)
			}
		})
	}
}

// TestHolderCLI_ClaimOutFile: a claim is sent only once --out is created, so an
// output that cannot be created, or that names something already there, spends
// no claim. A refused claim leaves an empty file, which the same command refuses
// until the user removes it; both errors say so.
func TestHolderCLI_ClaimOutFile(t *testing.T) {
	h := newCLIHolder(t, "alice", transport.RoleSecurityOfficer, false, false)
	sig := h.write(t, "sig.bin", []byte("sig"))
	refusal := errors.New("refused")
	for verb, args := range map[string][]string{
		"claim":          {"barrier", "officer", "claim", "--username", "alice", "--key", h.keyFile},
		"claim-complete": {"barrier", "officer", "claim-complete", "--username", "alice", "--nonce-hex", "ab", "--sig-file", sig},
	} {
		run := func(t *testing.T, target *countingHolders, out string) error {
			t.Helper()
			saved := holderTargets[holderSystem]
			holderTargets[holderSystem] = func(*sdk.Client, string) (holderTarget, error) { return target, nil }
			defer func() { holderTargets[holderSystem] = saved }()
			root := newTestRootCmdWithOpts(newMockKVService(), newMockAdminService())
			_, err := runCLI(root, context.Background(), append(append([]string{}, args...), "--out", out)...)
			return err
		}
		refusedUnsent := func(t *testing.T, out string) error {
			t.Helper()
			target := &countingHolders{}
			var fileErr *HolderFileError
			err := run(t, target, out)
			if !errors.As(err, &fileErr) || fileErr.Path != out {
				t.Fatalf("err = %v, want a HolderFileError on %s", err, out)
			}
			if target.begins != 0 || target.completes != 0 {
				t.Errorf("%d begin and %d complete requests sent, want none", target.begins, target.completes)
			}
			return err
		}
		t.Run(verb+" missing directory", func(t *testing.T) {
			_ = refusedUnsent(t, filepath.Join(t.TempDir(), "missing", "env"))
		})
		t.Run(verb+" existing file", func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "env")
			if err := os.WriteFile(out, []byte("earlier"), 0o600); err != nil {
				t.Fatal(err)
			}
			_ = refusedUnsent(t, out)
			if got, err := os.ReadFile(out); err != nil || string(got) != "earlier" {
				t.Errorf("existing file = %q, %v; want it untouched", got, err)
			}
		})
		t.Run(verb+" symlink", func(t *testing.T) {
			dir := t.TempDir()
			out, dest := filepath.Join(dir, "env"), filepath.Join(dir, "dest")
			if err := os.Symlink(dest, out); err != nil {
				t.Fatal(err)
			}
			_ = refusedUnsent(t, out)
			if _, err := os.Lstat(dest); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("the link was followed: %v", err)
			}
		})
		t.Run(verb+" refused by the server, then answered", func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "env")
			if err := run(t, &countingHolders{completeErr: refusal}, out); !errors.Is(err, refusal) {
				t.Fatalf("err = %v, want the server's refusal", err)
			} else if !errors.Is(err, errOutEmpty) || !strings.Contains(err.Error(), out) {
				t.Errorf("err = %v, want it to name the empty file %s", err, out)
			}
			wantEmptyFile(t, out)
			if err := refusedUnsent(t, out); !strings.Contains(err.Error(), "remove the file") {
				t.Errorf("err = %v, want it to say how to go on", err)
			}
			if err := os.Remove(out); err != nil {
				t.Fatal(err)
			}
			if err := run(t, &countingHolders{}, out); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(out)
			if err != nil || string(got) != "sealed" {
				t.Fatalf("envelope = %q, %v", got, err)
			}
			if info, err := os.Stat(out); err != nil || info.Mode().Perm() != 0o600 {
				t.Fatalf("mode = %v, %v; want 0600", info.Mode(), err)
			}
		})
	}
}
