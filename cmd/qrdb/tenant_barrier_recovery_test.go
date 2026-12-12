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
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// recoveryMockTenantService is mockTenantService with a recovery domain:
// each recovery verb records what it saw and returns err when set.
type recoveryMockTenantService struct {
	*mockTenantService
	err       error
	verbs     []string
	tenantID  string
	threshold int
	policy    seal.FactorPolicy
}

func (r *recoveryMockTenantService) TenantBarrierRecoveryOfficerRegister(_ context.Context, id string, req *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error) {
	r.verbs, r.tenantID = append(r.verbs, "register"), id
	return &ceremony.RegisterOfficerResult{CertPEM: []byte("cert"), Role: req.Role}, r.err
}

func (r *recoveryMockTenantService) TenantBarrierRecoveryOfficerList(_ context.Context, id string) ([]*ceremony.OfficerStatus, error) {
	r.verbs, r.tenantID = append(r.verbs, "list"), id
	return []*ceremony.OfficerStatus{{Username: "rita"}}, r.err
}

func (r *recoveryMockTenantService) TenantBarrierRecoveryShareClaimBegin(_ context.Context, id, _, _ string) (*ceremony.ChallengeResponse, error) {
	r.verbs, r.tenantID = append(r.verbs, "claim-begin"), id
	return &ceremony.ChallengeResponse{Nonce: []byte{0xab}}, r.err
}

func (r *recoveryMockTenantService) TenantBarrierRecoveryShareClaimComplete(_ context.Context, id, _, _ string, _ []byte, _ string) (*ceremony.ShareClaimResult, error) {
	r.verbs, r.tenantID = append(r.verbs, "claim-complete"), id
	return &ceremony.ShareClaimResult{ShareIndex: 1, Envelope: []byte("sealed")}, r.err
}

func (r *recoveryMockTenantService) TenantBarrierRecoveryGenerate(_ context.Context, id string, threshold int, policy seal.FactorPolicy) (*seal.RecoveryKeyResult, error) {
	r.verbs = append(r.verbs, "generate")
	r.tenantID, r.threshold, r.policy = id, threshold, policy
	if r.err != nil {
		return nil, r.err
	}
	return &seal.RecoveryKeyResult{Threshold: threshold, TotalShares: 3, ShareCount: 3}, nil
}

// `qrdb tenant barrier recovery generate` splits the tenant's recovery key;
// `--domain recovery` routes the holder verbs to the recovery holders, and
// `recover` submits an OpRecover share through the tenant quorum.
func TestTenantBarrierRecoveryCLI_GenerateAndRecover(t *testing.T) {
	var submitted *seal.HolderSubmission
	svc := &recoveryMockTenantService{mockTenantService: &mockTenantService{
		quorumBeginFn: func(_ context.Context, _ string, op seal.QuorumOp, u, _ string) (*ceremony.QuorumChallenge, error) {
			if op != seal.OpRecover {
				t.Fatalf("quorum begin op %q, want recover", op)
			}
			return &ceremony.QuorumChallenge{ChallengeID: "c1", Op: op, Holder: u, Factor: "mtls", Nonce: []byte{1, 2, 3}}, nil
		},
		quorumSubmitFn: func(_ context.Context, id string, sub *seal.HolderSubmission) (*seal.QuorumOutcome, error) {
			if id != "acme" {
				t.Fatalf("quorum submit tenant %q", id)
			}
			cp := *sub
			cp.Share = append([]byte(nil), sub.Share...)
			submitted = &cp
			return &seal.QuorumOutcome{Op: sub.Op, Required: 2, Submitted: 1}, nil
		},
	}}
	root := func() *cobra.Command {
		return newTestRootCmdWithOpts(newMockKVService(), newMockAdminService(), embedded.WithTenantService(svc))
	}

	out := mustCLI(t, context.Background(), root, "tenant", "barrier", "recovery", "generate", "--tenant-id", "acme", "--threshold", "2", "--policy", "any-enrolled")
	if !strings.Contains(out, "Threshold:  2") || !strings.Contains(out, "ShareCount: 3") {
		t.Fatalf("generate = %q", out)
	}
	if svc.tenantID != "acme" || svc.threshold != 2 || svc.policy != seal.FactorPolicyAnyEnrolled {
		t.Fatalf("service saw tenant %q threshold %d policy %q", svc.tenantID, svc.threshold, svc.policy)
	}

	rita := newCLIHolder(t, "rita", transport.RoleCustodian, false, false)
	rita.cert = selfSignedCert(t)
	mustCLI(t, context.Background(), root, append([]string{"tenant", "barrier-officer", "register", "--tenant-id", "acme", "--domain", "recovery"}, rita.registerArgs()...)...)
	if out := mustCLI(t, context.Background(), root, "tenant", "barrier-officer", "list", "--tenant-id", "acme", "--domain", "recovery"); !strings.Contains(out, "rita") {
		t.Fatalf("recovery list = %q", out)
	}
	mustCLI(t, rita.ctx(), root, "tenant", "barrier-officer", "claim-begin", "--tenant-id", "acme", "--domain", "recovery", "--username", "rita")
	want := []string{"generate", "register", "list", "claim-begin"}
	if strings.Join(svc.verbs, ",") != strings.Join(want, ",") {
		t.Fatalf("recovery verbs = %v, want %v", svc.verbs, want)
	}
	if got := (tenantHolders{tenantID: "acme", domain: transport.DomainRecovery}).claimLabel(); got != sdk.TenantRecoveryClaimLabel("acme") || got == sdk.TenantClaimLabel("acme") {
		t.Fatalf("tenant recovery claim label = %q", got)
	}

	if err := os.WriteFile(rita.envFile, realEnvelopeFor(t, rita), 0o600); err != nil {
		t.Fatal(err)
	}
	mustCLI(t, context.Background(), root, "tenant", "barrier", "recovery", "recover", "--tenant-id", "acme",
		"--username", "rita", "--envelope", rita.envFile, "--key", rita.keyFile)
	if submitted == nil || submitted.Op != seal.OpRecover || submitted.Holder != "rita" || len(submitted.Share) == 0 {
		t.Fatalf("recover submission = %+v, want an OpRecover share from rita", submitted)
	}
}

// With no recovery holders the tenant service's BarrierError reaches the
// caller; a threshold under two and a bad domain never reach the service;
// the unseal-only verbs refuse the recovery domain.
func TestTenantBarrierRecoveryCLI_Refusals(t *testing.T) {
	berr := &tenant.BarrierError{TenantID: "acme", Op: "recovery-generate", Err: ceremony.ErrInsufficientOfficers}
	svc := &recoveryMockTenantService{mockTenantService: &mockTenantService{}, err: berr}
	root := func() *cobra.Command {
		return newTestRootCmdWithOpts(newMockKVService(), newMockAdminService(), embedded.WithTenantService(svc))
	}
	_, err := runCLI(root(), context.Background(), "tenant", "barrier", "recovery", "generate", "--tenant-id", "acme", "--threshold", "2")
	if !errors.Is(err, ceremony.ErrInsufficientOfficers) {
		t.Fatalf("generate with no recovery holders = %v, want ErrInsufficientOfficers", err)
	}

	svc.verbs = nil
	var invalid *InvalidArgError
	for _, args := range [][]string{
		{"tenant", "barrier", "recovery", "generate", "--tenant-id", "acme", "--threshold", "1"},
		{"tenant", "barrier-officer", "list", "--tenant-id", "acme", "--domain", "bogus"},
		{"tenant", "barrier-rekey", "--tenant-id", "acme", "--threshold", "2", "--domain", "recovery"},
		{"tenant", "barrier-officer", "revoke", "--tenant-id", "acme", "--username", "erin", "--domain", "recovery"},
	} {
		if _, err := runCLI(root(), context.Background(), args...); !errors.As(err, &invalid) {
			t.Errorf("%v = %v, want InvalidArgError", args, err)
		}
	}
	if len(svc.verbs) != 0 {
		t.Fatalf("refused commands reached the recovery service: %v", svc.verbs)
	}

	// A tenant service with no recovery domain refuses.
	plain := func() *cobra.Command {
		return newTestRootCmdWithOpts(newMockKVService(), newMockAdminService(), embedded.WithTenantService(&mockTenantService{}))
	}
	if _, err := runCLI(plain(), context.Background(), "tenant", "barrier", "recovery", "generate", "--tenant-id", "acme", "--threshold", "2"); err == nil {
		t.Fatal("generate on a tenant service with no recovery domain succeeded")
	}
}
