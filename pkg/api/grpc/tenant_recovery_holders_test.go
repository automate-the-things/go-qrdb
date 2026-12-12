package grpc

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	tenantpkg "github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// errNoRecoveryHolders stands in for the ceremony refusal of a recovery
// generate on a tenant barrier with no recovery holders.
var errNoRecoveryHolders = ceremony.ErrInsufficientOfficers

// recoveryTenantSvc is a tenant service with a recovery domain. Each verb
// records the tenant it reached and returns err when set.
type recoveryTenantSvc struct {
	tenantpkg.TenantServicer
	err       error
	tenant    string
	threshold int
	policy    seal.FactorPolicy
}

func (r *recoveryTenantSvc) TenantBarrierRecoveryOfficerRegister(_ context.Context, tenantID string, req *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error) {
	r.tenant = tenantID
	if r.err != nil {
		return nil, r.err
	}
	return &ceremony.RegisterOfficerResult{CertPEM: []byte("cert"), Role: seal.HolderRole("recovery")}, nil
}

func (r *recoveryTenantSvc) TenantBarrierRecoveryOfficerList(_ context.Context, tenantID string) ([]*ceremony.OfficerStatus, error) {
	r.tenant = tenantID
	if r.err != nil {
		return nil, r.err
	}
	return []*ceremony.OfficerStatus{{Username: "rec-1"}}, nil
}

func (r *recoveryTenantSvc) TenantBarrierRecoveryShareClaimBegin(_ context.Context, tenantID, _, _ string) (*ceremony.ChallengeResponse, error) {
	r.tenant = tenantID
	if r.err != nil {
		return nil, r.err
	}
	return &ceremony.ChallengeResponse{Nonce: []byte{1, 2}, ExpiresAt: time.Now().Add(time.Minute)}, nil
}

func (r *recoveryTenantSvc) TenantBarrierRecoveryShareClaimComplete(_ context.Context, tenantID, _, _ string, _ []byte, _ string) (*ceremony.ShareClaimResult, error) {
	r.tenant = tenantID
	if r.err != nil {
		return nil, r.err
	}
	return &ceremony.ShareClaimResult{ShareIndex: 1, Envelope: []byte("env")}, nil
}

func (r *recoveryTenantSvc) TenantBarrierRecoveryGenerate(_ context.Context, tenantID string, threshold int, policy seal.FactorPolicy) (*seal.RecoveryKeyResult, error) {
	r.tenant, r.threshold, r.policy = tenantID, threshold, policy
	if r.err != nil {
		return nil, r.err
	}
	return &seal.RecoveryKeyResult{Threshold: threshold, TotalShares: 3, ShareCount: 3}, nil
}

func recoveryHolderCalls(s *tenantBarrierServer, ctx context.Context, tenantID string) map[string]func() error {
	return map[string]func() error{
		"register": func() error {
			_, err := s.RecoveryOfficerRegister(ctx, &pb.TenantBarrierOfficerRegisterRequest{TenantId: tenantID, Username: "rec-1"})
			return err
		},
		"list": func() error {
			_, err := s.RecoveryOfficerList(ctx, &pb.TenantBarrierOfficerListRequest{TenantId: tenantID})
			return err
		},
		"claim-begin": func() error {
			_, err := s.RecoveryShareClaimBegin(ctx, &pb.TenantBarrierShareClaimBeginRequest{TenantId: tenantID, Username: "rec-1"})
			return err
		},
		"claim-complete": func() error {
			_, err := s.RecoveryShareClaimComplete(ctx, &pb.TenantBarrierShareClaimCompleteRequest{TenantId: tenantID, Username: "rec-1", NonceHex: "0102"})
			return err
		},
		"generate": func() error {
			_, err := s.RecoveryGenerate(ctx, &pb.TenantBarrierRecoveryGenerateRequest{TenantId: tenantID, Threshold: 2})
			return err
		},
	}
}

func TestGRPCTenantRecoveryHolders_Generate(t *testing.T) {
	ctx, _ := holderPeer(t)
	svc := &recoveryTenantSvc{}
	s := &tenantBarrierServer{svc: svc}
	resp, err := s.RecoveryGenerate(ctx, &pb.TenantBarrierRecoveryGenerateRequest{TenantId: "acme", Threshold: 2, Policy: "pin"})
	if err != nil {
		t.Fatalf("RecoveryGenerate: %v", err)
	}
	if resp.GetThreshold() != 2 || resp.GetTotal() != 3 || resp.GetShareCount() != 3 {
		t.Fatalf("RecoveryGenerate = %+v, want threshold 2 of 3", resp)
	}
	if svc.tenant != "acme" || svc.threshold != 2 || svc.policy != "pin" {
		t.Fatalf("service saw tenant %q threshold %d policy %q", svc.tenant, svc.threshold, svc.policy)
	}
	for name, call := range recoveryHolderCalls(s, ctx, "acme") {
		if err := call(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestGRPCTenantRecoveryHolders_Refusals(t *testing.T) {
	ctx, _ := holderPeer(t)

	// No recovery holders: the service's BarrierError reaches the caller
	// as a refusal, not a success or an internal error.
	berr := &tenantpkg.BarrierError{TenantID: "acme", Op: "recovery-generate", Err: errNoRecoveryHolders}
	noHolders := &tenantBarrierServer{svc: &recoveryTenantSvc{err: berr}}
	err := recoveryHolderCalls(noHolders, ctx, "acme")["generate"]()
	if err == nil {
		t.Fatal("generate with no recovery holders succeeded")
	}
	requireCode(t, err, codes.FailedPrecondition)

	unconfigured := &tenantBarrierServer{}
	for name, call := range recoveryHolderCalls(unconfigured, ctx, "acme") {
		t.Run("unconfigured/"+name, func(t *testing.T) { requireCode(t, call(), codes.Unimplemented) })
	}
	configured := &tenantBarrierServer{svc: &recoveryTenantSvc{}}
	for name, call := range recoveryHolderCalls(configured, ctx, "") {
		t.Run("no-tenant/"+name, func(t *testing.T) { requireCode(t, call(), codes.InvalidArgument) })
	}
	_, err = configured.RecoveryGenerate(ctx, &pb.TenantBarrierRecoveryGenerateRequest{TenantId: "acme"})
	requireCode(t, err, codes.InvalidArgument)
	// A negative threshold goes through the service error mapper: the
	// holderwire threshold error classifies itself as InvalidArgument.
	_, err = configured.RecoveryGenerate(ctx, &pb.TenantBarrierRecoveryGenerateRequest{TenantId: "acme", Threshold: -1})
	requireCode(t, err, codes.InvalidArgument)

	// A tenant service without a recovery domain (the KV service) refuses.
	noDomain := &tenantBarrierServer{svc: &holderTenantSvc{}}
	for name, call := range recoveryHolderCalls(noDomain, ctx, "acme") {
		t.Run("no-domain/"+name, func(t *testing.T) {
			if call() == nil {
				t.Fatal("call on a service with no recovery domain succeeded")
			}
		})
	}

	denied := &tenantBarrierServer{svc: &recoveryTenantSvc{}, authMW: authmw.New(denyAllAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)))}
	deniedCtx := auth.WithIdentity(ctx, &auth.Identity{Subject: "mallory", TenantID: "acme"})
	for _, name := range []string{"register", "list", "generate"} {
		t.Run("denied/"+name, func(t *testing.T) {
			requireCode(t, recoveryHolderCalls(denied, deniedCtx, "acme")[name](), codes.PermissionDenied)
		})
	}
	for _, name := range []string{"claim-begin", "claim-complete"} {
		t.Run("no-cert/"+name, func(t *testing.T) {
			requireCode(t, recoveryHolderCalls(configured, context.Background(), "acme")[name](), codes.Unauthenticated)
		})
	}
}
