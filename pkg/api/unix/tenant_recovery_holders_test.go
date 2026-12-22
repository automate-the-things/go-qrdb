package unix

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// recoveryTenantBarrierSvc is a tenant barrier service with a recovery
// domain. Generate records what it saw and returns err when set.
type recoveryTenantBarrierSvc struct {
	stubTenantBarrierSvc
	err       error
	tenantID  string
	threshold int
}

func (r *recoveryTenantBarrierSvc) TenantBarrierRecoveryOfficerRegister(context.Context, string, *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error) {
	return &ceremony.RegisterOfficerResult{}, nil
}

func (r *recoveryTenantBarrierSvc) TenantBarrierRecoveryOfficerList(context.Context, string) ([]*ceremony.OfficerStatus, error) {
	return []*ceremony.OfficerStatus{{Username: "rec-1"}}, nil
}

func (r *recoveryTenantBarrierSvc) TenantBarrierRecoveryShareClaimBegin(context.Context, string, string, string) (*ceremony.ChallengeResponse, error) {
	return &ceremony.ChallengeResponse{}, nil
}

func (r *recoveryTenantBarrierSvc) TenantBarrierRecoveryShareClaimComplete(context.Context, string, string, string, []byte, string) (*ceremony.ShareClaimResult, error) {
	return &ceremony.ShareClaimResult{}, nil
}

func (r *recoveryTenantBarrierSvc) TenantBarrierRecoveryGenerate(_ context.Context, id string, threshold int, _ seal.FactorPolicy) (*seal.RecoveryKeyResult, error) {
	r.tenantID, r.threshold = id, threshold
	if r.err != nil {
		return nil, r.err
	}
	return &seal.RecoveryKeyResult{Threshold: threshold, TotalShares: 3, ShareCount: 3}, nil
}

// startRecoveryServer serves svc as the tenant barrier service on a fresh
// TLS unix socket and returns a client of it.
func startRecoveryServer(t *testing.T, svc tenant.TenantServicer) pb.TenantBarrierServiceClient {
	t.Helper()
	socketPath := tempSocketPath(t)
	tlsCfg := selfSignedTLSConfig(t)
	srv := NewServer(newMockKVService(), &mockAdminService{}, socketPath, WithTLS(tlsCfg), WithTenantBarrierService(svc))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	conn := dialUnixTLS(t, socketPath, tlsCfg)
	t.Cleanup(func() { _ = conn.Close() })
	return pb.NewTenantBarrierServiceClient(conn)
}

// The unix socket serves the tenant barrier recovery verbs: generate reaches
// the tenant service's recovery domain with the requested threshold.
func TestUnixTenantRecoveryHolders_Generate(t *testing.T) {
	svc := &recoveryTenantBarrierSvc{}
	client := startRecoveryServer(t, svc)
	ctx := context.Background()

	keys, err := client.RecoveryGenerate(ctx, &TenantBarrierRecoveryGenerateRequest{TenantId: "acme", Threshold: 2})
	if err != nil {
		t.Fatalf("RecoveryGenerate: %v", err)
	}
	if keys.GetThreshold() != 2 || keys.GetTotal() != 3 || svc.tenantID != "acme" || svc.threshold != 2 {
		t.Fatalf("generate = %v, service saw tenant %q threshold %d", keys, svc.tenantID, svc.threshold)
	}
	list, err := client.RecoveryOfficerList(ctx, &TenantBarrierOfficerListRequest{TenantId: "acme"})
	if err != nil || len(list.GetOfficers()) != 1 {
		t.Fatalf("RecoveryOfficerList = %v, %v; want one recovery holder", list, err)
	}
}

// With no recovery holders the service's BarrierError is FailedPrecondition;
// a threshold that is not positive is InvalidArgument; a tenant service with
// no recovery domain refuses.
func TestUnixTenantRecoveryHolders_Refusals(t *testing.T) {
	ctx := context.Background()
	berr := &tenant.BarrierError{TenantID: "acme", Op: "recovery-generate", Err: ceremony.ErrInsufficientOfficers}
	noHolders := startRecoveryServer(t, &recoveryTenantBarrierSvc{err: berr})
	_, err := noHolders.RecoveryGenerate(ctx, &TenantBarrierRecoveryGenerateRequest{TenantId: "acme", Threshold: 2})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("generate with no recovery holders = %v, want FailedPrecondition", err)
	}

	svc := &recoveryTenantBarrierSvc{}
	client := startRecoveryServer(t, svc)
	_, err = client.RecoveryGenerate(ctx, &TenantBarrierRecoveryGenerateRequest{TenantId: "acme", Threshold: 0})
	if status.Code(err) != codes.InvalidArgument || svc.tenantID != "" {
		t.Fatalf("generate threshold 0 = %v (service saw %q), want InvalidArgument", err, svc.tenantID)
	}

	noDomain := startRecoveryServer(t, &stubTenantBarrierSvc{})
	if _, err := noDomain.RecoveryGenerate(ctx, &TenantBarrierRecoveryGenerateRequest{TenantId: "acme", Threshold: 2}); err == nil {
		t.Fatal("generate on a service with no recovery domain succeeded")
	}
}
