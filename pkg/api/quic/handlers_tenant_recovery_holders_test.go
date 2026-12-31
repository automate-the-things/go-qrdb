package quic

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// quicRecoveryTenant is a tenant service with a recovery domain; each verb
// records the tenant, threshold and peer it saw and returns err when set.
type quicRecoveryTenant struct {
	quicHolderTenant
	tenant    string
	threshold int
	peers     []string
}

func (r *quicRecoveryTenant) TenantBarrierRecoveryOfficerRegister(_ context.Context, id string, req *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error) {
	r.tenant = id
	if r.err != nil {
		return nil, r.err
	}
	return &ceremony.RegisterOfficerResult{CertPEM: []byte("cert"), Role: req.Role}, nil
}

func (r *quicRecoveryTenant) TenantBarrierRecoveryOfficerList(_ context.Context, id string) ([]*ceremony.OfficerStatus, error) {
	r.tenant = id
	if r.err != nil {
		return nil, r.err
	}
	return []*ceremony.OfficerStatus{{Username: "rec-1"}}, nil
}

func (r *quicRecoveryTenant) TenantBarrierRecoveryShareClaimBegin(_ context.Context, id, _, thumb string) (*ceremony.ChallengeResponse, error) {
	r.tenant = id
	r.peers = append(r.peers, thumb)
	if r.err != nil {
		return nil, r.err
	}
	return &ceremony.ChallengeResponse{Nonce: []byte{0xab}, ExpiresAt: time.Now().Add(time.Minute)}, nil
}

func (r *quicRecoveryTenant) TenantBarrierRecoveryShareClaimComplete(_ context.Context, id, _, _ string, _ []byte, thumb string) (*ceremony.ShareClaimResult, error) {
	r.tenant = id
	r.peers = append(r.peers, thumb)
	if r.err != nil {
		return nil, r.err
	}
	return &ceremony.ShareClaimResult{ShareIndex: 1, Envelope: []byte("env")}, nil
}

func (r *quicRecoveryTenant) TenantBarrierRecoveryGenerate(_ context.Context, id string, threshold int, _ seal.FactorPolicy) (*seal.RecoveryKeyResult, error) {
	r.tenant, r.threshold = id, threshold
	if r.err != nil {
		return nil, r.err
	}
	return &seal.RecoveryKeyResult{Threshold: threshold, TotalShares: 3, ShareCount: 3}, nil
}

func TestQUICTenantRecoveryHolders_Generate(t *testing.T) {
	ctx, thumb := quicPeerContext(t)
	svc := &quicRecoveryTenant{}
	s := NewServer(nil, nil, "localhost:0", WithTenantService(svc))

	out, err := s.handleTenantBarrierRecoveryGenerate(ctx, mustMarshal(t, &pb.TenantBarrierRecoveryGenerateRequest{TenantId: "acme", Threshold: 2}))
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	var keys pb.BarrierRecoveryKeysResponse
	if err := proto.Unmarshal(out, &keys); err != nil {
		t.Fatal(err)
	}
	if keys.GetThreshold() != 2 || keys.GetTotal() != 3 || svc.tenant != "acme" || svc.threshold != 2 {
		t.Fatalf("generate = %v, service saw tenant %q threshold %d", &keys, svc.tenant, svc.threshold)
	}

	if _, err := s.handleTenantBarrierRecoveryOfficerRegister(ctx, mustMarshal(t, &pb.TenantBarrierOfficerRegisterRequest{TenantId: "acme", Username: "rec-1", Role: "custodian"})); err != nil {
		t.Fatalf("register: %v", err)
	}
	out, err = s.handleTenantBarrierRecoveryOfficerList(ctx, mustMarshal(t, &pb.TenantBarrierOfficerListRequest{TenantId: "acme"}))
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	var list pb.TenantBarrierOfficerListResponse
	if err := proto.Unmarshal(out, &list); err != nil || len(list.GetOfficers()) != 1 {
		t.Fatalf("list = %v (%v), want one recovery holder", &list, err)
	}
	if _, err := s.handleTenantBarrierRecoveryShareClaimBegin(ctx, mustMarshal(t, &pb.TenantBarrierShareClaimBeginRequest{TenantId: "acme", Username: "rec-1"})); err != nil {
		t.Fatalf("claim begin: %v", err)
	}
	if _, err := s.handleTenantBarrierRecoveryShareClaimComplete(ctx, mustMarshal(t, &pb.TenantBarrierShareClaimCompleteRequest{TenantId: "acme", Username: "rec-1", NonceHex: "ab"})); err != nil {
		t.Fatalf("claim complete: %v", err)
	}
	if len(svc.peers) != 2 || svc.peers[0] != thumb || svc.peers[1] != thumb {
		t.Fatalf("peer thumbprints = %v, want the TLS peer %s twice", svc.peers, thumb)
	}
}

func TestQUICTenantRecoveryHolders_Refusals(t *testing.T) {
	ctx, _ := quicPeerContext(t)
	gen := func(threshold int32) []byte {
		return mustMarshal(t, &pb.TenantBarrierRecoveryGenerateRequest{TenantId: "acme", Threshold: threshold})
	}

	// No recovery holders: the service's BarrierError comes back unchanged.
	berr := &tenant.BarrierError{TenantID: "acme", Op: "recovery-generate", Err: ceremony.ErrInsufficientOfficers}
	noHolders := NewServer(nil, nil, "localhost:0", WithTenantService(&quicRecoveryTenant{quicHolderTenant: quicHolderTenant{err: berr}}))
	if _, err := noHolders.handleTenantBarrierRecoveryGenerate(ctx, gen(2)); !errors.Is(err, ceremony.ErrInsufficientOfficers) {
		t.Fatalf("generate with no recovery holders = %v, want ErrInsufficientOfficers", err)
	}

	s := NewServer(nil, nil, "localhost:0", WithTenantService(&quicRecoveryTenant{}))
	var invalid *InvalidArgumentError
	if _, err := s.handleTenantBarrierRecoveryGenerate(ctx, gen(0)); !errors.As(err, &invalid) {
		t.Fatalf("generate threshold 0 = %v, want InvalidArgumentError", err)
	}
	if _, err := s.handleTenantBarrierRecoveryGenerate(ctx, mustMarshal(t, &pb.TenantBarrierRecoveryGenerateRequest{Threshold: 2})); !errors.As(err, &invalid) {
		t.Fatalf("generate without a tenant = %v, want InvalidArgumentError", err)
	}
	if _, err := s.handleTenantBarrierRecoveryShareClaimBegin(context.Background(), mustMarshal(t, &pb.TenantBarrierShareClaimBeginRequest{TenantId: "acme", Username: "rec-1"})); err == nil {
		t.Fatal("claim begin ran without a certificate")
	}
	for name, h := range map[string]func(context.Context, []byte) ([]byte, error){
		"register": s.handleTenantBarrierRecoveryOfficerRegister, "list": s.handleTenantBarrierRecoveryOfficerList,
		"claim-begin": s.handleTenantBarrierRecoveryShareClaimBegin, "claim-complete": s.handleTenantBarrierRecoveryShareClaimComplete,
		"generate": s.handleTenantBarrierRecoveryGenerate,
	} {
		if _, err := h(ctx, []byte{0xff, 0xfe}); err == nil {
			t.Errorf("%s accepted a malformed payload", name)
		}
	}

	// A tenant service with no recovery domain refuses.
	noDomain := NewServer(nil, nil, "localhost:0", WithTenantService(&quicHolderTenant{}))
	if _, err := noDomain.handleTenantBarrierRecoveryGenerate(ctx, gen(2)); !errors.Is(err, tenant.ErrBarrierNotEnabled) {
		t.Fatalf("generate on a service with no recovery domain = %v, want ErrBarrierNotEnabled", err)
	}
	unconfigured := NewServer(nil, nil, "localhost:0")
	var notConfigured *ServiceNotConfiguredError
	if _, err := unconfigured.handleTenantBarrierRecoveryGenerate(ctx, gen(2)); !errors.As(err, &notConfigured) {
		t.Fatalf("generate with no tenant service = %v, want ServiceNotConfiguredError", err)
	}
}
