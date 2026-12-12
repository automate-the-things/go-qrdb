package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// recoveryTenantService is a tenant service with a recovery domain: each
// verb records the tenant and peer it reached and returns err when set.
type recoveryTenantService struct {
	*mockTenantService
	err       error
	tenant    string
	threshold int
	policy    seal.FactorPolicy
	peers     []string
}

func (r *recoveryTenantService) TenantBarrierRecoveryOfficerRegister(_ context.Context, id string, req *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error) {
	r.tenant = id
	if r.err != nil {
		return nil, r.err
	}
	return &ceremony.RegisterOfficerResult{CertPEM: []byte("cert"), Role: req.Role}, nil
}

func (r *recoveryTenantService) TenantBarrierRecoveryOfficerList(_ context.Context, id string) ([]*ceremony.OfficerStatus, error) {
	r.tenant = id
	if r.err != nil {
		return nil, r.err
	}
	return []*ceremony.OfficerStatus{{Username: "rec-1"}}, nil
}

func (r *recoveryTenantService) TenantBarrierRecoveryShareClaimBegin(_ context.Context, id, username, thumb string) (*ceremony.ChallengeResponse, error) {
	r.tenant = id
	r.peers = append(r.peers, thumb)
	if r.err != nil {
		return nil, r.err
	}
	return &ceremony.ChallengeResponse{Nonce: []byte{0xab}, Username: username, ExpiresAt: time.Now().Add(time.Minute)}, nil
}

func (r *recoveryTenantService) TenantBarrierRecoveryShareClaimComplete(_ context.Context, id, _, _ string, _ []byte, thumb string) (*ceremony.ShareClaimResult, error) {
	r.tenant = id
	r.peers = append(r.peers, thumb)
	if r.err != nil {
		return nil, r.err
	}
	return &ceremony.ShareClaimResult{ShareIndex: 1, Envelope: []byte("env")}, nil
}

func (r *recoveryTenantService) TenantBarrierRecoveryGenerate(_ context.Context, id string, threshold int, policy seal.FactorPolicy) (*seal.RecoveryKeyResult, error) {
	r.tenant, r.threshold, r.policy = id, threshold, policy
	if r.err != nil {
		return nil, r.err
	}
	return &seal.RecoveryKeyResult{Threshold: threshold, TotalShares: 3, ShareCount: 3}, nil
}

func TestTenantBarrierRecoveryHolders_Generate(t *testing.T) {
	svc := &recoveryTenantService{mockTenantService: &mockTenantService{}}
	srv := newTenantServer(svc)

	rec, _ := holderPost(srv, "/v1/tenants/acme/barrier/recovery/generate", `{"threshold":2,"policy":"designated"}`, false)
	assertStatus(t, rec, http.StatusOK)
	var keys transport.BarrierRecoveryKeysResponse
	decodeJSON(t, rec, &keys)
	if keys.Threshold != 2 || keys.Total != 3 || keys.ShareCount != 3 {
		t.Fatalf("generate = %+v, want threshold 2 of 3", keys)
	}
	if svc.tenant != "acme" || svc.threshold != 2 || svc.policy != seal.FactorPolicyDesignated {
		t.Fatalf("service saw tenant %q threshold %d policy %q", svc.tenant, svc.threshold, svc.policy)
	}

	rec, _ = holderPost(srv, "/v1/tenants/acme/barrier/recovery/officers", `{"username":"rec-1","role":"custodian","csr_pem":"csr"}`, false)
	assertStatus(t, rec, http.StatusOK)

	req := httptest.NewRequest(http.MethodGet, "/v1/tenants/acme/barrier/recovery/officers", nil)
	rec = httptest.NewRecorder()
	srv.dispatch(rec, req)
	assertStatus(t, rec, http.StatusOK)
	if !strings.Contains(rec.Body.String(), "rec-1") {
		t.Fatalf("list body = %s, want the recovery holder", rec.Body.String())
	}

	var want []string
	rec, thumb := holderPost(srv, "/v1/tenants/acme/barrier/recovery/officers/rec-1/claim/begin", ``, true)
	assertStatus(t, rec, http.StatusOK)
	want = append(want, thumb)
	rec, thumb = holderPost(srv, "/v1/tenants/acme/barrier/recovery/officers/rec-1/claim/complete", `{"nonce_hex":"ab","signature":"c2ln"}`, true)
	assertStatus(t, rec, http.StatusOK)
	want = append(want, thumb)
	if strings.Join(svc.peers, ",") != strings.Join(want, ",") {
		t.Fatalf("peer thumbprints = %v, want the TLS peers %v", svc.peers, want)
	}
}

func TestTenantBarrierRecoveryHolders_Refusals(t *testing.T) {
	// No recovery holders: the service's BarrierError is a refusal.
	berr := &tenant.BarrierError{TenantID: "acme", Op: "recovery-generate", Err: ceremony.ErrInsufficientOfficers}
	noHolders := newTenantServer(&recoveryTenantService{mockTenantService: &mockTenantService{}, err: berr})
	rec, _ := holderPost(noHolders, "/v1/tenants/acme/barrier/recovery/generate", `{"threshold":2}`, false)
	assertStatus(t, rec, http.StatusUnprocessableEntity)

	srv := newTenantServer(&recoveryTenantService{mockTenantService: &mockTenantService{}})
	for _, body := range []string{`{"threshold":0}`, `{bad`} {
		rec, _ = holderPost(srv, "/v1/tenants/acme/barrier/recovery/generate", body, false)
		assertStatus(t, rec, http.StatusBadRequest)
	}
	for _, path := range []string{"/v1/tenants/acme/barrier/recovery/officers/rec-1/claim/begin", "/v1/tenants/acme/barrier/recovery/officers/rec-1/claim/complete"} {
		rec, _ = holderPost(srv, path, `{}`, false)
		assertStatus(t, rec, http.StatusUnauthorized)
	}

	// A tenant service with no recovery domain (the KV service) refuses.
	noDomain := newTenantServer(&mockTenantService{})
	rec, _ = holderPost(noDomain, "/v1/tenants/acme/barrier/recovery/generate", `{"threshold":2}`, false)
	if rec.Code < 400 {
		t.Fatalf("generate on a service with no recovery domain = %d, want a refusal", rec.Code)
	}
}
