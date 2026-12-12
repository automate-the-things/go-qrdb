package mcp

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// recoveryTenant is a tenant service with a recovery domain; each verb
// records the tenant, threshold and peer it saw and returns err when set.
type recoveryTenant struct {
	tenant.TenantServicer
	err       error
	tenantID  string
	threshold int
	peers     []string
}

func (r *recoveryTenant) TenantBarrierRecoveryOfficerRegister(_ context.Context, id string, req *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error) {
	r.tenantID = id
	if r.err != nil {
		return nil, r.err
	}
	return &ceremony.RegisterOfficerResult{CertPEM: []byte("cert"), Role: req.Role}, nil
}

func (r *recoveryTenant) TenantBarrierRecoveryOfficerList(_ context.Context, id string) ([]*ceremony.OfficerStatus, error) {
	r.tenantID = id
	if r.err != nil {
		return nil, r.err
	}
	return []*ceremony.OfficerStatus{{Username: "rec-1"}}, nil
}

func (r *recoveryTenant) TenantBarrierRecoveryShareClaimBegin(_ context.Context, id, _, thumb string) (*ceremony.ChallengeResponse, error) {
	r.tenantID = id
	r.peers = append(r.peers, thumb)
	if r.err != nil {
		return nil, r.err
	}
	return &ceremony.ChallengeResponse{Nonce: []byte{0xab}, ExpiresAt: time.Now().Add(time.Minute)}, nil
}

func (r *recoveryTenant) TenantBarrierRecoveryShareClaimComplete(_ context.Context, id, _, _ string, _ []byte, thumb string) (*ceremony.ShareClaimResult, error) {
	r.tenantID = id
	r.peers = append(r.peers, thumb)
	if r.err != nil {
		return nil, r.err
	}
	return &ceremony.ShareClaimResult{ShareIndex: 1, Envelope: []byte("env")}, nil
}

func (r *recoveryTenant) TenantBarrierRecoveryGenerate(_ context.Context, id string, threshold int, _ seal.FactorPolicy) (*seal.RecoveryKeyResult, error) {
	r.tenantID, r.threshold = id, threshold
	if r.err != nil {
		return nil, r.err
	}
	return &seal.RecoveryKeyResult{Threshold: threshold, TotalShares: 3, ShareCount: 3}, nil
}

func tenantRecoveryArgs(tenantID string) map[string]map[string]any {
	return map[string]map[string]any{
		"qrdb_tenant_barrier_recovery_officer_register":     {"tenant_id": tenantID, "username": "rec-1", "csr_pem": "csr", "role": "custodian"},
		"qrdb_tenant_barrier_recovery_officer_list":         {"tenant_id": tenantID},
		"qrdb_tenant_barrier_recovery_share_claim_begin":    {"tenant_id": tenantID, "username": "rec-1"},
		"qrdb_tenant_barrier_recovery_share_claim_complete": {"tenant_id": tenantID, "username": "rec-1", "nonce_hex": "ab"},
		"qrdb_tenant_barrier_recovery_generate":             {"tenant_id": tenantID, "threshold": 2},
	}
}

func TestTenantRecoveryHolderTools_Generate(t *testing.T) {
	ctx, thumb := peerContext(t)
	svc := &recoveryTenant{}
	var authorized []permission.Permission
	allow := func(_ context.Context, id string, perm permission.Permission) error {
		if id != "acme" {
			t.Fatalf("authorized tenant %q", id)
		}
		authorized = append(authorized, perm)
		return nil
	}
	tools := tenantRecoveryHolderTools(svc, allow)
	for name, args := range tenantRecoveryArgs("acme") {
		res, err := holderTool(t, tools, name)(ctx, buildCallToolRequest(t, name, args))
		if err != nil || res.IsError {
			t.Fatalf("%s: %v %+v", name, err, res)
		}
		if name == "qrdb_tenant_barrier_recovery_generate" && !strings.Contains(resultText(t, res), `"share_count":3`) {
			t.Fatalf("generate result = %s, want three shares", resultText(t, res))
		}
	}
	if svc.tenantID != "acme" || svc.threshold != 2 {
		t.Fatalf("service saw tenant %q threshold %d", svc.tenantID, svc.threshold)
	}
	if len(svc.peers) != 2 || svc.peers[0] != thumb || svc.peers[1] != thumb {
		t.Fatalf("peer thumbprints = %v, want %q twice", svc.peers, thumb)
	}
	if len(authorized) != len(tenantRecoveryArgs("acme")) {
		t.Fatalf("authorized %d calls, want every one", len(authorized))
	}
}

func TestTenantRecoveryHolderTools_Refusals(t *testing.T) {
	ctx, _ := peerContext(t)
	allow := func(context.Context, string, permission.Permission) error { return nil }
	const generate = "qrdb_tenant_barrier_recovery_generate"

	// No recovery holders: the service's BarrierError is a ToolError.
	berr := &tenant.BarrierError{TenantID: "acme", Op: "recovery-generate", Err: ceremony.ErrInsufficientOfficers}
	noHolders := tenantRecoveryHolderTools(&recoveryTenant{err: berr}, allow)
	if _, err := holderTool(t, noHolders, generate)(ctx, buildCallToolRequest(t, generate, map[string]any{"tenant_id": "acme", "threshold": 2})); !errors.Is(err, ceremony.ErrInsufficientOfficers) {
		t.Fatalf("generate with no recovery holders = %v, want ErrInsufficientOfficers", err)
	}

	// A threshold that is not positive never reaches the service.
	svc := &recoveryTenant{}
	tools := tenantRecoveryHolderTools(svc, allow)
	if _, err := holderTool(t, tools, generate)(ctx, buildCallToolRequest(t, generate, map[string]any{"tenant_id": "acme", "threshold": 0})); err == nil || svc.tenantID != "" {
		t.Fatalf("generate threshold 0 = %v (service saw %q), want a refusal", err, svc.tenantID)
	}

	// A missing tenant is an error result; a refused authorization too.
	for name, args := range tenantRecoveryArgs("") {
		res, err := holderTool(t, tools, name)(ctx, buildCallToolRequest(t, name, args))
		if err != nil || !res.IsError {
			t.Errorf("%s without a tenant = %+v, %v", name, res, err)
		}
	}
	denied := tenantRecoveryHolderTools(svc, func(context.Context, string, permission.Permission) error { return errors.New("denied") })
	for name, args := range tenantRecoveryArgs("acme") {
		res, err := holderTool(t, denied, name)(ctx, buildCallToolRequest(t, name, args))
		if err != nil || !res.IsError {
			t.Errorf("%s denied = %+v, %v", name, res, err)
		}
	}

	// A claim needs the holder's certificate.
	for _, name := range []string{"qrdb_tenant_barrier_recovery_share_claim_begin", "qrdb_tenant_barrier_recovery_share_claim_complete"} {
		if _, err := holderTool(t, tools, name)(context.Background(), buildCallToolRequest(t, name, tenantRecoveryArgs("acme")[name])); err == nil {
			t.Errorf("%s ran without a certificate", name)
		}
	}

	// A tenant service with no recovery domain refuses every tool.
	noDomain := tenantRecoveryHolderTools(&holderTenant{}, allow)
	for name, args := range tenantRecoveryArgs("acme") {
		if _, err := holderTool(t, noDomain, name)(ctx, buildCallToolRequest(t, name, args)); !errors.Is(err, tenant.ErrBarrierNotEnabled) {
			t.Errorf("%s with no recovery domain = %v, want ErrBarrierNotEnabled", name, err)
		}
	}
}
