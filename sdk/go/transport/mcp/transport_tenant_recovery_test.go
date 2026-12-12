// Copyright (c) 2026 Jeremy Hahn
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

package mcp

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// recoveryTenant answers the tenant recovery-domain verbs on top of the
// tenant holder double.
type recoveryTenant struct {
	*holderTenant
}

func (h *recoveryTenant) TenantBarrierRecoveryOfficerRegister(ctx context.Context, tenantID string, r *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error) {
	return h.TenantBarrierOfficerRegister(ctx, tenantID, r)
}

func (h *recoveryTenant) TenantBarrierRecoveryOfficerList(ctx context.Context, tenantID string) ([]*ceremony.OfficerStatus, error) {
	return h.TenantBarrierOfficerList(ctx, tenantID)
}

func (h *recoveryTenant) TenantBarrierRecoveryGenerate(_ context.Context, tenantID string, threshold int, _ seal.FactorPolicy) (*seal.RecoveryKeyResult, error) {
	if err := h.seen(tenantID); err != nil {
		return nil, err
	}
	return &seal.RecoveryKeyResult{ShareCount: 3, Threshold: threshold, TotalShares: 3}, nil
}

// TestMCP_TenantRecovery_ShareClaimNeedsHolderCertificate pins that the
// tenant recovery share-claim verbs are refused as a RequestError naming the
// verb when the client carries no holder certificate.
func (h *recoveryTenant) TenantBarrierRecoveryShareClaimBegin(_ context.Context, tenantID, _, _ string) (*ceremony.ChallengeResponse, error) {
	return nil, h.seen(tenantID)
}

func (h *recoveryTenant) TenantBarrierRecoveryShareClaimComplete(_ context.Context, tenantID, _, _ string, _ []byte, _ string) (*ceremony.ShareClaimResult, error) {
	return nil, h.seen(tenantID)
}

// TestMCP_TenantRecovery_Verbs drives the recovery verbs through an
// in-process MCP server and pins what reached the service and what came back.
func TestMCP_TenantRecovery_Verbs(t *testing.T) {
	svc := &recoveryTenant{&holderTenant{mockTenantSvc: newMockTenantSvc()}}
	tr, cleanup := connectTenantInProcess(t, svc)
	defer cleanup()
	ctx := context.Background()

	reg, err := tr.TenantBarrierRecoveryOfficerRegister(ctx, &transport.TenantOfficerRegisterRequest{TenantID: "acme", Username: "rec-1", CSRPEM: "c"})
	if err != nil {
		t.Fatalf("TenantBarrierRecoveryOfficerRegister: %v", err)
	}
	if string(reg.CertPEM) != "cert-rec-1" {
		t.Fatalf("TenantBarrierRecoveryOfficerRegister = %+v", reg)
	}
	officers, err := tr.TenantBarrierRecoveryOfficerList(ctx, "globex")
	if err != nil || len(officers) != 1 || officers[0].Username != "carol" {
		t.Fatalf("TenantBarrierRecoveryOfficerList = %+v, %v", officers, err)
	}
	keys, err := tr.TenantBarrierRecoveryGenerate(ctx, &transport.TenantRecoveryGenerateRequest{TenantID: "acme", Threshold: 2})
	if err != nil || keys.Threshold != 2 || keys.ShareCount != 3 {
		t.Fatalf("TenantBarrierRecoveryGenerate = %+v, %v", keys, err)
	}
	if got := svc.tenants; len(got) != 3 || got[0] != "acme" || got[1] != "globex" || got[2] != "acme" {
		t.Fatalf("service saw tenants %v", got)
	}
}

func TestMCP_TenantRecovery_ShareClaimNeedsHolderCertificate(t *testing.T) {
	svc := &recoveryTenant{&holderTenant{mockTenantSvc: newMockTenantSvc()}}
	tr, cleanup := connectTenantInProcess(t, svc)
	defer cleanup()
	ctx := context.Background()

	_, err := tr.TenantBarrierRecoveryShareClaimBegin(ctx, &transport.TenantShareClaimBeginRequest{TenantID: "acme", Username: "carol"})
	requireRequestError(t, err, "TenantBarrierRecoveryShareClaimBegin")
	_, err = tr.TenantBarrierRecoveryShareClaimComplete(ctx, &transport.TenantShareClaimCompleteRequest{TenantID: "acme", Username: "carol"})
	requireRequestError(t, err, "TenantBarrierRecoveryShareClaimComplete")
}

// TestMCP_TenantRecovery_RefusalsAndClosed pins that a service refusal comes
// back as an error and that every verb refuses on a closed transport.
func TestMCP_TenantRecovery_RefusalsAndClosed(t *testing.T) {
	svc := &recoveryTenant{&holderTenant{mockTenantSvc: newMockTenantSvc(), err: tenant.ErrTenantNotFound}}
	tr, cleanup := connectTenantInProcess(t, svc)
	defer cleanup()
	ctx := context.Background()

	calls := map[string]func() error{
		"TenantBarrierRecoveryOfficerRegister": func() error {
			_, err := tr.TenantBarrierRecoveryOfficerRegister(ctx, &transport.TenantOfficerRegisterRequest{TenantID: "acme", Username: "u", CSRPEM: "c"})
			return err
		},
		"TenantBarrierRecoveryOfficerList": func() error { _, err := tr.TenantBarrierRecoveryOfficerList(ctx, "acme"); return err },
		"TenantBarrierRecoveryGenerate": func() error {
			_, err := tr.TenantBarrierRecoveryGenerate(ctx, &transport.TenantRecoveryGenerateRequest{TenantID: "acme", Threshold: 2})
			return err
		},
	}
	for name, call := range calls {
		if err := call(); err == nil {
			t.Errorf("%s succeeded when the service refused", name)
		}
	}

	if err := tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for _, call := range calls {
		requireClosed(t, call())
	}
	_, err := tr.TenantBarrierRecoveryShareClaimBegin(ctx, &transport.TenantShareClaimBeginRequest{TenantID: "acme", Username: "u"})
	requireClosed(t, err)
	_, err = tr.TenantBarrierRecoveryShareClaimComplete(ctx, &transport.TenantShareClaimCompleteRequest{TenantID: "acme", Username: "u"})
	requireClosed(t, err)
}
