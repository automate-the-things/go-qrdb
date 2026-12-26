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

package quic

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// shamirSplitTenantSvc answers every init with result.
type shamirSplitTenantSvc struct {
	*mockTenantService
	result *tenant.TenantBarrierInitResult
}

func (s *shamirSplitTenantSvc) TenantBarrierInitWithStrategy(context.Context, string, []byte, int, int, seal.StrategyID, *tenant.TenantBarrierShamirRoster, ...tenant.TenantBarrierInitOption) (*tenant.TenantBarrierInitResult, error) {
	return s.result, nil
}

func newShamirSplitServer(t *testing.T) (*Server, *shamirSplitTenantSvc) {
	t.Helper()
	svc := &shamirSplitTenantSvc{mockTenantService: &mockTenantService{}, result: &tenant.TenantBarrierInitResult{
		TenantID: "acme", Strategy: "shamir", Threshold: 2, TotalShares: 2,
		Roster: []byte("roster"), UnsealKeyCheck: []byte("check"),
	}}
	return newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(svc)), svc
}

func TestHandleTenantBarrierInit_ReturnsTheShamirSplit(t *testing.T) {
	srv, _ := newShamirSplitServer(t)
	payload, _ := json.Marshal(quicTenantBarrierInitRequest{TenantID: "acme", Strategy: "shamir"})

	out, err := srv.handleTenantBarrierInit(context.Background(), payload)
	if err != nil {
		t.Fatalf("handleTenantBarrierInit: %v", err)
	}
	var resp quicTenantBarrierInitResponse
	if err := json.Unmarshal(out, &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if string(resp.Roster) != "roster" || string(resp.UnsealKeyCheck) != "check" || resp.Threshold != 2 {
		t.Fatalf("resp = %+v, want the prepared split", resp)
	}
}

func TestHandleTenantBarrierInit_CarriesAPendingAdmin(t *testing.T) {
	srv, svc := newShamirSplitServer(t)
	svc.result.AdminPending = true
	payload, _ := json.Marshal(quicTenantBarrierInitRequest{TenantID: "acme", Strategy: "shamir"})

	out, err := srv.handleTenantBarrierInit(context.Background(), payload)
	if err != nil {
		t.Fatalf("handleTenantBarrierInit: %v", err)
	}
	var resp quicTenantBarrierInitResponse
	if err := json.Unmarshal(out, &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !resp.AdminPending {
		t.Fatalf("resp = %+v, want admin_pending", resp)
	}
}

func TestHandleTenantBarrierInit_CompletedAdminIsNotPending(t *testing.T) {
	srv, _ := newShamirSplitServer(t)
	payload, _ := json.Marshal(quicTenantBarrierInitRequest{TenantID: "acme", Strategy: "shamir"})

	out, err := srv.handleTenantBarrierInit(context.Background(), payload)
	if err != nil {
		t.Fatalf("handleTenantBarrierInit: %v", err)
	}
	var resp quicTenantBarrierInitResponse
	if err := json.Unmarshal(out, &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if resp.AdminPending {
		t.Fatalf("resp = %+v, want no pending admin", resp)
	}
}

func TestHandleTenantBarrierInit_NonShamirOmitsTheSplit(t *testing.T) {
	srv, svc := newShamirSplitServer(t)
	svc.result = &tenant.TenantBarrierInitResult{TenantID: "acme", Strategy: "passphrase"}
	payload, _ := json.Marshal(quicTenantBarrierInitRequest{TenantID: "acme", Strategy: "passphrase"})

	out, err := srv.handleTenantBarrierInit(context.Background(), payload)
	if err != nil {
		t.Fatalf("handleTenantBarrierInit: %v", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(out, &fields); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, ok := fields["roster"]; ok {
		t.Errorf("response %s carries a roster", out)
	}
	if _, ok := fields["unseal_key_check"]; ok {
		t.Errorf("response %s carries an unseal key check", out)
	}
}
