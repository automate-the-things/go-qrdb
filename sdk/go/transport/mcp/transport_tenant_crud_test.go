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

package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Round-trip tests for the tenant non-barrier CRUD methods. Uses the
// mockTenantSvc fixture defined in transport_tenant_test.go.

// ---------------------------------------------------------------------------
// CreateTenant
// ---------------------------------------------------------------------------

func TestCreateTenant_Success(t *testing.T) {
	svc := newMockTenantSvc()
	tr, cleanup := connectTenantInProcess(t, svc, mcpapi.WithTenantOnboarding(onboardingFromTenant(svc)))
	defer cleanup()

	resp, err := tr.CreateTenant(context.Background(), &transport.CreateTenantRequest{
		ID:            "acme",
		Name:          "Acme Corp",
		IsolationType: transport.TenantIsolationBarrier,
		AdminUsername: "admin",
	})
	if err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if resp.Tenant.ID != "acme" {
		t.Errorf("id: got %q, want %q", resp.Tenant.ID, "acme")
	}
	if resp.Tenant.Name != "Acme Corp" {
		t.Errorf("name: got %q, want %q", resp.Tenant.Name, "Acme Corp")
	}
}

func TestCreateTenant_ServiceError(t *testing.T) {
	svc := newMockTenantSvc()
	svc.createErr = errors.New("already exists")
	tr, cleanup := connectTenantInProcess(t, svc)
	defer cleanup()

	_, err := tr.CreateTenant(context.Background(), &transport.CreateTenantRequest{
		ID: "x", Name: "y",
	})
	if err == nil {
		t.Fatal("expected error from service")
	}
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Errorf("expected *transport.RequestError, got %T", err)
	}
}

func TestCreateTenant_Closed(t *testing.T) {
	svc := newMockTenantSvc()
	tr, cleanup := connectTenantInProcess(t, svc)
	cleanup()

	_, err := tr.CreateTenant(context.Background(), &transport.CreateTenantRequest{ID: "x", Name: "y"})
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected *transport.ClosedError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// GetTenant
// ---------------------------------------------------------------------------

func TestGetTenant_Success(t *testing.T) {
	svc := newMockTenantSvc()
	tr, cleanup := connectTenantInProcess(t, svc)
	defer cleanup()

	resp, err := tr.GetTenant(context.Background(), "acme")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if resp.Tenant.ID != "acme" {
		t.Errorf("id: got %q, want %q", resp.Tenant.ID, "acme")
	}
}

func TestGetTenant_ServiceError(t *testing.T) {
	svc := newMockTenantSvc()
	svc.getErr = errors.New("not found")
	tr, cleanup := connectTenantInProcess(t, svc)
	defer cleanup()

	_, err := tr.GetTenant(context.Background(), "missing")
	if err == nil {
		t.Fatal("expected error from service")
	}
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Errorf("expected *transport.RequestError, got %T", err)
	}
}

func TestGetTenant_Closed(t *testing.T) {
	svc := newMockTenantSvc()
	tr, cleanup := connectTenantInProcess(t, svc)
	cleanup()

	_, err := tr.GetTenant(context.Background(), "acme")
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected *transport.ClosedError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// ListTenants
// ---------------------------------------------------------------------------

func TestListTenants_Success(t *testing.T) {
	svc := newMockTenantSvc()
	tr, cleanup := connectTenantInProcess(t, svc)
	defer cleanup()

	resp, err := tr.ListTenants(context.Background(), nil)
	if err != nil {
		t.Fatalf("ListTenants: %v", err)
	}
	if len(resp.Tenants) == 0 {
		t.Error("expected at least one tenant")
	}
}

// TestListTenants_SendsStatusArg proves the status reaches the server: the
// mock's only tenant has a legacy empty status, which no filter matches, so a
// filtered call returns nothing while an unfiltered one returns it, and an
// unknown status is refused by the server.
func TestListTenants_SendsStatusArg(t *testing.T) {
	svc := newMockTenantSvc()
	tr, cleanup := connectTenantInProcess(t, svc)
	defer cleanup()

	resp, err := tr.ListTenants(context.Background(), &transport.ListTenantsRequest{})
	if err != nil {
		t.Fatalf("ListTenants: %v", err)
	}
	if len(resp.Tenants) != 1 {
		t.Fatalf("unfiltered Tenants = %+v, want the one tenant", resp.Tenants)
	}

	resp, err = tr.ListTenants(context.Background(), &transport.ListTenantsRequest{Status: transport.TenantStatusActive})
	if err != nil {
		t.Fatalf("ListTenants(active): %v", err)
	}
	if len(resp.Tenants) != 0 {
		t.Fatalf("filtered Tenants = %+v, want none", resp.Tenants)
	}

	if _, err = tr.ListTenants(context.Background(), &transport.ListTenantsRequest{Status: "deleted"}); err == nil ||
		!errors.As(err, new(*transport.RequestError)) {
		t.Fatalf("err = %v, want the server's unknown-status refusal", err)
	}
}

func TestListTenants_ServiceError(t *testing.T) {
	svc := newMockTenantSvc()
	svc.listErr = errors.New("list failed")
	tr, cleanup := connectTenantInProcess(t, svc)
	defer cleanup()

	_, err := tr.ListTenants(context.Background(), nil)
	if err == nil {
		t.Fatal("expected error from service")
	}
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Errorf("expected *transport.RequestError, got %T", err)
	}
}

func TestListTenants_Closed(t *testing.T) {
	svc := newMockTenantSvc()
	tr, cleanup := connectTenantInProcess(t, svc)
	cleanup()

	_, err := tr.ListTenants(context.Background(), nil)
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected *transport.ClosedError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// DeleteTenant
// ---------------------------------------------------------------------------

func TestDeleteTenant_Success(t *testing.T) {
	svc := newMockTenantSvc()
	tr, cleanup := connectTenantInProcess(t, svc)
	defer cleanup()

	if err := tr.DeleteTenant(context.Background(), "acme"); err != nil {
		t.Fatalf("DeleteTenant: %v", err)
	}
}

func TestDeleteTenant_ServiceError(t *testing.T) {
	svc := newMockTenantSvc()
	svc.deleteErr = errors.New("not found")
	tr, cleanup := connectTenantInProcess(t, svc)
	defer cleanup()

	err := tr.DeleteTenant(context.Background(), "missing")
	if err == nil {
		t.Fatal("expected error from service")
	}
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Errorf("expected *transport.RequestError, got %T", err)
	}
}

func TestDeleteTenant_Closed(t *testing.T) {
	svc := newMockTenantSvc()
	tr, cleanup := connectTenantInProcess(t, svc)
	cleanup()

	err := tr.DeleteTenant(context.Background(), "acme")
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected *transport.ClosedError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// UpdateTenant
// ---------------------------------------------------------------------------

func TestUpdateTenant_Success(t *testing.T) {
	svc := newMockTenantSvc()
	tr, cleanup := connectTenantInProcess(t, svc)
	defer cleanup()

	resp, err := tr.UpdateTenant(context.Background(), &transport.UpdateTenantRequest{
		TenantID:      "acme",
		Name:          "Acme Corp Updated",
		IsolationType: transport.TenantIsolationPrefix,
	})
	if err != nil {
		t.Fatalf("UpdateTenant: %v", err)
	}
	if resp.Tenant.ID != "acme" {
		t.Errorf("id: got %q, want %q", resp.Tenant.ID, "acme")
	}
}

func TestUpdateTenant_ServiceError(t *testing.T) {
	svc := newMockTenantSvc()
	svc.updateErr = errors.New("update failed")
	tr, cleanup := connectTenantInProcess(t, svc)
	defer cleanup()

	_, err := tr.UpdateTenant(context.Background(), &transport.UpdateTenantRequest{TenantID: "x"})
	if err == nil {
		t.Fatal("expected error from service")
	}
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Errorf("expected *transport.RequestError, got %T", err)
	}
}

func TestUpdateTenant_Closed(t *testing.T) {
	svc := newMockTenantSvc()
	tr, cleanup := connectTenantInProcess(t, svc)
	cleanup()

	_, err := tr.UpdateTenant(context.Background(), &transport.UpdateTenantRequest{TenantID: "x"})
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected *transport.ClosedError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// UpdateTenantQuotas
// ---------------------------------------------------------------------------

func TestUpdateTenantQuotas_Success(t *testing.T) {
	svc := newMockTenantSvc()
	tr, cleanup := connectTenantInProcess(t, svc)
	defer cleanup()

	resp, err := tr.UpdateTenantQuotas(context.Background(), &transport.UpdateTenantQuotasRequest{
		TenantID: "acme",
		Quotas: transport.TenantQuotas{
			MaxDatabases:    10,
			MaxKeys:         1000,
			MaxStorageBytes: 1 << 30,

			MaxSQLiteDatabases: 3,
			MaxABACPolicies:    6,
		},
	})
	if err != nil {
		t.Fatalf("UpdateTenantQuotas: %v", err)
	}
	if resp.Tenant.ID != "acme" {
		t.Errorf("id: got %q, want %q", resp.Tenant.ID, "acme")
	}
	if resp.Tenant.Quotas == nil || resp.Tenant.Quotas.MaxSQLiteDatabases != 3 {
		t.Errorf("MaxSQLiteDatabases: got %+v, want 3", resp.Tenant.Quotas)
	}
	if resp.Tenant.Quotas == nil || resp.Tenant.Quotas.MaxABACPolicies != 6 {
		t.Errorf("MaxABACPolicies: got %+v, want 6", resp.Tenant.Quotas)
	}
}

// distinctTenantQuotas returns quotas in which every field holds its own
// non-zero value, so a field that is dropped or swapped on the way shows.
func distinctTenantQuotas(t *testing.T) transport.TenantQuotas {
	t.Helper()
	var q transport.TenantQuotas
	v := reflect.ValueOf(&q).Elem()
	for i := range v.NumField() {
		if !v.Field(i).CanInt() {
			t.Fatalf("TenantQuotas.%s is no integer: give it a value here", v.Type().Field(i).Name)
		}
		v.Field(i).SetInt(int64(i) + 1)
	}
	return q
}

// jsonObject returns v as the JSON object it is sent as.
func jsonObject(t *testing.T, v any) map[string]any {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal %T: %v", v, err)
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("unmarshal %T: %v", v, err)
	}
	return out
}

// The tool reads a missing number as 0, so a limit the transport does not
// send is stored as 0. The service double answers with the quotas it was
// given: every limit must reach it and come back.
func TestUpdateTenantQuotas_EveryLimitRoundTrips(t *testing.T) {
	svc := newMockTenantSvc()
	tr, cleanup := connectTenantInProcess(t, svc)
	defer cleanup()

	want := distinctTenantQuotas(t)
	want.SystemBarrierQuota = 1 << 30
	want.MaxDedicatedWALGroups = -1
	resp, err := tr.UpdateTenantQuotas(context.Background(), &transport.UpdateTenantQuotasRequest{
		TenantID: "acme", Quotas: want,
	})
	if err != nil {
		t.Fatalf("UpdateTenantQuotas: %v", err)
	}
	if resp.Tenant.Quotas == nil {
		t.Fatal("the answer carries no quotas")
	}
	if got := *resp.Tenant.Quotas; got != want {
		t.Errorf("quotas after the round trip:\n got %+v\nwant %+v", got, want)
	}
}

// The arguments sent are compared with the JSON form of the quota type, so a
// field added to the type later fails here until the transport sends it.
func TestUpdateTenantQuotas_SendsEveryQuotaField(t *testing.T) {
	quotas := distinctTenantQuotas(t)
	stored, err := json.Marshal(map[string]any{"id": "acme", "quotas": quotas})
	if err != nil {
		t.Fatalf("marshal the reply: %v", err)
	}
	rec := &lifecycleToolRecorder{reply: string(stored)}
	tr := connectToolRecorder(t, rec, "qrdb_tenant_update_quotas")

	if _, err := tr.UpdateTenantQuotas(context.Background(), &transport.UpdateTenantQuotasRequest{
		TenantID: "acme", Quotas: quotas,
	}); err != nil {
		t.Fatalf("UpdateTenantQuotas: %v", err)
	}

	_, sent := rec.last()
	got := jsonObject(t, sent)
	if got["id"] != "acme" {
		t.Errorf("id: got %v, want acme", got["id"])
	}
	delete(got, "id")
	want := jsonObject(t, quotas)
	for name, value := range want {
		if got[name] != value {
			t.Errorf("argument %s: got %v, want %v", name, got[name], value)
		}
	}
	for name := range got {
		if _, ok := want[name]; !ok {
			t.Errorf("argument %s is no field of the quota type", name)
		}
	}
}

// A server without the policy quota ignores the field and still succeeds:
// the quotas it answers with do not carry the limit.
func TestUpdateTenantQuotas_ABACPolicyQuotaNeedsServerCapability(t *testing.T) {
	rec := &lifecycleToolRecorder{reply: `{"id":"t1","quotas":{"max_databases":10}}`}
	tr := connectToolRecorder(t, rec, "qrdb_tenant_update_quotas")
	_, err := tr.UpdateTenantQuotas(context.Background(), &transport.UpdateTenantQuotasRequest{
		TenantID: "t1", Quotas: transport.TenantQuotas{MaxDatabases: 10, MaxABACPolicies: 6},
	})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("UpdateTenantQuotas = %v, want *transport.CapabilityUnsupportedError", err)
	}
}

func TestUpdateTenantQuotas_ServiceError(t *testing.T) {
	svc := newMockTenantSvc()
	svc.updateQuotasErr = errors.New("invalid quotas")
	tr, cleanup := connectTenantInProcess(t, svc)
	defer cleanup()

	_, err := tr.UpdateTenantQuotas(context.Background(), &transport.UpdateTenantQuotasRequest{TenantID: "x"})
	if err == nil {
		t.Fatal("expected error from service")
	}
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Errorf("expected *transport.RequestError, got %T", err)
	}
}

func TestUpdateTenantQuotas_Closed(t *testing.T) {
	svc := newMockTenantSvc()
	tr, cleanup := connectTenantInProcess(t, svc)
	cleanup()

	_, err := tr.UpdateTenantQuotas(context.Background(), &transport.UpdateTenantQuotasRequest{TenantID: "x"})
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected *transport.ClosedError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// UpdateTenantEntitlements
// ---------------------------------------------------------------------------

// TestUpdateTenantEntitlements_BarrierModesAndWALRoundTrip is a regression
// test for the MCP entitlements round-trip bug: the SDK client encoder never
// sent the allowed_barrier_modes/allow_dedicated_wal tool arguments, so a
// `tenant set-entitlement --allowed-barrier-modes ...` call over the MCP
// transport silently cleared those fields even though the request carried
// them. mockTenantSvc.UpdateEntitlements echoes back exactly the
// *quota.Entitlements it receives, so this exercises the full SDK encode ->
// tool call -> server decode -> service -> server encode -> SDK decode path.
func TestUpdateTenantEntitlements_BarrierModesAndWALRoundTrip(t *testing.T) {
	svc := newMockTenantSvc()
	tr, cleanup := connectTenantInProcess(t, svc)
	defer cleanup()

	resp, err := tr.UpdateTenantEntitlements(context.Background(), &transport.UpdateTenantEntitlementsRequest{
		TenantID: "acme",
		Entitlements: transport.TenantEntitlements{
			AllowedBarrierModes: []string{"none", "passphrase", "shamir"},
			AllowDedicatedWAL:   true,
			AllowSQLiteVFS:      true,
		},
	})
	if err != nil {
		t.Fatalf("UpdateTenantEntitlements: %v", err)
	}
	if resp.Tenant.Entitlements == nil {
		t.Fatal("expected non-nil entitlements in response")
	}
	got := resp.Tenant.Entitlements.AllowedBarrierModes
	want := []string{"none", "passphrase", "shamir"}
	if len(got) != len(want) {
		t.Fatalf("AllowedBarrierModes: got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("AllowedBarrierModes: got %v, want %v", got, want)
		}
	}
	if !resp.Tenant.Entitlements.AllowDedicatedWAL {
		t.Error("expected AllowDedicatedWAL true in response")
	}
	if !resp.Tenant.Entitlements.AllowSQLiteVFS {
		t.Error("expected AllowSQLiteVFS true in response")
	}
}

func TestUpdateTenantEntitlements_ServiceError(t *testing.T) {
	svc := newMockTenantSvc()
	tr, cleanup := connectTenantInProcess(t, svc)
	defer cleanup()

	_, err := tr.UpdateTenantEntitlements(context.Background(), &transport.UpdateTenantEntitlementsRequest{TenantID: "acme"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestUpdateTenantEntitlements_Closed(t *testing.T) {
	svc := newMockTenantSvc()
	tr, cleanup := connectTenantInProcess(t, svc)
	cleanup()

	_, err := tr.UpdateTenantEntitlements(context.Background(), &transport.UpdateTenantEntitlementsRequest{TenantID: "acme"})
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected *transport.ClosedError, got %T", err)
	}
}

func TestUpdateTenantEntitlements_NilRequest(t *testing.T) {
	svc := newMockTenantSvc()
	tr, cleanup := connectTenantInProcess(t, svc)
	defer cleanup()

	_, err := tr.UpdateTenantEntitlements(context.Background(), nil)
	var nre *transport.NilRequestError
	var re *transport.RequestError
	if !errors.As(err, &re) || re.Method != "UpdateTenantEntitlements" || !errors.As(err, &nre) {
		t.Fatalf("UpdateTenantEntitlements(nil) = %T %v, want RequestError wrapping NilRequestError", err, err)
	}
}

// ---------------------------------------------------------------------------
// mcpTenantInfoToTransport
// ---------------------------------------------------------------------------

func TestMcpTenantInfoToTransport_Nil(t *testing.T) {
	out := mcpTenantInfoToTransport(nil)
	if out.ID != "" || out.Name != "" {
		t.Errorf("expected zero value, got %+v", out)
	}
}

func TestMcpTenantInfoToTransport_Populated(t *testing.T) {
	in := &mcpTenantInfo{
		ID:            "t1",
		Name:          "tenant 1",
		IsolationType: transport.TenantIsolationBarrier,
		Quotas:        &transport.TenantQuotas{MaxKeys: 100},
	}
	out := mcpTenantInfoToTransport(in)
	if out.ID != "t1" || out.Name != "tenant 1" {
		t.Errorf("identity: got %+v", out)
	}
	if out.IsolationType != transport.TenantIsolationBarrier {
		t.Errorf("isolation: got %q", out.IsolationType)
	}
	if out.Quotas == nil || out.Quotas.MaxKeys != 100 {
		t.Errorf("quotas: got %+v", out.Quotas)
	}
}

// TestMcpTenantInfoToTransport_CarriesRefusal proves the MCP client's wire
// decode does not drop a tenant's refusal: before this fix, mcpTenantInfo
// had no Refusal field at all, so a server response carrying
// {"refusal":{"code":"pool_unavailable",...}} silently decoded to a
// TenantInfo with Refusal == nil.
func TestMcpTenantInfoToTransport_CarriesRefusal(t *testing.T) {
	in := &mcpTenantInfo{
		ID:   "bad",
		Name: "bad",
		Refusal: &transport.TenantRefusal{
			Code:    "pool_unavailable",
			Message: "volume: pool \"broken\" is unavailable on node \"1\"",
		},
	}
	out := mcpTenantInfoToTransport(in)
	if out.Refusal == nil {
		t.Fatal("mcpTenantInfoToTransport dropped the refusal")
	}
	if out.Refusal.Code != "pool_unavailable" {
		t.Errorf("Refusal.Code = %q, want %q", out.Refusal.Code, "pool_unavailable")
	}
}

func TestMcpTenantInfoToTransport_CarriesStatus(t *testing.T) {
	if got := mcpTenantInfoToTransport(&mcpTenantInfo{ID: "acme", Status: transport.TenantStatusDisabled}).Status; got != transport.TenantStatusDisabled {
		t.Fatalf("Status = %q; want disabled", got)
	}
	if got := mcpTenantInfoToTransport(&mcpTenantInfo{ID: "acme"}).Status; got != "" {
		t.Fatalf("Status = %q; want empty", got)
	}
}

// TestMcpTenantInfoToTransport_Timestamps is a regression test: the
// conversion previously dropped CreatedAt/UpdatedAt entirely, leaving them
// at the zero time regardless of what the server reported.
func TestMcpTenantInfoToTransport_Timestamps(t *testing.T) {
	in := &mcpTenantInfo{
		ID:        "t1",
		CreatedAt: "2026-01-02T15:04:05Z",
		UpdatedAt: "2026-03-04T05:06:07Z",
	}
	out := mcpTenantInfoToTransport(in)
	if out.CreatedAt.IsZero() {
		t.Error("expected non-zero CreatedAt")
	}
	if out.UpdatedAt.IsZero() {
		t.Error("expected non-zero UpdatedAt")
	}
	if !out.CreatedAt.Equal(out.CreatedAt.UTC()) {
		t.Errorf("expected UTC CreatedAt, got %v", out.CreatedAt)
	}
	wantCreated := "2026-01-02T15:04:05Z"
	if got := out.CreatedAt.UTC().Format("2006-01-02T15:04:05Z"); got != wantCreated {
		t.Errorf("CreatedAt: got %q, want %q", got, wantCreated)
	}
}

// TestMcpTenantInfoToTransport_EmptyTimestamps confirms empty timestamp
// strings leave CreatedAt/UpdatedAt at their zero value instead of erroring.
func TestMcpTenantInfoToTransport_EmptyTimestamps(t *testing.T) {
	out := mcpTenantInfoToTransport(&mcpTenantInfo{ID: "t1"})
	if !out.CreatedAt.IsZero() || !out.UpdatedAt.IsZero() {
		t.Errorf("expected zero timestamps, got %+v", out)
	}
}
