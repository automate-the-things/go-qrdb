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

package rest

import (
	"bytes"
	"context"
	"crypto"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/internal/barrierkeywire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/bootstrap"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/initproof/initprooftest"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// errSentinel is a generic error used in table tests to trigger error branches.
var errSentinel = errors.New("sentinel error")

// ---------------------------------------------------------------------------
// Mock: TenantServicer
// ---------------------------------------------------------------------------

type mockTenantService struct {
	tenant.TenantServicer
	createTenantFn        func(ctx context.Context, id, name string, isolationType tenant.IsolationType) (*tenant.TenantInfo, error)
	getTenantFn           func(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
	listTenantsFn         func(ctx context.Context) ([]tenant.TenantInfo, error)
	deleteTenantFn        func(ctx context.Context, tenantID string) error
	updateTenantFn        func(ctx context.Context, tenantID string, patch tenant.TenantPatch) (*tenant.TenantInfo, error)
	updateQuotasFn        func(ctx context.Context, tenantID string, quotas *quota.Quotas) (*tenant.TenantInfo, error)
	tenantBarrierInitFn   func(ctx context.Context, tenantID string, passphrase []byte, threshold, shares int) error
	tenantBarrierUnsealFn func(ctx context.Context, tenantID string, key []byte) error
	tenantBarrierSealFn   func(ctx context.Context, tenantID string) error
	tenantBarrierStatusFn func(ctx context.Context, tenantID string) (*tenant.TenantBarrierStatus, error)

	officerRegisterFn func(ctx context.Context, tenantID string, req *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error)
	officerListFn     func(ctx context.Context, tenantID string) ([]*ceremony.OfficerStatus, error)
	claimBeginFn      func(ctx context.Context, tenantID, username, thumbprint string) (*ceremony.ChallengeResponse, error)
	claimCompleteFn   func(ctx context.Context, tenantID, username, nonceHex string, sig []byte, thumbprint string) (*ceremony.ShareClaimResult, error)
	quorumBeginFn     func(ctx context.Context, tenantID string, op seal.QuorumOp, username, factor string) (*ceremony.QuorumChallenge, error)
	quorumSubmitFn    func(ctx context.Context, tenantID string, sub *seal.HolderSubmission) (*seal.QuorumOutcome, error)
	rekeyStartFn      func(ctx context.Context, tenantID string, threshold int, policy seal.FactorPolicy) (*seal.QuorumRoundInfo, error)
	officerRevokeFn   func(ctx context.Context, tenantID, username string, threshold int) (*seal.QuorumRoundInfo, error)
}

func (m *mockTenantService) CreateTenant(ctx context.Context, id, name string, isolationType tenant.IsolationType, _ ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	if m.createTenantFn != nil {
		return m.createTenantFn(ctx, id, name, isolationType)
	}
	return nil, nil
}

func (m *mockTenantService) GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error) {
	if m.getTenantFn != nil {
		return m.getTenantFn(ctx, tenantID)
	}
	return nil, nil
}

func (m *mockTenantService) ListDeletedTenants(_ context.Context, _ string, _ int) (*tenant.DeletedTenantsPage, error) {
	return &tenant.DeletedTenantsPage{}, nil
}

func (m *mockTenantService) ReconcileDeletedTenants(_ context.Context) (*tenant.ReconcileReport, error) {
	return &tenant.ReconcileReport{}, nil
}

func (m *mockTenantService) ListTenants(ctx context.Context) ([]tenant.TenantInfo, error) {
	if m.listTenantsFn != nil {
		return m.listTenantsFn(ctx)
	}
	return nil, nil
}

// UndoCreateTenant undoes a create the way this double deletes one.
func (m *mockTenantService) UndoCreateTenant(ctx context.Context, tenantID string) error {
	return m.DeleteTenant(ctx, tenantID)
}

func (m *mockTenantService) DeleteTenant(ctx context.Context, tenantID string) error {
	if m.deleteTenantFn != nil {
		return m.deleteTenantFn(ctx, tenantID)
	}
	return nil
}

func (m *mockTenantService) UpdateTenant(ctx context.Context, tenantID string, patch tenant.TenantPatch) (*tenant.TenantInfo, error) {
	if m.updateTenantFn != nil {
		return m.updateTenantFn(ctx, tenantID, patch)
	}
	return nil, nil
}

func (m *mockTenantService) UpdateQuotas(ctx context.Context, tenantID string, quotas *quota.Quotas) (*tenant.TenantInfo, error) {
	if m.updateQuotasFn != nil {
		return m.updateQuotasFn(ctx, tenantID, quotas)
	}
	return nil, nil
}

func (m *mockTenantService) UpdateEntitlements(ctx context.Context, id string, e *quota.Entitlements) (*tenant.TenantInfo, error) {
	return &tenant.TenantInfo{ID: id, Entitlements: e}, nil
}

func (m *mockTenantService) TenantBarrierInit(ctx context.Context, tenantID string, passphrase []byte, threshold, shares int) (*tenant.TenantBarrierInitResult, error) {
	if m.tenantBarrierInitFn != nil {
		return nil, m.tenantBarrierInitFn(ctx, tenantID, passphrase, threshold, shares)
	}
	return nil, nil
}

func (m *mockTenantService) TenantBarrierInitWithStrategy(ctx context.Context, tenantID string, passphrase []byte, threshold, shares int, _ seal.StrategyID, _ *tenant.TenantBarrierShamirRoster, _ ...tenant.TenantBarrierInitOption) (*tenant.TenantBarrierInitResult, error) {
	return m.TenantBarrierInit(ctx, tenantID, passphrase, threshold, shares)
}

func (m *mockTenantService) TenantBarrierInitBegin(context.Context, *tenant.TenantBarrierInitBeginRequest) (*tenant.TenantBarrierInitBeginResult, error) {
	return nil, tenant.ErrBarrierNotEnabled
}

func (m *mockTenantService) TenantBarrierInitComplete(context.Context, *tenant.TenantBarrierInitCompleteRequest) (*tenant.TenantBarrierInitResult, error) {
	return nil, tenant.ErrBarrierNotEnabled
}

func (m *mockTenantService) TenantBarrierUnseal(ctx context.Context, tenantID string, key []byte) error {
	if m.tenantBarrierUnsealFn != nil {
		return m.tenantBarrierUnsealFn(ctx, tenantID, key)
	}
	return nil
}

func (m *mockTenantService) TenantBarrierSeal(ctx context.Context, tenantID string) error {
	if m.tenantBarrierSealFn != nil {
		return m.tenantBarrierSealFn(ctx, tenantID)
	}
	return nil
}

func (m *mockTenantService) TenantBarrierStatus(ctx context.Context, tenantID string) (*tenant.TenantBarrierStatus, error) {
	if m.tenantBarrierStatusFn != nil {
		return m.tenantBarrierStatusFn(ctx, tenantID)
	}
	return nil, nil
}
func (m *mockTenantService) IncrementQuotaUsage(_ context.Context, _ string, _ quota.Resource, _ int64) (*tenant.TenantInfo, error) {
	return nil, nil
}
func (m *mockTenantService) DecrementQuotaUsage(_ context.Context, _ string, _ quota.Resource, _ int64) (*tenant.TenantInfo, error) {
	return nil, nil
}
func (m *mockTenantService) GetQuotaUsage(_ context.Context, _ string, _ quota.Resource) (int64, error) {
	return 0, nil
}

// errTenantMockUnset is returned by a holder method whose fn the test did
// not set, so an unexpected call fails loudly rather than answering zero.
var errTenantMockUnset = errors.New("mockTenantService: holder method not configured by this test")

func (m *mockTenantService) TenantBarrierOfficerRegister(ctx context.Context, tenantID string, req *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error) {
	if m.officerRegisterFn != nil {
		return m.officerRegisterFn(ctx, tenantID, req)
	}
	return nil, errTenantMockUnset
}
func (m *mockTenantService) TenantBarrierOfficerList(ctx context.Context, tenantID string) ([]*ceremony.OfficerStatus, error) {
	if m.officerListFn != nil {
		return m.officerListFn(ctx, tenantID)
	}
	return nil, errTenantMockUnset
}
func (m *mockTenantService) TenantBarrierShareClaimBegin(ctx context.Context, tenantID, username, thumbprint string) (*ceremony.ChallengeResponse, error) {
	if m.claimBeginFn != nil {
		return m.claimBeginFn(ctx, tenantID, username, thumbprint)
	}
	return nil, errTenantMockUnset
}
func (m *mockTenantService) TenantBarrierShareClaimComplete(ctx context.Context, tenantID, username, nonceHex string, sig []byte, thumbprint string) (*ceremony.ShareClaimResult, error) {
	if m.claimCompleteFn != nil {
		return m.claimCompleteFn(ctx, tenantID, username, nonceHex, sig, thumbprint)
	}
	return nil, errTenantMockUnset
}
func (m *mockTenantService) TenantBarrierQuorumBegin(ctx context.Context, tenantID string, op seal.QuorumOp, username, factor string) (*ceremony.QuorumChallenge, error) {
	if m.quorumBeginFn != nil {
		return m.quorumBeginFn(ctx, tenantID, op, username, factor)
	}
	return nil, errTenantMockUnset
}
func (m *mockTenantService) TenantBarrierQuorumSubmit(ctx context.Context, tenantID string, sub *seal.HolderSubmission) (*seal.QuorumOutcome, error) {
	if m.quorumSubmitFn != nil {
		return m.quorumSubmitFn(ctx, tenantID, sub)
	}
	return nil, errTenantMockUnset
}
func (m *mockTenantService) TenantBarrierRekeyStart(ctx context.Context, tenantID string, threshold int, policy seal.FactorPolicy) (*seal.QuorumRoundInfo, error) {
	if m.rekeyStartFn != nil {
		return m.rekeyStartFn(ctx, tenantID, threshold, policy)
	}
	return nil, errTenantMockUnset
}
func (m *mockTenantService) TenantBarrierOfficerRevoke(ctx context.Context, tenantID, username string, threshold int) (*seal.QuorumRoundInfo, error) {
	if m.officerRevokeFn != nil {
		return m.officerRevokeFn(ctx, tenantID, username, threshold)
	}
	return nil, errTenantMockUnset
}

// Compile-time interface check.
var _ tenant.TenantServicer = (*mockTenantService)(nil)

// ---------------------------------------------------------------------------
// Mock: service.Registry (for the UpdateTenant isolation-change data probe)
// ---------------------------------------------------------------------------

// mockServiceRegistry is a service.Registry whose KVService result is
// controllable; every other resolver returns (nil, nil). It drives the
// fail-closed isolation-type precondition in handleUpdateTenant.
type mockServiceRegistry struct {
	kvSvc service.KVServicer
	kvErr error

	// mvccSvc and mvccErr drive the unfiltered data probe tenantHasData
	// prefers. The zero value returns (nil, nil) -- a legitimate registry
	// outcome meaning "nothing to hand back for this scope" -- which is
	// exactly the shape that must not be dereferenced.
	mvccSvc service.MVCCKVServicer
	mvccErr error
}

func (m *mockServiceRegistry) KVService(_, _ string) (service.KVServicer, error) {
	return m.kvSvc, m.kvErr
}
func (m *mockServiceRegistry) MVCCService(_, _ string) (service.MVCCKVServicer, error) {
	return m.mvccSvc, m.mvccErr
}
func (m *mockServiceRegistry) WatchService(_, _ string) (service.WatchServicer, error) {
	return nil, nil
}
func (m *mockServiceRegistry) LeaseService(_, _ string) (service.LeaseServicer, error) {
	return nil, nil
}
func (m *mockServiceRegistry) IndexService(_, _ string) (service.IndexServicer, error) {
	return nil, nil
}
func (m *mockServiceRegistry) TimeSeriesService(_, _ string) (service.TimeSeriesServicer, error) {
	return nil, nil
}
func (m *mockServiceRegistry) VectorService(_, _ string) (service.VectorServicer, error) {
	return nil, nil
}
func (m *mockServiceRegistry) TransactionService(_, _ string) (service.TransactionServicer, error) {
	return nil, nil
}
func (m *mockServiceRegistry) BatchService(_, _ string) (service.BatchServicer, error) {
	return nil, nil
}
func (m *mockServiceRegistry) TableService(_, _ string) (service.TableServicer, error) {
	return nil, nil
}
func (m *mockServiceRegistry) SequenceService(_, _ string) (service.SequenceServicer, error) {
	return nil, nil
}
func (m *mockServiceRegistry) PrivilegeService(_, _ string) (service.PrivilegeServicer, error) {
	return nil, nil
}

func (m *mockServiceRegistry) CollectionService(_, _ string) (service.CollectionServicer, error) {
	return nil, nil
}

func (m *mockServiceRegistry) LockService(_, _ string) (service.LockServicer, error) {
	return nil, nil
}

var _ service.Registry = (*mockServiceRegistry)(nil)

// newTenantServerWithRegistry builds a tenant REST server wired with a service
// registry so the isolation-change data probe can be exercised.
func newTenantServerWithRegistry(svc tenant.TenantServicer, reg ServiceRegistry) *Server {
	return NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithTenantService(svc), WithServiceRegistry(reg))
}

// probedTenantSvc returns a REAL tenant service holding tenant "acme" on
// prefix isolation, with its isolation-change precondition wired to the
// service.TenantDataProbe over reg -- the probe the node wires. The
// precondition lives in the tenant service, so these REST tests exercise the
// same check every transport reaches.
func probedTenantSvc(t *testing.T, reg ServiceRegistry) *authtest.Tenants {
	t.Helper()
	svc := authtest.NewTenants(t, "acme")
	w, ok := svc.TenantServicer.(tenant.IsolationChangeWiring)
	if !ok {
		t.Fatal("the tenant service does not accept a data probe")
	}
	w.SetTenantDataProbe(service.NewTenantDataProbe(reg))
	return svc
}

// assertIsolation fails unless acme's effective isolation is want.
func assertIsolation(t *testing.T, svc tenant.TenantServicer, want tenant.IsolationType) {
	t.Helper()
	info, err := svc.GetTenant(context.Background(), "acme")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if got := info.EffectiveIsolationType(); got != want {
		t.Fatalf("acme isolation = %s, want %s", got, want)
	}
}

// isolationChange drives PUT /v1/tenants/acme to volume isolation against a
// real tenant service probing reg, and returns the recorder and the service.
func isolationChange(t *testing.T, reg *mockServiceRegistry) (*httptest.ResponseRecorder, *authtest.Tenants) {
	t.Helper()
	svc := probedTenantSvc(t, reg)
	srv := newTenantServerWithRegistry(svc, reg)
	req := httptest.NewRequest(http.MethodPut, "/v1/tenants/acme", strings.NewReader(`{"isolation_type":"volume"}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)
	return rec, svc
}

// TestHandleUpdateTenant_IsolationChange_FailsClosedOnResolveError proves the
// isolation-type change is REJECTED (503) when the tenant's KV service cannot be
// resolved — the data precondition fails closed rather than silently allowing
// the change on an unverified tenant.
func TestHandleUpdateTenant_IsolationChange_FailsClosedOnResolveError(t *testing.T) {
	reg := &mockServiceRegistry{kvErr: errors.New("leader unavailable")}
	rec, svc := isolationChange(t, reg)
	assertStatus(t, rec, http.StatusServiceUnavailable)
	assertIsolation(t, svc, tenant.IsolationPrefix)
}

// TestHandleUpdateTenant_IsolationChange_FailsClosedOnListError proves the change
// is rejected (503) when the data probe (List) errors.
func TestHandleUpdateTenant_IsolationChange_FailsClosedOnListError(t *testing.T) {
	reg := &mockServiceRegistry{kvSvc: &mockKVService{
		listFn: func(_ context.Context, _ string) ([]string, error) { return nil, errors.New("list timeout") },
	}}
	rec, svc := isolationChange(t, reg)
	assertStatus(t, rec, http.StatusServiceUnavailable)
	assertIsolation(t, svc, tenant.IsolationPrefix)
}

// TestHandleUpdateTenant_IsolationChange_ConflictWhenTenantHasOnlyRelationalData
// is the regression guard for the probe's real purpose. Relational tables live
// under the reserved __tbl:/__idx:/__seq: prefixes, which KVServicer.List
// filters out, so a tenant whose ONLY content is relational tables lists as
// empty. Probing with List alone would let that tenant flip isolation and
// orphan every table it owns; the unfiltered MVCC count is what sees them.
func TestHandleUpdateTenant_IsolationChange_ConflictWhenTenantHasOnlyRelationalData(t *testing.T) {
	reg := &mockServiceRegistry{
		// The KV list is empty -- exactly what a relational-only tenant
		// reports once the internal-key filter runs.
		kvSvc: &mockKVService{
			listFn: func(_ context.Context, _ string) ([]string, error) { return nil, nil },
		},
		mvccSvc: &mockMVCCService{
			rangeFn: func(_ context.Context, _, _ []byte, _ ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
				return nil, 3, 0, nil // three reserved keys: a row, its index entry, a sequence
			},
		},
	}
	rec, svc := isolationChange(t, reg)
	assertStatus(t, rec, http.StatusConflict)
	assertIsolation(t, svc, tenant.IsolationPrefix)
}

// TestHandleUpdateTenant_IsolationChange_FailsClosedOnRangeError proves an
// erroring MVCC probe rejects the change rather than falling through to the
// filtered KV list, which would silently answer a question the probe just
// failed to answer.
func TestHandleUpdateTenant_IsolationChange_FailsClosedOnRangeError(t *testing.T) {
	reg := &mockServiceRegistry{
		kvSvc: &mockKVService{
			listFn: func(_ context.Context, _ string) ([]string, error) { return nil, nil },
		},
		mvccSvc: &mockMVCCService{
			rangeFn: func(_ context.Context, _, _ []byte, _ ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
				return nil, 0, 0, errors.New("range timeout")
			},
		},
	}
	rec, svc := isolationChange(t, reg)
	assertStatus(t, rec, http.StatusServiceUnavailable)
	assertIsolation(t, svc, tenant.IsolationPrefix)
}

// TestHandleUpdateTenant_IsolationChange_NonMVCCShardUsesKVList proves that a
// shard with no MVCC backend answers from the KV list instead. That is not a
// fallback to a weaker probe: relational tables require the MVCC state
// machine, so a shard that cannot serve Range cannot hold relational data and
// the list is exact for it.
func TestHandleUpdateTenant_IsolationChange_NonMVCCShardUsesKVList(t *testing.T) {
	reg := &mockServiceRegistry{
		kvSvc: &mockKVService{
			listFn: func(_ context.Context, _ string) ([]string, error) { return []string{"user-key"}, nil },
		},
		mvccSvc: &mockMVCCService{
			rangeFn: func(_ context.Context, _, _ []byte, _ ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
				return nil, 0, 0, &service.MVCCBackendRequiredError{}
			},
		},
	}
	rec, svc := isolationChange(t, reg)
	assertStatus(t, rec, http.StatusConflict)
	assertIsolation(t, svc, tenant.IsolationPrefix)
}

// TestHandleUpdateTenant_IsolationChange_ConflictWhenTenantHasData proves the
// change is rejected (409) when the tenant still holds data.
func TestHandleUpdateTenant_IsolationChange_ConflictWhenTenantHasData(t *testing.T) {
	reg := &mockServiceRegistry{kvSvc: &mockKVService{
		listFn: func(_ context.Context, _ string) ([]string, error) { return []string{"existing-key"}, nil },
	}}
	rec, svc := isolationChange(t, reg)
	assertStatus(t, rec, http.StatusConflict)
	assertIsolation(t, svc, tenant.IsolationPrefix)
}

// TestHandleUpdateTenant_IsolationChange_AllowedWhenNoData proves the change
// proceeds (200) once the tenant is verified data-free.
func TestHandleUpdateTenant_IsolationChange_AllowedWhenNoData(t *testing.T) {
	reg := &mockServiceRegistry{kvSvc: &mockKVService{
		listFn: func(_ context.Context, _ string) ([]string, error) { return nil, nil },
	}}
	rec, svc := isolationChange(t, reg)
	assertStatus(t, rec, http.StatusOK)
	assertIsolation(t, svc, tenant.IsolationVolume)
}

// A patch naming the tenant's CURRENT isolation type changes nothing, so it
// consults no probe: it succeeds even when the data plane is unreachable.
func TestHandleUpdateTenant_SameIsolationIsANoOp(t *testing.T) {
	reg := &mockServiceRegistry{kvErr: errors.New("leader unavailable")}
	svc := probedTenantSvc(t, reg)
	srv := newTenantServerWithRegistry(svc, reg)
	req := httptest.NewRequest(http.MethodPut, "/v1/tenants/acme", strings.NewReader(`{"isolation_type":"prefix"}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)
	assertStatus(t, rec, http.StatusOK)
}

func TestHandleUpdateTenant_IsolationChangedNoRegistry(t *testing.T) {
	svc := authtest.NewTenants(t, "acme")
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodPut, "/v1/tenants/acme", strings.NewReader(`{"isolation_type":"volume"}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusServiceUnavailable)
	assertIsolation(t, svc, tenant.IsolationPrefix)
}

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

var (
	tenantTime    = time.Date(2026, 3, 15, 8, 0, 0, 0, time.UTC)
	tenantTimeStr = tenantTime.Format(time.RFC3339)
)

func testTenantInfo() *tenant.TenantInfo {
	return &tenant.TenantInfo{
		ID:        "acme",
		Name:      "Acme Corp",
		Quotas:    nil,
		CreatedAt: tenantTime,
		UpdatedAt: tenantTime,
	}
}

func newTenantServer(svc tenant.TenantServicer) *Server {
	var opts []ServerOption
	if svc != nil {
		opts = append(opts, WithTenantService(svc), WithTenantOnboarding(&fakeTenantOnboarding{tenants: svc}))
	}
	return NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", opts...)
}

// ---------------------------------------------------------------------------
// POST /v1/tenants (CreateTenant)
// ---------------------------------------------------------------------------

func TestHandleCreateTenant_Success(t *testing.T) {
	svc := &mockTenantService{
		createTenantFn: func(_ context.Context, id, name string, _ tenant.IsolationType) (*tenant.TenantInfo, error) {
			if id != "acme" || name != "Acme Corp" {
				t.Fatalf("unexpected args: id=%q name=%q", id, name)
			}
			return testTenantInfo(), nil
		},
	}
	srv := newTenantServer(svc)

	body := `{"id":"acme","name":"Acme Corp"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusCreated)
	assertContentType(t, rec, "application/json")

	var resp tenantResponse
	decodeJSON(t, rec, &resp)
	if resp.ID != "acme" {
		t.Fatalf("id = %q, want %q", resp.ID, "acme")
	}
	if resp.Name != "Acme Corp" {
		t.Fatalf("name = %q, want %q", resp.Name, "Acme Corp")
	}
	if resp.CreatedAt != tenantTimeStr {
		t.Fatalf("createdAt = %q, want %q", resp.CreatedAt, tenantTimeStr)
	}
}

// TestHandleCreateTenant_SO proves the so_* fields reach OnboardTenant and the
// SO's credential is answered (go-qrdb#1042); without an SO, none is.
func TestHandleCreateTenant_SO(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		so         *service.TenantAdminCredential
	}{
		{
			name: "with an SO",
			body: `{"id":"acme","name":"Acme Corp","so_username":"so","so_cert_pem":"so-cert","so_chain_pem":"so-chain","so_pin":"so-pin"}`,
			so:   &service.TenantAdminCredential{UserID: 2, Username: "so", CertPEM: []byte("so-cert"), Thumbprint: "tp"},
		},
		{name: "without an SO", body: `{"id":"acme","name":"Acme Corp"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := &mockTenantService{
				createTenantFn: func(context.Context, string, string, tenant.IsolationType) (*tenant.TenantInfo, error) {
					return testTenantInfo(), nil
				},
			}
			onboarding := &fakeTenantOnboarding{tenants: svc, so: tc.so}
			srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
				WithTenantService(svc), WithTenantOnboarding(onboarding))
			rec := httptest.NewRecorder()
			srv.dispatch(rec, httptest.NewRequest(http.MethodPost, "/v1/tenants", strings.NewReader(tc.body)))
			assertStatus(t, rec, http.StatusCreated)

			var resp struct {
				SO *tenantAdminResponse `json:"so"`
			}
			decodeJSON(t, rec, &resp)
			if tc.so == nil {
				if resp.SO != nil {
					t.Fatalf("SO credential = %+v, want none", resp.SO)
				}
				return
			}
			if resp.SO == nil || resp.SO.UserID != 2 || resp.SO.Username != "so" || resp.SO.CertPEM != "so-cert" || resp.SO.Thumbprint != "tp" {
				t.Errorf("SO credential = %+v, want so's", resp.SO)
			}
			got := onboarding.gotReq
			if got.SOUsername != "so" || string(got.SOCertPEM) != "so-cert" || string(got.SOChainPEM) != "so-chain" || string(got.SOPIN) != "so-pin" {
				t.Errorf("OnboardTenant request = %+v, SO fields not forwarded", got)
			}
		})
	}
}

// TestHandleCreateTenant_OnboardingFollowsTheRequestContext: the longer bound
// does not detach onboarding from its request; a caller that has gone away
// still cancels it.
func TestHandleCreateTenant_OnboardingFollowsTheRequestContext(t *testing.T) {
	var onboardErr error
	svc := &mockTenantService{
		createTenantFn: func(ctx context.Context, _, _ string, _ tenant.IsolationType) (*tenant.TenantInfo, error) {
			onboardErr = ctx.Err()
			return nil, ctx.Err()
		},
	}
	srv := newTenantServer(svc)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tenants", strings.NewReader(`{"id":"acme","name":"Acme Corp"}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	if !errors.Is(onboardErr, context.Canceled) {
		t.Fatalf("OnboardTenant context err = %v, want %v", onboardErr, context.Canceled)
	}
	if rec.Code == http.StatusCreated {
		t.Fatalf("status = %d for a canceled request, want an error", rec.Code)
	}
}

func TestHandleCreateTenant_InvalidBody(t *testing.T) {
	srv := newTenantServer(&mockTenantService{})

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants", strings.NewReader("not-json"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleCreateTenant_Conflict(t *testing.T) {
	svc := &mockTenantService{
		createTenantFn: func(_ context.Context, _, _ string, _ tenant.IsolationType) (*tenant.TenantInfo, error) {
			return nil, tenant.ErrTenantAlreadyExists
		},
	}
	srv := newTenantServer(svc)

	body := `{"id":"acme","name":"Acme Corp"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusConflict)
}

func TestHandleCreateTenant_ServiceNil(t *testing.T) {
	// POST /v1/tenants is registered unconditionally so the router always
	// returns 501 Not Implemented (route exists, service not configured)
	// rather than 404 Not Found (route missing). This satisfies the
	// non-404 regression assertion for the tenant route registration test.
	srv := newTenantServer(nil)

	body := `{"id":"acme","name":"Acme Corp"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleCreateTenant_EmptyID(t *testing.T) {
	svc := &mockTenantService{
		createTenantFn: func(_ context.Context, _, _ string, _ tenant.IsolationType) (*tenant.TenantInfo, error) {
			return nil, tenant.ErrEmptyTenantID
		},
	}
	srv := newTenantServer(svc)

	body := `{"id":"","name":"Acme Corp"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleCreateTenant_EmptyName(t *testing.T) {
	svc := &mockTenantService{
		createTenantFn: func(_ context.Context, _, _ string, _ tenant.IsolationType) (*tenant.TenantInfo, error) {
			return nil, tenant.ErrEmptyTenantName
		},
	}
	srv := newTenantServer(svc)

	body := `{"id":"acme","name":""}`
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleCreateTenant_StoreError(t *testing.T) {
	svc := &mockTenantService{
		createTenantFn: func(_ context.Context, _, _ string, _ tenant.IsolationType) (*tenant.TenantInfo, error) {
			return nil, &tenant.StoreError{Op: "put", Err: errSentinel}
		},
	}
	srv := newTenantServer(svc)

	body := `{"id":"acme","name":"Acme Corp"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusInternalServerError)
}

// TestHandleCreateTenant_LeavesDeadlineToOnboardingService pins that the
// handler does not cut onboarding short with a deadline of its own: the
// onboarding service bounds it, the same on every transport.
func TestHandleCreateTenant_LeavesDeadlineToOnboardingService(t *testing.T) {
	var sawDeadline bool
	svc := &mockTenantService{
		createTenantFn: func(ctx context.Context, _, _ string, _ tenant.IsolationType) (*tenant.TenantInfo, error) {
			_, sawDeadline = ctx.Deadline()
			return testTenantInfo(), nil
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants", strings.NewReader(`{"id":"acme","name":"Acme Corp"}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusCreated)
	if sawDeadline {
		t.Fatal("onboarding ran under a handler deadline, want the request's own context")
	}
}

// deadlineRecorder is a ResponseRecorder whose write deadline
// http.ResponseController can move; it records where it was moved to.
type deadlineRecorder struct {
	*httptest.ResponseRecorder
	deadline time.Time
}

func (d *deadlineRecorder) SetWriteDeadline(deadline time.Time) error {
	d.deadline = deadline
	return nil
}

// TestHandleCreateTenant_WriteDeadlineCoversOnboarding: the handler moves its
// write deadline past the server's WriteTimeout to cover the onboarding
// service's own deadline, counted from the request's arrival, so an HTTP/2
// stream is not reset before the service answers.
func TestHandleCreateTenant_WriteDeadlineCoversOnboarding(t *testing.T) {
	if tenantCreateWriteBound <= service.DefaultTenantOnboardingTimeout || tenantCreateWriteBound <= serverWriteTimeout {
		t.Fatalf("tenantCreateWriteBound %v does not cover the onboarding deadline %v past the WriteTimeout %v",
			tenantCreateWriteBound, service.DefaultTenantOnboardingTimeout, serverWriteTimeout)
	}
	svc := &mockTenantService{
		createTenantFn: func(_ context.Context, _, _ string, _ tenant.IsolationType) (*tenant.TenantInfo, error) {
			return testTenantInfo(), nil
		},
	}
	srv := newTenantServer(svc)
	arrival := time.Now().Add(-time.Second)
	h := requestStartMiddleware(func() time.Time { return arrival }, http.HandlerFunc(srv.dispatch))

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants", strings.NewReader(`{"id":"acme","name":"Acme Corp"}`))
	rec := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	h.ServeHTTP(rec, req)

	assertStatus(t, rec.ResponseRecorder, http.StatusCreated)
	if want := arrival.Add(tenantCreateWriteBound); !rec.deadline.Equal(want) {
		t.Fatalf("write deadline = %v past arrival, want %v", rec.deadline.Sub(arrival), tenantCreateWriteBound)
	}
}

// ---------------------------------------------------------------------------
// GET /v1/tenants/list (ListTenants)
// ---------------------------------------------------------------------------

func TestHandleListTenants_Success(t *testing.T) {
	svc := &mockTenantService{
		listTenantsFn: func(_ context.Context) ([]tenant.TenantInfo, error) {
			return []tenant.TenantInfo{*testTenantInfo()}, nil
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodGet, "/v1/tenants/list", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)

	var resp listTenantsResponse
	decodeJSON(t, rec, &resp)
	if resp.Total != 1 {
		t.Fatalf("total = %d, want 1", resp.Total)
	}
	if len(resp.Tenants) != 1 {
		t.Fatalf("tenants len = %d, want 1", len(resp.Tenants))
	}
	if resp.Tenants[0].ID != "acme" {
		t.Fatalf("tenant id = %q, want %q", resp.Tenants[0].ID, "acme")
	}
}

func TestHandleListTenants_StatusFilter(t *testing.T) {
	svc := &mockTenantService{
		listTenantsFn: func(_ context.Context) ([]tenant.TenantInfo, error) {
			return []tenant.TenantInfo{
				{ID: "t-active", Status: tenant.StatusActive},
				{ID: "t-suspended", Status: tenant.StatusSuspended},
			}, nil
		},
	}
	srv := newTenantServer(svc)

	rec := httptest.NewRecorder()
	srv.dispatch(rec, httptest.NewRequest(http.MethodGet, "/v1/tenants/list?status=suspended", nil))
	assertStatus(t, rec, http.StatusOK)
	var resp listTenantsResponse
	decodeJSON(t, rec, &resp)
	if resp.Total != 1 || len(resp.Tenants) != 1 || resp.Tenants[0].ID != "t-suspended" {
		t.Fatalf("resp = total %d %v, want only t-suspended", resp.Total, resp.Tenants)
	}

	rec = httptest.NewRecorder()
	srv.dispatch(rec, httptest.NewRequest(http.MethodGet, "/v1/tenants/list?status=deleted", nil))
	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleListTenants_Empty(t *testing.T) {
	svc := &mockTenantService{
		listTenantsFn: func(_ context.Context) ([]tenant.TenantInfo, error) {
			return nil, nil
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodGet, "/v1/tenants/list", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)

	var resp listTenantsResponse
	decodeJSON(t, rec, &resp)
	if resp.Total != 0 {
		t.Fatalf("total = %d, want 0", resp.Total)
	}
}

func TestHandleListTenants_StoreError(t *testing.T) {
	svc := &mockTenantService{
		listTenantsFn: func(_ context.Context) ([]tenant.TenantInfo, error) {
			return nil, &tenant.StoreError{Op: "list", Err: errSentinel}
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodGet, "/v1/tenants/list", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusInternalServerError)
}

func TestHandleListTenants_ServiceNil(t *testing.T) {
	srv := newTenantServer(nil)

	// When tenantSvc is nil, the fixed routes are not registered.
	// The path /v1/tenants/list still matches the /v1/tenants/ prefix in
	// dispatch, routing to handleTenantByID which returns 501.
	req := httptest.NewRequest(http.MethodGet, "/v1/tenants/list", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

// ---------------------------------------------------------------------------
// GET /v1/tenants/{id} (GetTenant)
// ---------------------------------------------------------------------------

func TestHandleGetTenant_Success(t *testing.T) {
	svc := &mockTenantService{
		getTenantFn: func(_ context.Context, id string) (*tenant.TenantInfo, error) {
			if id != "acme" {
				t.Fatalf("unexpected id: %q", id)
			}
			return testTenantInfo(), nil
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodGet, "/v1/tenants/acme", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)

	var resp tenantResponse
	decodeJSON(t, rec, &resp)
	if resp.ID != "acme" {
		t.Fatalf("id = %q, want %q", resp.ID, "acme")
	}
	if resp.Name != "Acme Corp" {
		t.Fatalf("name = %q, want %q", resp.Name, "Acme Corp")
	}
}

func TestHandleGetTenant_NotFound(t *testing.T) {
	svc := &mockTenantService{
		getTenantFn: func(_ context.Context, _ string) (*tenant.TenantInfo, error) {
			return nil, tenant.ErrTenantNotFound
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodGet, "/v1/tenants/missing", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleGetTenant_ServiceNil(t *testing.T) {
	srv := newTenantServer(nil)

	req := httptest.NewRequest(http.MethodGet, "/v1/tenants/acme", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleGetTenant_StoreError(t *testing.T) {
	svc := &mockTenantService{
		getTenantFn: func(_ context.Context, _ string) (*tenant.TenantInfo, error) {
			return nil, &tenant.StoreError{Op: "get", Err: errSentinel}
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodGet, "/v1/tenants/acme", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusInternalServerError)
}

// ---------------------------------------------------------------------------
// DELETE /v1/tenants/{id} (DeleteTenant)
// ---------------------------------------------------------------------------

func TestHandleDeleteTenant_Success(t *testing.T) {
	svc := &mockTenantService{
		deleteTenantFn: func(_ context.Context, id string) error {
			if id != "acme" {
				t.Fatalf("unexpected id: %q", id)
			}
			return nil
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodDelete, "/v1/tenants/acme", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNoContent)
}

func TestHandleDeleteTenant_NotFound(t *testing.T) {
	svc := &mockTenantService{
		deleteTenantFn: func(_ context.Context, _ string) error {
			return tenant.ErrTenantNotFound
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodDelete, "/v1/tenants/missing", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleDeleteTenant_ServiceNil(t *testing.T) {
	srv := newTenantServer(nil)

	req := httptest.NewRequest(http.MethodDelete, "/v1/tenants/acme", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleDeleteTenant_BarrierError(t *testing.T) {
	svc := &mockTenantService{
		deleteTenantFn: func(_ context.Context, id string) error {
			return &tenant.BarrierError{TenantID: id, Op: "unregister", Err: errSentinel}
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodDelete, "/v1/tenants/acme", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusInternalServerError)
}

// ---------------------------------------------------------------------------
// POST /v1/tenants/{id}/quotas (SetTenantQuotas)
// ---------------------------------------------------------------------------

func TestHandleSetTenantQuotas_Success(t *testing.T) {
	svc := &mockTenantService{
		updateQuotasFn: func(_ context.Context, tenantID string, q *quota.Quotas) (*tenant.TenantInfo, error) {
			if tenantID != "acme" {
				t.Fatalf("unexpected tenantID: %q", tenantID)
			}
			if *q.MaxKeys != 1000 {
				t.Fatalf("MaxKeys = %d, want 1000", *q.MaxKeys)
			}
			if *q.MaxSQLiteDatabases != 3 {
				t.Fatalf("MaxSQLiteDatabases = %d, want 3", *q.MaxSQLiteDatabases)
			}
			info := testTenantInfo()
			info.Quotas = q
			return info, nil
		},
	}
	srv := newTenantServer(svc)

	body := `{"max_keys":1000,"max_sqlite_databases":3}`
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/quotas", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)

	var resp tenantResponse
	decodeJSON(t, rec, &resp)
	if resp.Quotas == nil {
		t.Fatal("quotas should not be nil")
	}
	if *resp.Quotas.MaxKeys != 1000 {
		t.Fatalf("MaxKeys = %d, want 1000", *resp.Quotas.MaxKeys)
	}
}

// TestHandleSetTenantQuotas_AbsentZeroUnlimited: 0 and -1 reach the service
// as given, and a limit the body leaves out, or sets to null, is absent there
// and in the response.
func TestHandleSetTenantQuotas_AbsentZeroUnlimited(t *testing.T) {
	var got *quota.Quotas
	srv := newTenantServer(&mockTenantService{
		updateQuotasFn: func(_ context.Context, _ string, q *quota.Quotas) (*tenant.TenantInfo, error) {
			got = q
			info := testTenantInfo()
			info.Quotas = q
			return info, nil
		},
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/quotas",
		strings.NewReader(`{"max_databases":0,"max_keys":-1,"max_users":null}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)
	assertStatus(t, rec, http.StatusOK)

	want := &quota.Quotas{MaxDatabases: new(int64(0)), MaxKeys: new(int64(-1))}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("service saw %+v, want only max_databases 0 and max_keys -1", got)
	}
	var resp tenantResponse
	decodeJSON(t, rec, &resp)
	if q := resp.Quotas; q == nil || q.MaxDatabases == nil || *q.MaxDatabases != 0 || q.MaxUsers != nil {
		t.Fatalf("response quotas = %+v, want max_databases 0 and no max_users", q)
	}
}

// entitlementsRecorder captures the entitlements the PATCH handler forwards.
type entitlementsRecorder struct {
	*mockTenantService
	gotID string
	got   *quota.Entitlements
}

func (r *entitlementsRecorder) UpdateEntitlements(_ context.Context, tenantID string, e *quota.Entitlements) (*tenant.TenantInfo, error) {
	r.gotID = tenantID
	r.got = e
	info := testTenantInfo()
	info.Entitlements = e
	return info, nil
}

func TestHandleSetTenantEntitlements_SQLiteVFS(t *testing.T) {
	svc := &entitlementsRecorder{mockTenantService: &mockTenantService{}}
	srv := newTenantServer(svc)

	body := `{"allow_dedicated_wal":true,"allow_sqlite_vfs":true}`
	req := httptest.NewRequest(http.MethodPatch, "/v1/tenants/acme/entitlements", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	if svc.gotID != "acme" {
		t.Fatalf("tenantID = %q, want acme", svc.gotID)
	}
	if svc.got == nil {
		t.Fatal("UpdateEntitlements was not called")
	}
	if !svc.got.AllowSQLiteVFS {
		t.Fatal("AllowSQLiteVFS = false, want true")
	}
	if !svc.got.AllowDedicatedWAL {
		t.Fatal("AllowDedicatedWAL = false, want true")
	}
}

func TestHandleSetTenantEntitlements_SQLiteVFSDefaultsFalse(t *testing.T) {
	svc := &entitlementsRecorder{mockTenantService: &mockTenantService{}}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodPatch, "/v1/tenants/acme/entitlements", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	if svc.got == nil {
		t.Fatal("UpdateEntitlements was not called")
	}
	if svc.got.AllowSQLiteVFS {
		t.Fatal("AllowSQLiteVFS = true for an omitted field, want false")
	}
}

func TestHandleSetTenantQuotas_NotFound(t *testing.T) {
	svc := &mockTenantService{
		updateQuotasFn: func(_ context.Context, _ string, _ *quota.Quotas) (*tenant.TenantInfo, error) {
			return nil, tenant.ErrTenantNotFound
		},
	}
	srv := newTenantServer(svc)

	body := `{"max_keys":1000}`
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/missing/quotas", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleSetTenantQuotas_InvalidBody(t *testing.T) {
	srv := newTenantServer(&mockTenantService{})

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/quotas", strings.NewReader("not-json"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleSetTenantQuotas_ServiceNil(t *testing.T) {
	srv := newTenantServer(nil)

	body := `{"max_keys":1000}`
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/quotas", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleSetTenantQuotas_StoreError(t *testing.T) {
	svc := &mockTenantService{
		updateQuotasFn: func(_ context.Context, _ string, _ *quota.Quotas) (*tenant.TenantInfo, error) {
			return nil, &tenant.StoreError{Op: "put", Err: errSentinel}
		},
	}
	srv := newTenantServer(svc)

	body := `{"max_keys":1000}`
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/quotas", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusInternalServerError)
}

// ---------------------------------------------------------------------------
// Method-not-allowed dispatch cases
// ---------------------------------------------------------------------------

func TestHandleTenantByID_MethodNotAllowed(t *testing.T) {
	svc := &mockTenantService{}
	srv := newTenantServer(svc)

	// PATCH is not a registered method for /v1/tenants/{id}
	req := httptest.NewRequest(http.MethodPatch, "/v1/tenants/acme", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusMethodNotAllowed)
}

func TestHandleTenantByID_MissingID(t *testing.T) {
	svc := &mockTenantService{}
	srv := newTenantServer(svc)

	// Path ends at /v1/tenants/ with empty trailing segment
	req := httptest.NewRequest(http.MethodGet, "/v1/tenants/", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

// ---------------------------------------------------------------------------
// mapHTTPError coverage
// ---------------------------------------------------------------------------

func TestMapTenantError_AllCodes(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"empty id", tenant.ErrEmptyTenantID, http.StatusBadRequest},
		{"empty name", tenant.ErrEmptyTenantName, http.StatusBadRequest},
		{"empty share", tenant.ErrEmptyShare, http.StatusBadRequest},
		{"system tenant prefix", tenant.ErrSystemTenantMustBePrefix, http.StatusBadRequest},
		{"invalid strategy", &tenant.InvalidStrategyError{Strategy: "bogus"}, http.StatusBadRequest},
		{"tenant scope denied", &tenant.TenantScopeError{CallerTenantID: "a", TargetTenantID: "b", Op: "seal"}, http.StatusForbidden},
		{"nil quotas", tenant.ErrNilQuotas, http.StatusBadRequest},
		{"barrier isolation unavailable", tenant.ErrBarrierIsolationUnavailable, http.StatusUnprocessableEntity},
		{"barrier not enabled", tenant.ErrBarrierNotEnabled, http.StatusUnprocessableEntity},
		{"no volume pool for a barrier", seal.ErrPoolNotConfigured, http.StatusUnprocessableEntity},
		// The chain create returns: registerDedicatedBarrier wraps the
		// registry's error in *tenant.BarrierError, which has its own
		// Internal row, and bootstrap wraps that in turn.
		{"no volume pool for a barrier, wrapped by create", &bootstrap.TenantRecordCreationError{Cause: &tenant.BarrierError{TenantID: "t", Op: "register", Err: seal.ErrPoolNotConfigured}}, http.StatusUnprocessableEntity},
		// An isolation change to barrier whose selected pool will not resolve
		// (a locked volume) answers that pool's error, as UpdateTenant wraps it.
		{"barrier pool unavailable on update", fmt.Errorf("tenant: barrier pool for t: %w", &volume.PoolUnavailableError{Pool: "a", NodeID: "n1"}), http.StatusServiceUnavailable},
		// The same pool's failure with a cause, as the registry renders it
		// for a caller (the message names only pool and node): still the 503.
		{"barrier pool unavailable on update, cause redacted", fmt.Errorf("tenant: barrier pool for t: %w", &seal.PlacementPoolUnavailableError{Pool: "a", NodeID: "n1", Err: &volume.PoolUnavailableError{Pool: "a", NodeID: "n1", Err: errSentinel}}), http.StatusServiceUnavailable},
		// A node configured with no storage.volume_pools refuses the change
		// for a tenant the catalog already placed as for one it has not; one
		// that skipped the tenant's pool at boot answers that pool's 503
		// (the row above), as a retried create does.
		{"no volume pool on update, tenant already placed", fmt.Errorf("tenant: barrier pool for t: %w", seal.ErrPoolNotConfigured), http.StatusUnprocessableEntity},
		// The selected local pool has no catalog record: the node's
		// configuration refusing, as the registry wraps it, not the 404 of an
		// unknown pool name.
		// No pool on the node resolves (every volume locked): the refusal
		// keeps each pool's 503 cause, and is still the configuration's 422.
		{"no volume pool resolves on update, cause kept", fmt.Errorf("tenant: barrier pool for t: %w", &seal.PoolsUnresolvedError{Pools: []string{"a"}, Err: fmt.Errorf("pool %q: %w", "a", &volume.PoolUnavailableError{Pool: "a", NodeID: "n1"})}), http.StatusUnprocessableEntity},
		// A pool's cause that is itself a seal error (a sealed or failed
		// unseal) must not outrank the refusal it explains.
		{"no volume pool resolves on update, sealed cause kept", fmt.Errorf("tenant: barrier pool for t: %w", &seal.PoolsUnresolvedError{Pools: []string{"a", "b"}, Err: errors.Join(&volume.PoolUnavailableError{Pool: "a", Err: seal.ErrSealed}, &volume.PoolUnavailableError{Pool: "b", Err: seal.ErrUnsealFailed})}), http.StatusUnprocessableEntity},
		{"barrier pool not in the catalog on update", fmt.Errorf("tenant: barrier pool for t: %w", fmt.Errorf("%w: pool %q is open on this node but has no catalog record (%v)", seal.ErrPoolNotConfigured, "a", &volume.PoolNotFoundError{Pool: "a"})), http.StatusUnprocessableEntity},
		{"already exists", tenant.ErrTenantAlreadyExists, http.StatusConflict},
		{"not found", tenant.ErrTenantNotFound, http.StatusNotFound},
		{"invalid id", &tenant.InvalidTenantIDError{TenantID: "x", Reason: "bad"}, http.StatusBadRequest},
		{"id is not a trust domain", &tenant.TenantTrustDomainError{TenantID: "Acme", Err: errSentinel}, http.StatusBadRequest},
		{"id is the cluster trust domain", &tenant.TenantTrustDomainError{TenantID: "qrdb.cluster", Err: tenant.ErrTenantIDIsClusterTrustDomain}, http.StatusBadRequest},
		{"store error", &tenant.StoreError{Op: "op", Err: errSentinel}, http.StatusInternalServerError},
		{"barrier error", &tenant.BarrierError{TenantID: "t", Op: "init", Err: errSentinel}, http.StatusInternalServerError},
		{"unknown", errSentinel, http.StatusInternalServerError},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := mapHTTPError(tc.err)
			if got != tc.want {
				t.Fatalf("mapHTTPError(%v) = %d, want %d", tc.err, got, tc.want)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// PUT /v1/tenants/{id} (UpdateTenant)
// ---------------------------------------------------------------------------

func TestHandleUpdateTenant_Success(t *testing.T) {
	svc := &mockTenantService{
		getTenantFn: func(_ context.Context, id string) (*tenant.TenantInfo, error) {
			return &tenant.TenantInfo{
				ID:            id,
				Name:          "Old Name",
				IsolationType: tenant.IsolationBarrier,
				CreatedAt:     tenantTime,
				UpdatedAt:     tenantTime,
			}, nil
		},
		updateTenantFn: func(_ context.Context, id string, patch tenant.TenantPatch) (*tenant.TenantInfo, error) {
			return &tenant.TenantInfo{
				ID:            id,
				Name:          patch.Name,
				IsolationType: tenant.IsolationBarrier,
				CreatedAt:     tenantTime,
				UpdatedAt:     tenantTime,
			}, nil
		},
	}
	srv := newTenantServer(svc)

	body := `{"name":"New Name"}`
	req := httptest.NewRequest(http.MethodPut, "/v1/tenants/acme", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)

	var resp tenantResponse
	decodeJSON(t, rec, &resp)
	if resp.Name != "New Name" {
		t.Fatalf("name = %q, want %q", resp.Name, "New Name")
	}
}

func TestHandleUpdateTenant_NotFound(t *testing.T) {
	svc := &mockTenantService{
		updateTenantFn: func(_ context.Context, _ string, _ tenant.TenantPatch) (*tenant.TenantInfo, error) {
			return nil, tenant.ErrTenantNotFound
		},
	}
	srv := newTenantServer(svc)

	body := `{"name":"X"}`
	req := httptest.NewRequest(http.MethodPut, "/v1/tenants/ghost", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleUpdateTenant_InvalidBody(t *testing.T) {
	svc := &mockTenantService{}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodPut, "/v1/tenants/acme", strings.NewReader("not-json"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleUpdateTenant_ServiceNil(t *testing.T) {
	srv := newTenantServer(nil)

	body := `{"name":"X"}`
	req := httptest.NewRequest(http.MethodPut, "/v1/tenants/acme", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestMapTenantError_HasData(t *testing.T) {
	got := mapHTTPError(tenant.ErrTenantHasData)
	if got != http.StatusConflict {
		t.Fatalf("mapHTTPError(ErrTenantHasData) = %d, want %d", got, http.StatusConflict)
	}
}

func TestMapTenantError_EmptyPassphrase(t *testing.T) {
	if got := mapHTTPError(tenant.ErrEmptyPassphrase); got != http.StatusBadRequest {
		t.Fatalf("got %d, want %d", got, http.StatusBadRequest)
	}
}

func TestTenantToResponse_Nil(t *testing.T) {
	if tenantToResponse(nil) != nil {
		t.Error("tenantToResponse(nil) should return nil")
	}
}

// ---------------------------------------------------------------------------
// CreateTenant with explicit IsolationType
// ---------------------------------------------------------------------------

func TestHandleCreateTenant_WithIsolationType(t *testing.T) {
	svc := &mockTenantService{
		createTenantFn: func(_ context.Context, id, name string, iso tenant.IsolationType) (*tenant.TenantInfo, error) {
			return &tenant.TenantInfo{
				ID:            id,
				Name:          name,
				IsolationType: iso,
				CreatedAt:     tenantTime,
				UpdatedAt:     tenantTime,
			}, nil
		},
	}
	srv := newTenantServer(svc)

	body := `{"id":"beta","name":"Beta","isolation_type":"prefix"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusCreated)

	var resp tenantResponse
	decodeJSON(t, rec, &resp)
	if resp.IsolationType != tenant.IsolationPrefix {
		t.Fatalf("isolation_type = %q, want %q", resp.IsolationType, tenant.IsolationPrefix)
	}
}

func TestHandleCreateTenant_DefaultIsolationType(t *testing.T) {
	svc := &mockTenantService{
		createTenantFn: func(_ context.Context, id, name string, iso tenant.IsolationType) (*tenant.TenantInfo, error) {
			return &tenant.TenantInfo{
				ID:            id,
				Name:          name,
				IsolationType: iso,
				CreatedAt:     tenantTime,
				UpdatedAt:     tenantTime,
			}, nil
		},
	}
	srv := newTenantServer(svc)

	// No isolation_type field; should default to "barrier".
	body := `{"id":"acme","name":"Acme"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusCreated)
}

// ---------------------------------------------------------------------------
// POST /v1/tenants/{id}/barrier/init (TenantBarrierInit)
// ---------------------------------------------------------------------------

func TestHandleTenantBarrierInit_Success(t *testing.T) {
	var sawTenant, sawPassphrase string
	var sawThreshold, sawShares int
	svc := &mockTenantService{
		tenantBarrierInitFn: func(_ context.Context, tenantID string, passphrase []byte, threshold, shares int) error {
			sawTenant = tenantID
			sawPassphrase = string(passphrase)
			sawThreshold = threshold
			sawShares = shares
			return nil
		},
	}
	srv := newTenantServer(svc)

	body := `{"passphrase":"c3VwZXItc2VjcmV0","threshold":3,"shares":5}` // passphrase is []byte: base64 on the wire
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/init/complete", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNoContent)
	if sawTenant != "acme" {
		t.Fatalf("tenantID = %q, want %q", sawTenant, "acme")
	}
	if sawThreshold != 3 {
		t.Fatalf("threshold = %d, want 3", sawThreshold)
	}
	if sawShares != 5 {
		t.Fatalf("shares = %d, want 5", sawShares)
	}
	if sawPassphrase != "super-secret" {
		t.Fatalf("passphrase = %q, want %q", sawPassphrase, "super-secret")
	}
}

// TestHandleTenantBarrierInit_LeavesDeadlineToCaller pins that the handler
// does not cut initialization short with a deadline of its own. Init is a
// sequence of Raft proposals (holder registration, barrier initialization,
// share distribution), bounded on every other transport by the caller's own
// deadline; REST alone ending it at 5s failed a CLI init the other four
// transports completed under the same 10s client timeout.
func TestHandleTenantBarrierInit_BoundedBelowTheWriteTimeout(t *testing.T) {
	var deadline time.Time
	var sawDeadline bool
	svc := &mockTenantService{
		tenantBarrierInitFn: func(ctx context.Context, _ string, _ []byte, _, _ int) error {
			deadline, sawDeadline = ctx.Deadline()
			return nil
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/init/complete", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	start := time.Now()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNoContent)
	if !sawDeadline {
		t.Fatal("barrier init ran without a bound, want one below the WriteTimeout")
	}
	if tenantBarrierInitBound >= serverWriteTimeout {
		t.Fatalf("tenantBarrierInitBound %v is not below serverWriteTimeout %v", tenantBarrierInitBound, serverWriteTimeout)
	}
	if deadline.After(start.Add(tenantBarrierInitBound).Add(time.Second)) {
		t.Fatalf("service deadline %v is past the handler's bound %v", deadline.Sub(start), tenantBarrierInitBound)
	}
}

// TestHandleTenantBarrierInit_KeepsCallerDeadline pins the other half: a
// caller's deadline, however long, reaches the service unshortened.
func TestHandleTenantBarrierInit_KeepsCallerDeadline(t *testing.T) {
	want := time.Now().Add(tenantBarrierInitBound / 2)
	var got time.Time
	svc := &mockTenantService{
		tenantBarrierInitFn: func(ctx context.Context, _ string, _ []byte, _, _ int) error {
			got, _ = ctx.Deadline()
			return nil
		},
	}
	srv := newTenantServer(svc)

	ctx, cancel := context.WithDeadline(context.Background(), want)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tenants/acme/barrier/init/complete", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNoContent)
	if !got.Equal(want) {
		t.Fatalf("service deadline = %v, want the caller's earlier %v", got, want)
	}
}

// TestHandleTenantBarrierInit_BoundCountsFromArrival: the init's bound
// counts from the request's arrival, where WriteTimeout starts, not from the
// handler's start: a request that spent 6s in authentication (lookupUser
// settling leadership) keeps only the rest of the bound, so a stalled admin
// completion answers admin_pending before HTTP/2 resets the stream.
func TestHandleTenantBarrierInit_BoundCountsFromArrival(t *testing.T) {
	var deadline time.Time
	svc := &mockTenantService{
		tenantBarrierInitFn: func(ctx context.Context, _ string, _ []byte, _, _ int) error {
			deadline, _ = ctx.Deadline()
			return nil
		},
	}
	arrival := time.Now().Add(-6 * time.Second)
	srv := newTenantServer(svc)
	h := requestStartMiddleware(func() time.Time { return arrival }, http.HandlerFunc(srv.dispatch))

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/init/complete", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	assertStatus(t, rec, http.StatusNoContent)
	if want := arrival.Add(tenantBarrierInitBound); !deadline.Equal(want) {
		t.Fatalf("service deadline = %v after arrival, want %v", deadline.Sub(arrival), tenantBarrierInitBound)
	}
}

// TestServerHandler_StampsArrivalBeforeTheHandler: the server's own chain
// records the arrival, so the bound above applies to served requests and
// not only to a test that installs the middleware itself.
func TestServerHandler_StampsArrivalBeforeTheHandler(t *testing.T) {
	var stamped bool
	svc := &mockTenantService{
		tenantBarrierInitFn: func(ctx context.Context, _ string, _ []byte, _, _ int) error {
			_, stamped = ctx.Value(requestStartKey{}).(time.Time)
			return nil
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/init/complete", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	srv.server.Handler.ServeHTTP(rec, req)

	assertStatus(t, rec, http.StatusNoContent)
	if !stamped {
		t.Fatal("the server's handler chain did not record the request's arrival")
	}
}

// TestHandleTenantBarrierInit_RaftTimeoutIsUnavailable proves a raft round
// that times out under the init answers a typed, retryable 503 -- never a
// stream reset or a 500.
func TestHandleTenantBarrierInit_RaftTimeoutIsUnavailable(t *testing.T) {
	svc := &mockTenantService{
		tenantBarrierInitFn: func(_ context.Context, tenantID string, _ []byte, _, _ int) error {
			return &tenant.BarrierError{TenantID: tenantID, Op: "initialize", Err: fmt.Errorf("service: read failed: %w", quicraft.ErrTimeout)}
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/init/complete", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusServiceUnavailable)
}

// TestHandleTenantBarrierInit_BoundExpiryIsUnavailable proves the server's
// own bound running out before the init commits answers the retryable 503 a
// raft timeout answers, not a 504, while the caller's context is live; a
// caller whose own deadline ran out keeps the 504.
func TestHandleTenantBarrierInit_BoundExpiryIsUnavailable(t *testing.T) {
	svc := &mockTenantService{
		tenantBarrierInitFn: func(ctx context.Context, _ string, _ []byte, _, _ int) error {
			<-ctx.Done()
			return ctx.Err()
		},
	}
	srv := newTenantServer(svc)

	t.Run("server bound", func(t *testing.T) {
		arrival := time.Now().Add(-tenantBarrierInitBound + 50*time.Millisecond)
		h := requestStartMiddleware(func() time.Time { return arrival }, http.HandlerFunc(srv.dispatch))
		req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/init/complete", strings.NewReader(`{}`))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		assertStatus(t, rec, http.StatusServiceUnavailable)
	})
	t.Run("caller deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/init/complete", strings.NewReader(`{}`)).WithContext(ctx)
		rec := httptest.NewRecorder()
		srv.dispatch(rec, req)
		assertStatus(t, rec, http.StatusGatewayTimeout)
	})
}

func TestHandleTenantBarrierInit_EmptyBodyDefaults(t *testing.T) {
	var sawThreshold, sawShares int
	svc := &mockTenantService{
		tenantBarrierInitFn: func(_ context.Context, _ string, _ []byte, threshold, shares int) error {
			sawThreshold = threshold
			sawShares = shares
			return nil
		},
	}
	srv := newTenantServer(svc)

	// Empty body — both threshold/shares must default to zero.
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/init/complete", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNoContent)
	if sawThreshold != 0 || sawShares != 0 {
		t.Fatalf("defaults = (%d,%d), want (0,0)", sawThreshold, sawShares)
	}
}

func TestHandleTenantBarrierInit_InvalidBody(t *testing.T) {
	srv := newTenantServer(&mockTenantService{})

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/init/complete", strings.NewReader("not-json"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleTenantBarrierInit_NotFound(t *testing.T) {
	svc := &mockTenantService{
		tenantBarrierInitFn: func(_ context.Context, _ string, _ []byte, _, _ int) error {
			return tenant.ErrTenantNotFound
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/ghost/barrier/init/complete", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleTenantBarrierInit_EmptyID(t *testing.T) {
	svc := &mockTenantService{
		tenantBarrierInitFn: func(_ context.Context, _ string, _ []byte, _, _ int) error {
			return tenant.ErrEmptyTenantID
		},
	}
	srv := newTenantServer(svc)

	// "/v1/tenants//barrier/init/complete" → CutSuffix yields id="" which is rejected
	// by the dispatcher's empty-id guard before reaching the handler. We
	// exercise the handler-level error instead by providing a valid id but
	// having the service return ErrEmptyTenantID.
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/init/complete", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleTenantBarrierInit_ServiceNil(t *testing.T) {
	srv := newTenantServer(nil)

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/init/complete", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleTenantBarrierInit_BarrierError(t *testing.T) {
	svc := &mockTenantService{
		tenantBarrierInitFn: func(_ context.Context, tenantID string, _ []byte, _, _ int) error {
			return &tenant.BarrierError{TenantID: tenantID, Op: "initialize", Err: errSentinel}
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/init/complete", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusInternalServerError)
}

// ---------------------------------------------------------------------------
// POST /v1/tenants/{id}/barrier/init/begin (TenantBarrierInitBegin)
// ---------------------------------------------------------------------------

// TestHandleTenantBarrierInitBegin_NoProofAsked pins the unauthenticated
// deployment: there is no identity to prove, so begin answers an empty
// challenge rather than refusing.
func TestHandleTenantBarrierInitBegin_NoProofAsked(t *testing.T) {
	srv := newTenantServer(&mockTenantService{})

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/init/begin", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	var out tenantBarrierInitBeginResponse
	if err := json.NewDecoder(rec.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(out.Nonce) != 0 || out.Expires != 0 {
		t.Fatalf("challenge = %+v; want none without an auth middleware", out)
	}
}

func TestHandleTenantBarrierInitBegin_ServiceNil(t *testing.T) {
	srv := newTenantServer(nil)

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/init/begin", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

// TestHandleTenantBarrierInitBegin_WithoutTLSUnauthenticated: a challenge is
// bound to the connection's TLS exporter, so a request with no TLS state has
// nothing to bind it to and is refused 401 rather than answered unbound.
func TestHandleTenantBarrierInitBegin_WithoutTLSUnauthenticated(t *testing.T) {
	srv := newTenantServer(&mockTenantService{})
	WithAuthMiddleware(authmw.New(grantingAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t))))(srv)

	rec := barrierRequest(t, srv, http.MethodPost, "/v1/tenants/acme/barrier/init/begin")
	assertStatus(t, rec, http.StatusUnauthorized)
}

// tenantBarrierInitOnConn drives one init route with the identity and the
// server half of conn bound the way the auth middleware binds them.
func tenantBarrierInitOnConn(t *testing.T, srv *Server, conn *initprooftest.Conn, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		reader = bytes.NewReader(raw)
	}
	req := httptest.NewRequest(http.MethodPost, path, reader)
	ctx := auth.WithIdentity(auth.WithTLSState(req.Context(), &conn.Server),
		&auth.Identity{Subject: "acme-admin", TenantID: "acme"})
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req.WithContext(ctx))
	return rec
}

// TestHandleTenantBarrierInit_ProofOverTheConnection runs the real
// middleware end to end: begin issues a nonce bound to this connection,
// complete redeems it with the client key's signature, and the same proof
// replayed is refused 401 without reaching the tenant service again.
func TestHandleTenantBarrierInit_ProofOverTheConnection(t *testing.T) {
	inits := 0
	svc := &mockTenantService{
		tenantBarrierStatusFn: func(_ context.Context, tenantID string) (*tenant.TenantBarrierStatus, error) {
			return &tenant.TenantBarrierStatus{TenantID: tenantID}, nil
		},
		tenantBarrierInitFn: func(context.Context, string, []byte, int, int) error {
			inits++
			return nil
		},
	}
	srv := newTenantServer(svc)
	WithAuthMiddleware(authmw.New(grantingAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t))))(srv)

	cert := initprooftest.Certificate(t, "acme-admin")
	conn := initprooftest.Dial(t, cert)

	rec := tenantBarrierInitOnConn(t, srv, conn, "/v1/tenants/acme/barrier/init/begin", nil)
	assertStatus(t, rec, http.StatusOK)
	var challenge tenantBarrierInitBeginResponse
	if err := json.NewDecoder(rec.Body).Decode(&challenge); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(challenge.Nonce) == 0 || challenge.Expires == 0 {
		t.Fatalf("challenge = %+v; want a nonce and its expiry", challenge)
	}

	proof := conn.Prove(t, cert.PrivateKey.(crypto.Signer), "acme", challenge.Nonce)
	body := tenantBarrierInitRequest{
		Passphrase: []byte("pw"),
		Nonce:      proof.Nonce,
		PublicKey:  proof.PublicKey,
		Signature:  proof.Signature,
	}
	rec = tenantBarrierInitOnConn(t, srv, conn, "/v1/tenants/acme/barrier/init/complete", body)
	assertStatus(t, rec, http.StatusNoContent)

	rec = tenantBarrierInitOnConn(t, srv, conn, "/v1/tenants/acme/barrier/init/complete", body)
	assertStatus(t, rec, http.StatusUnauthorized)
	if inits != 1 {
		t.Fatalf("tenant service reached %d times; want once", inits)
	}
}

// TestHandleTenantBarrierInit_ProofOnAnotherConnectionRefused: a proof
// signed over one connection's exporter does not verify on another, so a
// relayed proof is refused even with the right key and a live nonce.
func TestHandleTenantBarrierInit_ProofOnAnotherConnectionRefused(t *testing.T) {
	svc := &mockTenantService{
		tenantBarrierStatusFn: func(_ context.Context, tenantID string) (*tenant.TenantBarrierStatus, error) {
			return &tenant.TenantBarrierStatus{TenantID: tenantID}, nil
		},
		tenantBarrierInitFn: func(context.Context, string, []byte, int, int) error {
			t.Fatal("the tenant service must not be reached with a relayed proof")
			return nil
		},
	}
	srv := newTenantServer(svc)
	WithAuthMiddleware(authmw.New(grantingAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t))))(srv)

	cert := initprooftest.Certificate(t, "acme-admin")
	first := initprooftest.Dial(t, cert)
	second := initprooftest.Dial(t, cert)

	rec := tenantBarrierInitOnConn(t, srv, first, "/v1/tenants/acme/barrier/init/begin", nil)
	assertStatus(t, rec, http.StatusOK)
	var challenge tenantBarrierInitBeginResponse
	if err := json.NewDecoder(rec.Body).Decode(&challenge); err != nil {
		t.Fatalf("decode: %v", err)
	}
	proof := first.Prove(t, cert.PrivateKey.(crypto.Signer), "acme", challenge.Nonce)
	rec = tenantBarrierInitOnConn(t, srv, second, "/v1/tenants/acme/barrier/init/complete", tenantBarrierInitRequest{
		Passphrase: []byte("pw"),
		Nonce:      proof.Nonce,
		PublicKey:  proof.PublicKey,
		Signature:  proof.Signature,
	})
	assertStatus(t, rec, http.StatusUnauthorized)
}

// ---------------------------------------------------------------------------
// POST /v1/tenants/{id}/barrier/unseal (TenantBarrierUnseal)
// ---------------------------------------------------------------------------

func TestHandleTenantBarrierUnseal_Success(t *testing.T) {
	want := []byte("super-secret-key")
	var sawKey []byte
	svc := &mockTenantService{
		tenantBarrierUnsealFn: func(_ context.Context, _ string, key []byte) error {
			sawKey = key
			return nil
		},
	}
	srv := newTenantServer(svc)

	// encoding/json base64-encodes []byte by default.
	payload := tenantBarrierUnsealRequest{Key: want}
	body, _ := json.Marshal(payload)
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/unseal", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNoContent)
	if !bytes.Equal(sawKey, want) {
		t.Fatalf("key = %q, want %q", sawKey, want)
	}
}

func TestHandleTenantBarrierUnseal_EmptyBodyFallback(t *testing.T) {
	var sawKey []byte
	svc := &mockTenantService{
		tenantBarrierUnsealFn: func(_ context.Context, _ string, key []byte) error {
			sawKey = key
			return nil
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/unseal", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNoContent)
	if len(sawKey) != 0 {
		t.Fatalf("key should be empty for fallback, got %q", sawKey)
	}
}

func TestHandleTenantBarrierUnseal_InvalidBody(t *testing.T) {
	srv := newTenantServer(&mockTenantService{})

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/unseal", strings.NewReader("not-json"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleTenantBarrierUnseal_NotFound(t *testing.T) {
	svc := &mockTenantService{
		tenantBarrierUnsealFn: func(_ context.Context, _ string, _ []byte) error {
			return tenant.ErrTenantNotFound
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/ghost/barrier/unseal", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleTenantBarrierUnseal_ServiceNil(t *testing.T) {
	srv := newTenantServer(nil)

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/unseal", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleTenantBarrierUnseal_BarrierError(t *testing.T) {
	svc := &mockTenantService{
		tenantBarrierUnsealFn: func(_ context.Context, tenantID string, _ []byte) error {
			return &tenant.BarrierError{TenantID: tenantID, Op: "unseal", Err: errSentinel}
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/unseal", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusInternalServerError)
}

// TestHandleTenantBarrier_KeyProviderOutcomes answers a barrier init or
// unseal the key provider refused with 403 and one it could not answer with
// 503, not as an internal fault.
func TestHandleTenantBarrier_KeyProviderOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		want   int
		sent   error
		reason string
	}{
		{"refused", &seal.BarrierKeyRefusedError{Barrier: "tenant/acme", Reason: "pcr 7 changed on hsm-secret-9"}, http.StatusForbidden,
			&seal.BarrierKeyRefusedError{Barrier: "tenant/acme"}, barrierkeywire.ReasonRefused},
		{"unavailable", &seal.BarrierKeyUnavailableError{Barrier: "tenant/acme", Err: errors.New("dial hsm-secret-9: connection refused")}, http.StatusServiceUnavailable,
			&seal.BarrierKeyUnavailableError{Barrier: "tenant/acme"}, barrierkeywire.ReasonUnavailable},
	} {
		// The service's error prints a diagnostic in an outer wrapper's own
		// text: the body carries the sanitized outcome and its barrier
		// alone, never err.Error().
		failure := func(tenantID string) error {
			return fmt.Errorf("resolve on node 10.0.0.7 via hsm-secret-9: %w",
				&tenant.BarrierError{TenantID: tenantID, Op: "strategy", Err: tc.err})
		}
		if raw := failure("acme").Error(); !strings.Contains(raw, "hsm-secret-9") {
			t.Fatalf("the service's error %q does not print its diagnostic", raw)
		}
		svc := &mockTenantService{
			tenantBarrierInitFn: func(_ context.Context, tenantID string, _ []byte, _, _ int) error {
				return failure(tenantID)
			},
			tenantBarrierUnsealFn: func(_ context.Context, tenantID string, _ []byte) error {
				return failure(tenantID)
			},
		}
		srv := newTenantServer(svc)
		for _, path := range []string{"/v1/tenants/acme/barrier/init/complete", "/v1/tenants/acme/barrier/unseal"} {
			t.Run(tc.name+" "+path, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{}`))
				rec := httptest.NewRecorder()
				srv.dispatch(rec, req)
				assertStatus(t, rec, tc.want)
				body := rec.Body.String()
				if strings.Contains(body, "hsm-secret-9") || strings.Contains(body, "10.0.0.7") {
					t.Fatalf("body = %s, want no diagnostic of the service's error", body)
				}
				var got errorResponse
				if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
					t.Fatalf("decode %s: %v", body, err)
				}
				if got.Error != tc.sent.Error() || got.Code != tc.reason ||
					!maps.Equal(got.Metadata, barrierkeywire.Metadata("tenant/acme")) {
					t.Fatalf("body = %+v, want only the outcome %q, %q naming the barrier", got, tc.sent.Error(), tc.reason)
				}
			})
		}
	}
}

// ---------------------------------------------------------------------------
// POST /v1/tenants/{id}/barrier/seal (TenantBarrierSeal)
// ---------------------------------------------------------------------------

func TestHandleTenantBarrierSeal_Success(t *testing.T) {
	var sawTenant string
	svc := &mockTenantService{
		tenantBarrierSealFn: func(_ context.Context, tenantID string) error {
			sawTenant = tenantID
			return nil
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/seal", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNoContent)
	if sawTenant != "acme" {
		t.Fatalf("tenantID = %q, want %q", sawTenant, "acme")
	}
}

func TestHandleTenantBarrierSeal_NotFound(t *testing.T) {
	svc := &mockTenantService{
		tenantBarrierSealFn: func(_ context.Context, _ string) error {
			return tenant.ErrTenantNotFound
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/ghost/barrier/seal", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleTenantBarrierSeal_ServiceNil(t *testing.T) {
	srv := newTenantServer(nil)

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/seal", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleTenantBarrierSeal_BarrierError(t *testing.T) {
	svc := &mockTenantService{
		tenantBarrierSealFn: func(_ context.Context, tenantID string) error {
			return &tenant.BarrierError{TenantID: tenantID, Op: "seal", Err: errSentinel}
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/barrier/seal", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusInternalServerError)
}

// ---------------------------------------------------------------------------
// GET /v1/tenants/{id}/barrier/status (TenantBarrierStatus)
// ---------------------------------------------------------------------------

func TestHandleTenantBarrierStatus_Success(t *testing.T) {
	svc := &mockTenantService{
		tenantBarrierStatusFn: func(_ context.Context, tenantID string) (*tenant.TenantBarrierStatus, error) {
			if tenantID != "acme" {
				t.Fatalf("unexpected tenantID: %q", tenantID)
			}
			return &tenant.TenantBarrierStatus{
				TenantID:       tenantID,
				Sealed:         false,
				Initialized:    true,
				Strategy:       "passphrase",
				HardwareBacked: false,
			}, nil
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodGet, "/v1/tenants/acme/barrier/status", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	assertContentType(t, rec, "application/json")

	var resp tenant.TenantBarrierStatus
	decodeJSON(t, rec, &resp)
	if resp.TenantID != "acme" {
		t.Fatalf("tenant_id = %q, want %q", resp.TenantID, "acme")
	}
	if resp.Sealed {
		t.Fatal("sealed = true, want false")
	}
	if !resp.Initialized {
		t.Fatal("initialized = false, want true")
	}
	if resp.Strategy != "passphrase" {
		t.Fatalf("strategy = %q, want %q", resp.Strategy, "passphrase")
	}
}

func TestHandleTenantBarrierStatus_NotFound(t *testing.T) {
	svc := &mockTenantService{
		tenantBarrierStatusFn: func(_ context.Context, _ string) (*tenant.TenantBarrierStatus, error) {
			return nil, tenant.ErrTenantNotFound
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodGet, "/v1/tenants/ghost/barrier/status", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleTenantBarrierStatus_ServiceNil(t *testing.T) {
	srv := newTenantServer(nil)

	req := httptest.NewRequest(http.MethodGet, "/v1/tenants/acme/barrier/status", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleTenantBarrierStatus_BarrierError(t *testing.T) {
	svc := &mockTenantService{
		tenantBarrierStatusFn: func(_ context.Context, tenantID string) (*tenant.TenantBarrierStatus, error) {
			return nil, &tenant.BarrierError{TenantID: tenantID, Op: "status", Err: errSentinel}
		},
	}
	srv := newTenantServer(svc)

	req := httptest.NewRequest(http.MethodGet, "/v1/tenants/acme/barrier/status", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusInternalServerError)
}

func (m *mockTenantService) CheckBarrierMode(_ context.Context, _ string, _ seal.StrategyID) error {
	return nil
}

// TestMapTenantError_TeardownRefusals pins the statuses for the three
// refusals the tenant teardown added (go-qrdb#413).
//
// ReservedTenantIDError is in the table because it had NO mapping at all: it
// fell through to 500, reporting a client naming a reserved id as a server
// fault. That was latent on the create path and became reachable on the
// delete path when the reserved-id guard was hoisted there.
func TestMapTenantError_TeardownRefusals(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want int
	}{
		{
			name: "deleted id is not available",
			err:  &tenant.TenantDeletedError{TenantID: "acme", DeletedAt: time.Now().UTC()},
			want: http.StatusConflict,
		},
		{
			name: "tenant still owns databases",
			err:  &tenant.TenantHasDatabasesError{TenantID: "acme", Databases: []string{"ledger"}},
			want: http.StatusConflict,
		},
		{
			name: "reserved id is a client error, not a server fault",
			err:  &tenant.ReservedTenantIDError{TenantID: "system", Reason: "reserved"},
			want: http.StatusBadRequest,
		},
		{
			name: "reserved id wrapped by a caller",
			err:  fmt.Errorf("delete: %w", &tenant.ReservedTenantIDError{TenantID: "system", Reason: "reserved"}),
			want: http.StatusBadRequest,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := mapHTTPError(tc.err); got != tc.want {
				t.Errorf("mapHTTPError(%v) = %d, want %d", tc.err, got, tc.want)
			}
		})
	}
}

// keyProviderOutcomes are the two outcomes a key provider can give besides a
// release, and the key_provider object each must read as on the wire.
var keyProviderOutcomes = []struct {
	status tenant.BarrierKeyProviderStatus
	wire   map[string]any
}{
	{
		status: tenant.BarrierKeyProviderStatus{Outcome: "refused", Custody: "owner", AttemptedAt: time.Date(2026, 12, 17, 9, 30, 0, 0, time.UTC)},
		wire:   map[string]any{"outcome": "refused", "custody": "owner", "attempted_at": "2026-12-17T09:30:00Z"},
	},
	{
		status: tenant.BarrierKeyProviderStatus{Outcome: "unavailable", AttemptedAt: time.Date(2026, 12, 17, 9, 31, 0, 0, time.UTC)},
		wire:   map[string]any{"outcome": "unavailable", "attempted_at": "2026-12-17T09:31:00Z"},
	},
}

// TestHandleTenantBarrierStatus_KeyProvider pins that both outcomes of the
// key provider's last attempt are in the response as key_provider, the same
// as on every other transport.
func TestHandleTenantBarrierStatus_KeyProvider(t *testing.T) {
	for _, tc := range keyProviderOutcomes {
		t.Run(tc.status.Outcome, func(t *testing.T) {
			kp := tc.status
			svc := &mockTenantService{
				tenantBarrierStatusFn: func(_ context.Context, tenantID string) (*tenant.TenantBarrierStatus, error) {
					return &tenant.TenantBarrierStatus{TenantID: tenantID, Sealed: true, Initialized: true, KeyProvider: &kp}, nil
				},
			}
			srv := newTenantServer(svc)

			req := httptest.NewRequest(http.MethodGet, "/v1/tenants/acme/barrier/status", nil)
			rec := httptest.NewRecorder()
			srv.dispatch(rec, req)

			assertStatus(t, rec, http.StatusOK)
			var got map[string]any
			decodeJSON(t, rec, &got)
			if !reflect.DeepEqual(got["key_provider"], tc.wire) {
				t.Fatalf("key_provider = %#v, want %#v", got["key_provider"], tc.wire)
			}
		})
	}
}
