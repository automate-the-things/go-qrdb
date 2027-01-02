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
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/protectiontest"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/protection"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/volume/volumetest"
)

const (
	tenantProtectionPath = "/v1/tenants/" + protectiontest.Tenant + "/protection"
	poolProtectionPath   = "/v1/volume-pools/" + protectiontest.Pool + "/protection"
)

// TestProtectionReports_Served: both routes answer with the whole report, and
// 404 for a subject there is none of.
func TestProtectionReports_Served(t *testing.T) {
	reporter, _ := protectiontest.NewReporter(t)
	srv := NewServer(&mockKVService{}, &mockAdminService{}, ":0",
		WithVolumeService(&volumetest.Service{T: t}), WithProtectionReporter(reporter))
	get := func(path string) *httptest.ResponseRecorder {
		rr := httptest.NewRecorder()
		srv.dispatch(rr, httptest.NewRequest(http.MethodGet, path, nil))
		return rr
	}
	for path, want := range map[string]*protection.Report{
		tenantProtectionPath: protectiontest.TenantReport(),
		poolProtectionPath:   protectiontest.PoolReport(),
	} {
		rr := get(path)
		var got protection.Report
		if err := json.Unmarshal(rr.Body.Bytes(), &got); rr.Code != http.StatusOK || err != nil || !reflect.DeepEqual(&got, want) {
			t.Errorf("GET %s = %d %s (%v); want %+v", path, rr.Code, rr.Body, err, want)
		}
	}
	for _, path := range []string{"/v1/tenants/absent/protection", "/v1/volume-pools/absent/protection"} {
		if rr := get(path); rr.Code != http.StatusNotFound {
			t.Errorf("GET %s = %d %s; want 404", path, rr.Code, rr.Body)
		}
	}
}

// TestPoolProtectionRoute_Permission: the route declares volume_pools:read, as
// the pool's own GET does, and is not there on a node without volume pools.
func TestPoolProtectionRoute_Permission(t *testing.T) {
	reporter, _ := protectiontest.NewReporter(t)
	srv := NewServer(&mockKVService{}, &mockAdminService{}, ":0",
		WithVolumeService(&volumetest.Service{T: t}), WithProtectionReporter(reporter))
	if got, _, ok := srv.routePerms.Lookup(http.MethodGet, poolProtectionPath); !ok || got != permission.VolumePoolRead {
		t.Errorf("route permission = %q, %v; want %q", got, ok, permission.VolumePoolRead)
	}
	rr := httptest.NewRecorder()
	NewServer(&mockKVService{}, &mockAdminService{}, ":0", WithProtectionReporter(reporter)).
		dispatch(rr, httptest.NewRequest(http.MethodGet, poolProtectionPath, nil))
	if rr.Code != http.StatusNotFound {
		t.Errorf("without a volume service = %d; want 404", rr.Code)
	}
}

// TestTenantProtectionReport_Authorization: a tenant's own identity with
// tenant_barrier:status reads the report; one of another tenant, one without
// the permission and a caller without an identity are refused before anything
// is read.
func TestTenantProtectionReport_Authorization(t *testing.T) {
	reporter, sources := protectiontest.NewReporter(t)
	status := func(ctx context.Context, perms ...permission.Permission) int {
		srv := NewServer(&mockKVService{}, &mockAdminService{}, ":0",
			WithProtectionReporter(reporter), WithAuthMiddleware(protectiontest.Middleware(perms...)))
		req := httptest.NewRequest(http.MethodGet, tenantProtectionPath, nil).WithContext(ctx)
		req.SetPathValue("id", protectiontest.Tenant)
		rr := httptest.NewRecorder()
		srv.handleTenantProtectionReport(rr, req)
		return rr.Code
	}
	member := protectiontest.Member(t.Context(), protectiontest.Tenant)
	for name, call := range map[string]struct{ got, want int }{
		"other tenant":       {status(protectiontest.Member(t.Context(), "globex"), permission.TenantBarrierStatus), http.StatusForbidden},
		"system tenant":      {status(protectiontest.Member(t.Context(), tenantid.System), permission.TenantBarrierStatus), http.StatusForbidden},
		"without permission": {status(member, permission.TenantsRead, permission.VolumePoolRead), http.StatusForbidden},
		"without identity":   {status(t.Context(), permission.TenantBarrierStatus), http.StatusUnauthorized},
	} {
		if call.got != call.want {
			t.Errorf("%s = %d; want %d", name, call.got, call.want)
		}
	}
	if n := sources.Reads(); n != 0 {
		t.Fatalf("refused callers reached the reporter's sources %d times", n)
	}
	if got := status(member, permission.TenantBarrierStatus); got != http.StatusOK {
		t.Fatalf("granted member = %d; want 200", got)
	}
}

// TestProtectionReports_RefusedRequests: a server without a reporter, or whose
// reporter reads no volume pools, answers 501, and a request that names no
// subject 400.
func TestProtectionReports_RefusedRequests(t *testing.T) {
	reporter, _ := protectiontest.NewReporter(t)
	noPools := &protection.Reporter{}
	for name, tc := range map[string]struct {
		srv     *Server
		handler func(*Server, http.ResponseWriter, *http.Request)
		want    int
	}{
		"tenant, no reporter": {&Server{}, (*Server).handleTenantProtectionReport, http.StatusNotImplemented},
		"pool, no reporter":   {&Server{}, (*Server).handleVolumePoolProtectionReport, http.StatusNotImplemented},
		"pool, no pools":      {&Server{protection: noPools}, (*Server).handleVolumePoolProtectionReport, http.StatusNotImplemented},
		"no tenant id":        {&Server{protection: reporter}, (*Server).handleTenantProtectionReport, http.StatusBadRequest},
		"no pool name":        {&Server{protection: reporter}, (*Server).handleVolumePoolProtectionReport, http.StatusBadRequest},
	} {
		rr := httptest.NewRecorder()
		tc.handler(tc.srv, rr, httptest.NewRequest(http.MethodGet, "/", nil))
		if rr.Code != tc.want {
			t.Errorf("%s = %d %s; want %d", name, rr.Code, rr.Body, tc.want)
		}
	}
}
