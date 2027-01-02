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
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/protectiontest"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/protection"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

func newProtectionReporter(t *testing.T) *protection.Reporter {
	t.Helper()
	reporter, _ := protectiontest.NewReporter(t)
	return reporter
}

// TestProtectionTools_Served: both tools answer with the whole report, refuse
// a call that names no subject, and name a subject there is none of.
func TestProtectionTools_Served(t *testing.T) {
	reporter := newProtectionReporter(t)
	for _, tc := range []struct {
		tool, arg, subject string
		handler            serverTool
		want               *protection.Report
	}{
		{
			tenantProtectionReportTool, "tenant_id", protectiontest.Tenant,
			tenantProtectionTools(reporter, allowAllTenantScope)[0], protectiontest.TenantReport(),
		},
		{
			volumePoolProtectionReportTool, "pool", protectiontest.Pool,
			volumePoolProtectionTools(reporter)[0], protectiontest.PoolReport(),
		},
	} {
		t.Run(tc.tool, func(t *testing.T) {
			if tc.handler.Tool.Name != tc.tool {
				t.Fatalf("tool = %q, want %q", tc.handler.Tool.Name, tc.tool)
			}
			res, err := invokeTool(t, tc.handler.Handler, tc.tool, map[string]any{tc.arg: tc.subject})
			if err != nil {
				t.Fatalf("call: %v", err)
			}
			var got protection.Report
			if err := json.Unmarshal([]byte(resultText(t, res)), &got); err != nil || !reflect.DeepEqual(&got, tc.want) {
				t.Fatalf("report = %+v, %v; want %+v", got, err, tc.want)
			}

			res, err = invokeTool(t, tc.handler.Handler, tc.tool, nil)
			requireArgumentRefusal(t, res, err)

			_, err = invokeTool(t, tc.handler.Handler, tc.tool, map[string]any{tc.arg: "absent"})
			var te *ToolError
			var noPool *volume.PoolNotFoundError
			if !errors.As(err, &te) || te.Tool != tc.tool || (!errors.Is(err, tenant.ErrTenantNotFound) && !errors.As(err, &noPool)) {
				t.Fatalf("absent subject: %v, want a ToolError around not found", err)
			}
		})
	}
}

// TestTenantProtectionTool_Authorization: a tenant's own identity with
// tenant_barrier:status reads the report; one of another tenant, one without
// the permission and a caller without an identity are refused before anything
// is read.
func TestTenantProtectionTool_Authorization(t *testing.T) {
	reporter, sources := protectiontest.NewReporter(t)
	handler := func(perms ...permission.Permission) serverTool {
		mw := protectiontest.Middleware(perms...)
		return tenantProtectionTools(reporter, mw.AuthorizeTenantBarrierSealedOp)[0]
	}
	granted, ungranted := handler(permission.TenantBarrierStatus), handler(permission.TenantsRead, permission.VolumePoolRead)
	req := buildCallToolRequest(t, tenantProtectionReportTool, map[string]any{"tenant_id": protectiontest.Tenant})
	member := protectiontest.Member(t.Context(), protectiontest.Tenant)

	res, err := ungranted.Handler(member, req)
	requireArgumentRefusal(t, res, err)
	res, err = granted.Handler(t.Context(), req)
	requireArgumentRefusal(t, res, err)
	for _, other := range []string{"globex", tenantid.System} {
		res, err = granted.Handler(protectiontest.Member(t.Context(), other), req)
		requireArgumentRefusal(t, res, err)
	}
	if n := sources.Reads(); n != 0 {
		t.Fatalf("refused callers reached the reporter's sources %d times", n)
	}
	if res, err = granted.Handler(member, req); err != nil || res.IsError {
		t.Fatalf("granted member: %+v, %v", res, err)
	}
}

// TestProtectionTools_Offered: a server offers the tools of what its reporter
// can answer for.
func TestProtectionTools_Offered(t *testing.T) {
	for name, tc := range map[string]struct {
		opts         []ServerOption
		tenant, pool bool
	}{
		"no reporter": {nil, false, false},
		"no pools":    {[]ServerOption{WithProtectionReporter(&protection.Reporter{})}, true, false},
		"both":        {[]ServerOption{WithProtectionReporter(newProtectionReporter(t))}, true, true},
	} {
		tools := NewServer(newMockKVService(), newMockAdminService(), ":0", tc.opts...).MCPServer().ListTools()
		_, tenantTool := tools[tenantProtectionReportTool]
		_, poolTool := tools[volumePoolProtectionReportTool]
		if tenantTool != tc.tenant || poolTool != tc.pool {
			t.Errorf("%s: tenant tool %v, pool tool %v; want %v, %v", name, tenantTool, poolTool, tc.tenant, tc.pool)
		}
	}
}
