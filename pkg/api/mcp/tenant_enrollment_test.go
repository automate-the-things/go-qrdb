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
	"encoding/json"
	"errors"
	"testing"

	mcpgo "github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
)

const (
	setEnrollment = "qrdb_tenant_set_enrollment"
	getEnrollment = "qrdb_tenant_get_enrollment"
)

// enrollment calls one tool that must succeed and decodes its answer.
func (f *isolationFixture) enrollment(t *testing.T, tool string, args map[string]any) enrollpolicy.Setting {
	t.Helper()
	res := f.call(t, tool, args)
	wantOK(t, tool, res)
	text, ok := res.Content[0].(mcpgo.TextContent)
	if !ok {
		t.Fatalf("%s answered %T, want text", tool, res.Content[0])
	}
	var got enrollpolicy.Setting
	if err := json.Unmarshal([]byte(text.Text), &got); err != nil {
		t.Fatalf("%s: unmarshal: %v", tool, err)
	}
	return got
}

func TestTenantEnrollment_RoundTrip(t *testing.T) {
	f := newIsolationFixture(t)
	if got := f.enrollment(t, getEnrollment, map[string]any{"id": "acme"}); got != (enrollpolicy.Setting{TenantID: "acme", EKRequired: true}) {
		t.Fatalf("before any change = %+v, want the default, not stored", got)
	}
	stored := f.enrollment(t, setEnrollment, map[string]any{"id": "acme", "ek_required": false})
	if stored.TenantID != "acme" || stored.EKRequired || !stored.Set || stored.UpdatedBy == "" || stored.UpdatedAt.IsZero() {
		t.Fatalf("set answered %+v, want acme's stored opt-out and who set it", stored)
	}
	if got := f.enrollment(t, getEnrollment, map[string]any{"id": "acme"}); got != stored {
		t.Fatalf("read back %+v, want %+v", got, stored)
	}
	both := f.enrollment(t, setEnrollment, map[string]any{"id": "acme", "endorsement_enabled": true})
	if !both.EndorsementEnabled || !both.EndorsementEnabledSet || both.EKRequired || !both.Set {
		t.Fatalf("set of endorsement_enabled answered %+v, want it stored beside the opt-out", both)
	}
	if got := f.enrollment(t, getEnrollment, map[string]any{"id": "acme"}); got != both {
		t.Fatalf("read back %+v, want %+v", got, both)
	}
}

func TestTenantEnrollment_Refusals(t *testing.T) {
	f := newIsolationFixture(t)
	optOut := func(id string) map[string]any { return map[string]any{"id": id, "ek_required": false} }
	wantToolCode(t, "set with no setting", f.call(t, setEnrollment, map[string]any{"id": "acme"}), wire.CodeInvalidArgument)
	wantToolCode(t, "acme admin sets globex", f.call(t, setEnrollment, optOut("globex")), wire.CodePermissionDenied)
	wantToolCode(t, "acme admin reads globex", f.call(t, getEnrollment, map[string]any{"id": "globex"}), wire.CodePermissionDenied)
	for tool, args := range map[string]map[string]any{
		"set without an id":          {"ek_required": false},
		"set of a string value":      {"id": "acme", "ek_required": "false"},
		"set of a null value":        {"id": "acme", "ek_required": nil},
		"set of a number as a value": {"id": "acme", "ek_required": 0},
		"opt-in by a string value":   {"id": "acme", "endorsement_enabled": "true"},
		"opt-in beside a bad value":  {"id": "acme", "endorsement_enabled": true, "ek_required": "false"},
	} {
		if res := f.call(t, setEnrollment, args); !res.IsError {
			t.Errorf("%s succeeded", tool)
		}
	}
	if res := f.call(t, getEnrollment, map[string]any{"id": ""}); !res.IsError {
		t.Error("get without an id succeeded")
	}

	f.as(&auth.Identity{Subject: "nobody", TenantID: "acme"})
	wantToolCode(t, "set without tenants:set_enrollment", f.call(t, setEnrollment, optOut("acme")), wire.CodePermissionDenied)
	wantToolCode(t, "opt-in without tenants:set_enrollment", f.call(t, setEnrollment, map[string]any{"id": "acme", "endorsement_enabled": true}), wire.CodePermissionDenied)
	wantToolCode(t, "get without tenants:read", f.call(t, getEnrollment, map[string]any{"id": "acme"}), wire.CodePermissionDenied)

	f.operator()
	if got := f.enrollment(t, getEnrollment, map[string]any{"id": "acme"}); got.Set || got.EndorsementEnabledSet {
		t.Fatalf("a refused set stored %+v", got)
	}
	wantToolCode(t, "a set that keeps losing", f.call(t, setEnrollment, optOut("globex")), wire.CodeAborted)
	wantToolCode(t, "operator reads an unknown tenant", f.call(t, getEnrollment, map[string]any{"id": "nosuchtenant"}), wire.CodePermissionDenied)
	f.tenants.MakeStrict(t, "acme")
	wantToolCode(t, "operator sets a strict tenant", f.call(t, setEnrollment, optOut("acme")), wire.CodePermissionDenied)
	wantToolCode(t, "operator reads a strict tenant", f.call(t, getEnrollment, map[string]any{"id": "acme"}), wire.CodePermissionDenied)
}

func TestTenantEnrollment_NotConfigured(t *testing.T) {
	for _, tool := range tenantEnrollmentTools(nil, nil) {
		var none *ServiceNotConfiguredError
		if _, err := tool.Handler(t.Context(), buildCallToolRequest(t, tool.Tool.Name, map[string]any{"id": "acme"})); !errors.As(err, &none) {
			t.Errorf("%s without the service = %v, want a *ServiceNotConfiguredError", tool.Tool.Name, err)
		}
	}
}
