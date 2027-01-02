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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	acmeEnrollment   = "/v1/tenants/acme/enrollment"
	globexEnrollment = "/v1/tenants/globex/enrollment"
	optOut           = `{"ek_required":false}`
	endorse          = `{"endorsement_enabled":true}`
)

// enrollmentOf decodes an answer that must be a 200.
func enrollmentOf(t *testing.T, rec *httptest.ResponseRecorder) enrollpolicy.Setting {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (%s)", rec.Code, rec.Body.String())
	}
	var got enrollpolicy.Setting
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return got
}

func TestTenantEnrollment_RoundTrip(t *testing.T) {
	f := newIsolationFixture(t)
	if got := enrollmentOf(t, f.do(http.MethodGet, acmeEnrollment, "")); got != (enrollpolicy.Setting{TenantID: "acme", EKRequired: true}) {
		t.Fatalf("before any change = %+v, want the default, not stored", got)
	}
	stored := enrollmentOf(t, f.do(http.MethodPut, acmeEnrollment, optOut))
	if stored.TenantID != "acme" || stored.EKRequired || !stored.Set || stored.UpdatedBy == "" || stored.UpdatedAt.IsZero() {
		t.Fatalf("PUT answered %+v, want acme's stored opt-out and who set it", stored)
	}
	if got := enrollmentOf(t, f.do(http.MethodGet, acmeEnrollment, "")); got != stored {
		t.Fatalf("read back %+v, want %+v", got, stored)
	}
	both := enrollmentOf(t, f.do(http.MethodPut, acmeEnrollment, endorse))
	if !both.EndorsementEnabled || !both.EndorsementEnabledSet || both.EKRequired || !both.Set {
		t.Fatalf("PUT of endorsement_enabled answered %+v, want it stored beside the opt-out", both)
	}
	if got := enrollmentOf(t, f.do(http.MethodGet, acmeEnrollment, "")); got != both {
		t.Fatalf("read back %+v, want %+v", got, both)
	}
}

func TestTenantEnrollment_Refusals(t *testing.T) {
	nobody := &auth.Identity{Subject: "nobody", TenantID: "acme"}
	admin := authtest.AdminIdentity("acme", "acme-admin")
	operator := authtest.AdminIdentity(tenantid.System, "root")
	f := newIsolationFixture(t)
	f.tenants.MakeStrict(t, "acme")
	for _, tc := range []struct {
		name, method, path, body string
		as                       *auth.Identity
		want                     int
	}{
		{"set with no setting", http.MethodPut, acmeEnrollment, `{}`, admin, http.StatusBadRequest},
		{"set with a null setting", http.MethodPut, acmeEnrollment, `{"ek_required":null}`, admin, http.StatusBadRequest},
		{"set with both settings null", http.MethodPut, acmeEnrollment, `{"ek_required":null,"endorsement_enabled":null}`, admin, http.StatusBadRequest},
		{"set with ek_required null beside endorsement_enabled", http.MethodPut, acmeEnrollment, `{"ek_required":null,"endorsement_enabled":true}`, admin, http.StatusBadRequest},
		{"set with endorsement_enabled null beside ek_required", http.MethodPut, acmeEnrollment, `{"ek_required":false,"endorsement_enabled":null}`, admin, http.StatusBadRequest},
		{"opt-in by a string value", http.MethodPut, acmeEnrollment, `{"endorsement_enabled":"true"}`, admin, http.StatusBadRequest},
		{"opt-in without tenants:set_enrollment", http.MethodPut, acmeEnrollment, endorse, nobody, http.StatusForbidden},
		{"acme admin opts globex in", http.MethodPut, globexEnrollment, endorse, admin, http.StatusForbidden},
		{"operator opts a strict tenant in", http.MethodPut, acmeEnrollment, endorse, operator, http.StatusForbidden},
		{"set with a malformed body", http.MethodPut, acmeEnrollment, `{`, admin, http.StatusBadRequest},
		{"acme admin sets globex", http.MethodPut, globexEnrollment, optOut, admin, http.StatusForbidden},
		{"acme admin reads globex", http.MethodGet, globexEnrollment, "", admin, http.StatusForbidden},
		{"set without tenants:set_enrollment", http.MethodPut, acmeEnrollment, optOut, nobody, http.StatusForbidden},
		{"get without tenants:read", http.MethodGet, acmeEnrollment, "", nobody, http.StatusForbidden},
		{"a set that keeps losing", http.MethodPut, globexEnrollment, optOut, operator, http.StatusConflict},
		{"operator sets a strict tenant", http.MethodPut, acmeEnrollment, optOut, operator, http.StatusForbidden},
		{"operator reads a strict tenant", http.MethodGet, acmeEnrollment, "", operator, http.StatusForbidden},
		{"operator reads an unknown tenant", http.MethodGet, "/v1/tenants/nosuchtenant/enrollment", "", operator, http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.as(tc.as)
			if rec := f.do(tc.method, tc.path, tc.body); rec.Code != tc.want {
				t.Fatalf("status = %d, want %d (%s)", rec.Code, tc.want, rec.Body.String())
			}
		})
	}
	f.as(operator)
	if got := enrollmentOf(t, f.do(http.MethodGet, globexEnrollment, "")); got.Set || got.EndorsementEnabledSet {
		t.Fatalf("a refused PUT stored %+v", got)
	}
	f.as(admin)
	if got := enrollmentOf(t, f.do(http.MethodGet, acmeEnrollment, "")); got.Set || got.EndorsementEnabledSet {
		t.Fatalf("a refused PUT stored %+v", got)
	}
}

func TestTenantEnrollment_NotConfigured(t *testing.T) {
	f := newIsolationFixture(t)
	f.srv.enrollment = nil
	for _, method := range []string{http.MethodGet, http.MethodPut} {
		if rec := f.do(method, acmeEnrollment, optOut); rec.Code != http.StatusNotImplemented {
			t.Errorf("%s without the service = %d, want 501 (%s)", method, rec.Code, rec.Body.String())
		}
	}
}
