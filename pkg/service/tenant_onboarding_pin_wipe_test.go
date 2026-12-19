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

package service

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestOnboardTenant_WipesSOPINOnEveryReturn proves the caller's SO PIN bytes,
// as REST, gRPC, QUIC, Unix and MCP hand them over, are zero after
// OnboardTenant returns, whether it refused the request before sealing the
// PIN or completed the onboarding.
func TestOnboardTenant_WipesSOPINOnEveryReturn(t *testing.T) {
	withAudit := func(t *testing.T) TenantOnboardingDeps {
		deps := newOnboardingDeps(t)
		deps.Audit = &refusingAuditLogger{err: errors.New("audit sink unavailable")}
		// deps.AuditPolicy left at its zero value: audit.FailClosed.
		return deps
	}
	withPINs := func(t *testing.T) TenantOnboardingDeps {
		deps := newOnboardingDeps(t)
		deps.SOPINs = newOnboardingSOAuthenticator(t)
		return deps
	}
	cases := []struct {
		name    string
		deps    func(t *testing.T) TenantOnboardingDeps
		req     func(t *testing.T) *OnboardTenantRequest
		wantErr func(err error) bool
	}{
		{
			name: "not configured",
			deps: func(*testing.T) TenantOnboardingDeps { return TenantOnboardingDeps{} },
			req: func(*testing.T) *OnboardTenantRequest {
				return &OnboardTenantRequest{ID: "acme", AdminUsername: "admin"}
			},
			wantErr: func(err error) bool {
				var e *TenantOnboardingNotConfiguredError
				return errors.As(err, &e)
			},
		},
		{
			name: "missing id",
			deps: newOnboardingDeps,
			req: func(*testing.T) *OnboardTenantRequest {
				return &OnboardTenantRequest{AdminUsername: "admin"}
			},
			wantErr: func(err error) bool {
				var e *TenantOnboardingFieldError
				return errors.As(err, &e) && e.Field == "id"
			},
		},
		{
			name: "missing admin username",
			deps: newOnboardingDeps,
			req: func(*testing.T) *OnboardTenantRequest {
				return &OnboardTenantRequest{ID: "acme"}
			},
			wantErr: func(err error) bool {
				var e *TenantOnboardingFieldError
				return errors.As(err, &e) && e.Field == "admin_username"
			},
		},
		{
			name: "id is no trust domain",
			deps: newOnboardingDeps,
			req: func(*testing.T) *OnboardTenantRequest {
				return &OnboardTenantRequest{ID: "Acme!", AdminUsername: "admin"}
			},
			wantErr: func(err error) bool {
				var e *tenant.TenantTrustDomainError
				return errors.As(err, &e)
			},
		},
		{
			name: "audit gate refuses",
			deps: withAudit,
			req: func(t *testing.T) *OnboardTenantRequest {
				return &OnboardTenantRequest{ID: "acme", AdminUsername: "admin", AdminCSRPEM: onboardingCSR(t)}
			},
			wantErr: func(err error) bool {
				var e *audit.GateError
				return errors.As(err, &e)
			},
		},
		{
			name: "completed with an SO",
			deps: withPINs,
			req: func(t *testing.T) *OnboardTenantRequest {
				return &OnboardTenantRequest{
					ID: "acme", AdminUsername: "admin", AdminCSRPEM: onboardingCSR(t),
					SOUsername: "officer", SOCSRPEM: onboardingCSR(t),
				}
			},
			wantErr: func(err error) bool { return err == nil },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := tc.req(t)
			req.SOPIN = []byte("so-pin-1234")
			pin := req.SOPIN
			_, err := NewTenantOnboardingService(tc.deps(t)).OnboardTenant(context.Background(), req)
			if !tc.wantErr(err) {
				t.Fatalf("OnboardTenant = %v, want the %s outcome", err, tc.name)
			}
			if len(pin) == 0 || slices.ContainsFunc(pin, func(b byte) bool { return b != 0 }) {
				t.Fatalf("caller's SOPIN = %q after OnboardTenant, want it wiped", pin)
			}
		})
	}
}
