// Copyright 2026 Jeremy Hahn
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
	"testing"
)

// TestOnboardTenant_WipesSOPINOnEveryReturn proves OnboardTenant zeroes the
// caller's SO PIN on each return before req.so seals it -- not configured, a
// missing field, the trust-domain check, the audit gate -- and on the returns
// after it, refused and committed (#1809). The REST, gRPC and QUIC handlers
// all hand their decoded PIN in through this one call.
func TestOnboardTenant_WipesSOPINOnEveryReturn(t *testing.T) {
	ctx := context.Background()
	request := func(mut func(*OnboardTenantRequest)) *OnboardTenantRequest {
		req := &OnboardTenantRequest{
			ID: "acme", AdminUsername: "admin", AdminCSRPEM: onboardingCSR(t),
			SOUsername: "officer", SOCSRPEM: onboardingCSR(t), SOPIN: []byte("so-pin-1234"),
		}
		if mut != nil {
			mut(req)
		}
		return req
	}
	cases := []struct {
		name    string
		svc     func() *TenantOnboardingService
		req     *OnboardTenantRequest
		wantErr bool
	}{
		{"not configured", func() *TenantOnboardingService { return NewTenantOnboardingService(TenantOnboardingDeps{}) },
			request(nil), true},
		{"missing id", func() *TenantOnboardingService { return NewTenantOnboardingService(newOnboardingDeps(t)) },
			request(func(r *OnboardTenantRequest) { r.ID = "" }), true},
		{"missing admin username", func() *TenantOnboardingService { return NewTenantOnboardingService(newOnboardingDeps(t)) },
			request(func(r *OnboardTenantRequest) { r.AdminUsername = "" }), true},
		{"trust domain refused", func() *TenantOnboardingService { return NewTenantOnboardingService(newOnboardingDeps(t)) },
			request(func(r *OnboardTenantRequest) { r.ID = "Not A Trust Domain!" }), true},
		{"audit gate refused", func() *TenantOnboardingService {
			deps := newOnboardingDeps(t)
			deps.Audit = &refusingAuditLogger{err: errors.New("audit sink unavailable")}
			return NewTenantOnboardingService(deps)
		}, request(nil), true},
		{"provision refused after the seal", func() *TenantOnboardingService {
			// No SOPINs seam attached: bootstrap refuses a request naming an SO.
			return NewTenantOnboardingService(newOnboardingDeps(t))
		}, request(nil), true},
		{"committed", func() *TenantOnboardingService {
			deps := newOnboardingDeps(t)
			deps.SOPINs = newOnboardingSOAuthenticator(t)
			return NewTenantOnboardingService(deps)
		}, request(nil), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pin := tc.req.SOPIN
			_, err := tc.svc().OnboardTenant(ctx, tc.req)
			if (err != nil) != tc.wantErr {
				t.Fatalf("OnboardTenant err = %v, want error %v", err, tc.wantErr)
			}
			if len(pin) == 0 {
				t.Fatal("the request carried no SO PIN; this test proves nothing")
			}
			for i, c := range pin {
				if c != 0 {
					t.Fatalf("byte %d of the caller's SO PIN survived OnboardTenant: %q", i, pin)
				}
			}
		})
	}
}
