// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mcp

import (
	"context"
	"errors"
	"testing"

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// A create with a placement policy is refused before it is sent to a server
// whose capability report does not list serving-set-placement: an older one
// drops the field and creates the tenant unrestricted. The same server still
// takes a create without a policy, and one that lists the feature is sent
// the policy as given.
func TestMCPCreateTenant_PlacementPolicyNeedsTheFeature(t *testing.T) {
	policy := []byte(`{"epoch":1}`)
	for _, tc := range []struct {
		name   string
		active []string
		policy []byte
		sent   bool
	}{
		{name: "older server", policy: policy},
		{name: "not activated", active: []string{"pending-user-ttl"}, policy: policy},
		{name: "older server, no policy", sent: true},
		{name: "active", active: []string{"serving-set-placement"}, policy: policy, sent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := &recordingOnboardingServicer{}
			admin := newMockAdminService()
			admin.activeFeatures = tc.active
			srv := mcpapi.NewServer(newMockKVService(), admin, ":0",
				mcpapi.WithTenantService(newMockTenantSvc()), mcpapi.WithTenantOnboarding(svc))
			tr, err := NewInProcess(srv.MCPServer())
			if err != nil {
				t.Fatalf("NewInProcess: %v", err)
			}
			if err := tr.Connect(context.Background()); err != nil {
				t.Fatalf("Connect: %v", err)
			}
			t.Cleanup(func() { _ = tr.Close() })

			_, err = tr.CreateTenant(context.Background(), &transport.CreateTenantRequest{
				ID: "acme", Name: "Acme", AdminUsername: "admin", PlacementPolicy: tc.policy,
			})
			got := svc.lastReq
			if !tc.sent {
				var unsupported *transport.CapabilityUnsupportedError
				if !errors.As(err, &unsupported) {
					t.Fatalf("CreateTenant with a policy = %v; want CapabilityUnsupportedError", err)
				}
				if got != nil {
					t.Fatalf("the server received the create: %+v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}
			if got == nil || string(got.PlacementPolicy) != string(tc.policy) {
				t.Fatalf("the server received %+v; want the policy %q", got, tc.policy)
			}
		})
	}
}
