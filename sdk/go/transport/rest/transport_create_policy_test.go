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

package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// A create with a placement policy is refused before it is sent to a server
// whose capability report does not list serving-set-placement: an older one
// drops the field and creates the tenant unrestricted. The same server still
// takes a create without a policy, and one that lists the feature is sent
// the policy as given.
func TestRESTCreateTenant_PlacementPolicyNeedsTheFeature(t *testing.T) {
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
			tr, rs, _ := newExtTransport(t)
			capabilityReport(rs, tc.active)
			var received atomic.Pointer[transport.CreateTenantRequest]
			rs.handle(exactPath(http.MethodPost, "/v1/tenants"), func(w http.ResponseWriter, r *http.Request) {
				var req transport.CreateTenantRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				received.Store(&req)
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"id":"acme","name":"Acme","isolation_type":"barrier","createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-01T00:00:00Z"}`))
			})

			_, err := tr.CreateTenant(context.Background(), &transport.CreateTenantRequest{
				ID: "acme", Name: "Acme", AdminUsername: "admin", PlacementPolicy: tc.policy,
			})
			got := received.Load()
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
