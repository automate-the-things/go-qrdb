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

package grpc

import (
	"context"
	"errors"
	"net"
	"testing"

	googlegrpc "google.golang.org/grpc"

	grpcpkg "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// A create with a placement policy is refused before it is sent to a server
// whose capability report does not list serving-set-placement: an older one
// drops the field and creates the tenant unrestricted. The same server still
// takes a create without a policy, and one that lists the feature is sent
// the policy as given.
func TestGRPCCreateTenant_PlacementPolicyNeedsTheFeature(t *testing.T) {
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
			svc := &fakeOnboardingServicer{}
			srv := googlegrpc.NewServer()
			grpcpkg.RegisterService(srv, nil, capabilityReport{active: tc.active}, grpcpkg.WithRegisterTenantOnboarding(svc))
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			go func() { _ = srv.Serve(lis) }()
			t.Cleanup(srv.Stop)
			tr, cleanup := connectTenantCRUDTransport(t, lis.Addr().String())
			t.Cleanup(cleanup)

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
