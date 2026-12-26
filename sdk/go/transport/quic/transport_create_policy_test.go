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

package quic

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// A create with a placement policy is refused before it is sent to a server
// whose capability report does not list serving-set-placement: an older one
// drops the field and creates the tenant unrestricted. The same server still
// takes a create without a policy, and one that lists the feature is sent
// the policy as given.
func TestE2E_CreateTenant_PlacementPolicyNeedsTheFeature(t *testing.T) {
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
			srv, tr := startE2EServer(t)
			capabilityReport(t, srv, tc.active)
			var received atomic.Pointer[pb.TenantCreateRequest]
			srv.SetResponder("tenant.Create", func(payload []byte) (uint16, []byte) {
				var req pb.TenantCreateRequest
				_ = proto.Unmarshal(payload, &req)
				received.Store(&req)
				return wire.StatusOK, mustMarshal(&pb.TenantCreateResponse{Tenant: &pb.TenantResponse{Id: "acme"}})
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
