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
	"context"
	"errors"
	"testing"

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// A create that names a plan is refused before it is sent to a server whose
// capability report does not list tenant-plan-record: an older one drops the
// field and creates the tenant with the deployment's defaults. The same server
// still takes a create that names none, and one that lists the feature is sent
// the plan as given.
func TestMCPCreateTenant_PlanNeedsTheFeature(t *testing.T) {
	for _, tc := range []struct {
		name   string
		active []string
		plan   string
		sent   bool
	}{
		{name: "older server", plan: "team"},
		{name: "not activated", active: []string{"pending-user-ttl"}, plan: "team"},
		{name: "older server, no plan", sent: true},
		{name: "active", active: []string{"tenant-plan-record"}, plan: "team", sent: true},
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
				ID: "acme", Name: "Acme", AdminUsername: "admin", Plan: tc.plan,
			})
			got := svc.lastReq
			if !tc.sent {
				var unsupported *transport.CapabilityUnsupportedError
				if !errors.As(err, &unsupported) {
					t.Fatalf("CreateTenant with a plan = %v; want CapabilityUnsupportedError", err)
				}
				if got != nil {
					t.Fatalf("the server received the create: %+v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}
			if got == nil || got.Plan != tc.plan {
				t.Fatalf("the server received %+v; want the plan %q", got, tc.plan)
			}
		})
	}
}
