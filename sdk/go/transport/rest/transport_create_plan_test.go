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
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// A create that names a plan is refused before it is sent to a server whose
// capability report does not list tenant-plan-record: an older one drops the
// field and creates the tenant with the deployment's defaults. The same server
// still takes a create that names none, and one that lists the feature is sent
// the plan as given.
func TestRESTCreateTenant_PlanNeedsTheFeature(t *testing.T) {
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
				ID: "acme", Name: "Acme", AdminUsername: "admin", Plan: tc.plan,
			})
			got := received.Load()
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
