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

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// fakeIsolationLookup answers GetTenant from a fixed map, keyed by tenant ID.
type fakeIsolationLookup struct {
	tenants map[string]*tenant.TenantInfo
}

func (f *fakeIsolationLookup) GetTenant(_ context.Context, tenantID string) (*tenant.TenantInfo, error) {
	info, ok := f.tenants[tenantID]
	if !ok {
		return nil, tenant.ErrTenantNotFound
	}
	return info, nil
}

type failingIsolationLookup struct{ err error }

func (f *failingIsolationLookup) GetTenant(context.Context, string) (*tenant.TenantInfo, error) {
	return nil, f.err
}

func TestSystemShardAuditResolver_RoutesSystemTenantToTheSystemShard(t *testing.T) {
	host := &mockHost{}
	r := NewSystemShardLogResolver(host, 1, nil, nil)
	gotHost, shardID, err := r.ResolveAuditShard(context.Background(), tenantid.System)
	if err != nil {
		t.Fatalf("ResolveAuditShard: %v", err)
	}
	if gotHost != host || shardID != 1 {
		t.Fatalf("resolved (%v, %d), want (%v, 1)", gotHost, shardID, host)
	}
}

func TestSystemShardAuditResolver_NilIsolationRefusesCustomerTenants(t *testing.T) {
	host := &mockHost{}
	r := NewSystemShardLogResolver(host, 1, nil, nil)
	got, shardID, err := r.ResolveAuditShard(context.Background(), "acme")
	var notReg *tenant.TenantNotRegisteredError
	if !errors.As(err, &notReg) || notReg.TenantID != "acme" {
		t.Fatalf("ResolveAuditShard(acme) err = %v, want *tenant.TenantNotRegisteredError", err)
	}
	if got != nil || shardID != 0 {
		t.Fatalf("refused resolve returned (%v, %d), want (nil, 0)", got, shardID)
	}
	// The system tenant still reaches the system shard.
	if _, sid, serr := r.ResolveAuditShard(context.Background(), tenantid.System); serr != nil || sid != 1 {
		t.Fatalf("ResolveAuditShard(system) = (%d, %v), want (1, nil)", sid, serr)
	}
}

func TestSystemShardAuditResolver_RefusesUnregisteredTenant(t *testing.T) {
	host := &mockHost{}
	r := NewSystemShardLogResolver(host, 1, &fakeIsolationLookup{tenants: map[string]*tenant.TenantInfo{}}, nil)
	got, shardID, err := r.ResolveAuditShard(context.Background(), "ghost")
	if !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("ResolveAuditShard(ghost) err = %v, want tenant.ErrTenantNotFound", err)
	}
	var notReg *tenant.TenantNotRegisteredError
	if !errors.As(err, &notReg) {
		t.Fatalf("ResolveAuditShard(ghost) err = %T, want *tenant.TenantNotRegisteredError", err)
	}
	if got != nil || shardID != 0 {
		t.Fatalf("refused resolve returned (%v, %d), want (nil, 0)", got, shardID)
	}
}

func TestSystemShardAuditResolver_RoutesPrefixTenantsToTheSystemShard(t *testing.T) {
	host := &mockHost{}
	lookup := &fakeIsolationLookup{tenants: map[string]*tenant.TenantInfo{
		"acme": {ID: "acme", IsolationType: tenant.IsolationPrefix},
	}}
	r := NewSystemShardLogResolver(host, 1, lookup, &fakeLogGroups{})
	gotHost, shardID, err := r.ResolveAuditShard(context.Background(), "acme")
	if err != nil {
		t.Fatalf("ResolveAuditShard(acme): %v", err)
	}
	if gotHost != host || shardID != 1 {
		t.Fatalf("tenant acme resolved (%v, %d), want the system shard 1", gotHost, shardID)
	}
}

// TestSystemShardAuditResolver_RoutesBarrierTenantsToTheirHomeGroup: a barrier
// tenant's audit instance and its other logs live in its home group, under the
// tenant's key, for the audit trail and the log service alike.
// TestSystemShardAuditResolver_RoutesBarrierTenantsToTheSystemShard pins
// main's audit routing: the audit logger writes a barrier tenant's events
// to the system shard, even when a group source is wired, and a sealed
// barrier tenant is not consulted.
func TestSystemShardAuditResolver_RoutesBarrierTenantsToTheSystemShard(t *testing.T) {
	lookup := &fakeIsolationLookup{tenants: map[string]*tenant.TenantInfo{
		"widgets": {ID: "widgets", IsolationType: tenant.IsolationBarrier},
		"vault":   {ID: "vault", IsolationType: tenant.IsolationBarrier},
	}}
	system := &mockHost{}
	r := NewSystemShardAuditResolver(system, 1, lookup)
	for _, id := range []string{"widgets", "vault"} {
		host, shardID, err := r.ResolveAuditShard(context.Background(), id)
		if err != nil || shardID != 1 || host != system {
			t.Fatalf("ResolveAuditShard(%q) = %v, %d, %v; want the system shard 1", id, host, shardID, err)
		}
	}
}

// TestSystemShardLogResolver_RoutesBarrierTenantsToTheirHomeGroup pins the
// log resolver: a barrier tenant's own logs live in its home group.
func TestSystemShardLogResolver_RoutesBarrierTenantsToTheirHomeGroup(t *testing.T) {
	lookup := &fakeIsolationLookup{tenants: map[string]*tenant.TenantInfo{
		"widgets": {ID: "widgets", IsolationType: tenant.IsolationBarrier},
		"vault":   {ID: "vault", IsolationType: tenant.IsolationBarrier},
	}}
	home := &mockHost{}
	groups := &fakeLogGroups{host: home, homes: map[string]uint64{"widgets": 9}, sealed: map[string]bool{"vault": true}}
	r := NewSystemShardLogResolver(&mockHost{}, 1, lookup, groups)

	host, shardID, err := r.ResolveAuditShard(context.Background(), "widgets")
	if err != nil || shardID != 9 || host != home {
		t.Fatalf("ResolveAuditShard(widgets) = %v, %d, %v; want the home group 9", host, shardID, err)
	}
	if _, _, err := r.ResolveAuditShard(context.Background(), "vault"); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("ResolveAuditShard(vault) = %v, want tenant.ErrTenantSealed", err)
	}

	// Without a group source a barrier tenant fails closed.
	bare := NewSystemShardLogResolver(&mockHost{}, 1, lookup, nil)
	var unavailable *BarrierStoreUnavailableError
	if _, _, err := bare.ResolveAuditShard(context.Background(), "widgets"); !errors.As(err, &unavailable) || unavailable.TenantID != "widgets" {
		t.Fatalf("no groups: ResolveAuditShard(widgets) = %v, want *BarrierStoreUnavailableError", err)
	}
}

// fakeLogGroups is a LogGroupSource: homes maps a tenant to its home group,
// a sealed tenant is refused with tenant.ErrTenantSealed, and every database
// group is shard 11.
type fakeLogGroups struct {
	host   Host
	homes  map[string]uint64
	sealed map[string]bool
}

func (g *fakeLogGroups) TenantHomeGroup(_ context.Context, tenantID string) (Host, uint64, error) {
	if g.sealed[tenantID] {
		return nil, 0, tenant.ErrTenantSealed
	}
	return g.host, g.homes[tenantID], nil
}

// TestSystemShardAuditResolver_RoutesNonBarrierTenantsAsWithoutGroups: only
// a barrier tenant uses the group source; every other tenant routes as it
// does with none.
func TestSystemShardAuditResolver_RoutesNonBarrierTenantsAsWithoutGroups(t *testing.T) {
	lookup := &fakeIsolationLookup{tenants: map[string]*tenant.TenantInfo{
		"acme":  {ID: "acme", IsolationType: tenant.IsolationPrefix},
		"vault": {ID: "vault", IsolationType: tenant.IsolationVolume},
	}}
	r := NewSystemShardLogResolver(&mockHost{}, 1, lookup, &fakeLogGroups{})
	for _, id := range []string{tenantid.System, "acme"} {
		if _, shardID, err := r.ResolveAuditShard(context.Background(), id); err != nil || shardID != 1 {
			t.Fatalf("ResolveAuditShard(%q) = %d, %v; want shard 1", id, shardID, err)
		}
	}
	// An unregistered id is refused with groups wired too (row 1729).
	if _, _, err := r.ResolveAuditShard(context.Background(), "ghost"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("ResolveAuditShard(ghost) = %v, want tenant.ErrTenantNotFound", err)
	}
	var dedicated *DedicatedTenantAuditNotSupportedError
	if _, _, err := r.ResolveAuditShard(context.Background(), "vault"); !errors.As(err, &dedicated) {
		t.Fatalf("ResolveAuditShard(vault) = %v, want *DedicatedTenantAuditNotSupportedError", err)
	}
}

// TestSystemShardAuditResolver_RefusesDedicatedIsolationTenants is the
// explicit-refusal property: a volume or raft tenant must never silently
// get the system shard's chain under its own segment.
func TestSystemShardAuditResolver_RefusesDedicatedIsolationTenants(t *testing.T) {
	host := &mockHost{}
	lookup := &fakeIsolationLookup{tenants: map[string]*tenant.TenantInfo{
		"vault":  {ID: "vault", IsolationType: tenant.IsolationVolume},
		"shard1": {ID: "shard1", IsolationType: tenant.IsolationRaft},
	}}
	r := NewSystemShardLogResolver(host, 1, lookup, nil)
	for _, id := range []string{"vault", "shard1"} {
		_, _, err := r.ResolveAuditShard(context.Background(), id)
		var refused *DedicatedTenantAuditNotSupportedError
		if !errors.As(err, &refused) {
			t.Fatalf("tenant %q: err = %v, want *DedicatedTenantAuditNotSupportedError", id, err)
		}
		if refused.TenantID != id {
			t.Fatalf("refused.TenantID = %q, want %q", refused.TenantID, id)
		}
	}
}

func TestSystemShardAuditResolver_PropagatesLookupError(t *testing.T) {
	host := &mockHost{}
	lookupErr := errors.New("store unavailable")
	r := NewSystemShardLogResolver(host, 1, &failingIsolationLookup{err: lookupErr}, nil)
	_, _, err := r.ResolveAuditShard(context.Background(), "acme")
	if !errors.Is(err, lookupErr) {
		t.Fatalf("err = %v, want %v", err, lookupErr)
	}
}

func TestDedicatedTenantAuditNotSupportedError_Error(t *testing.T) {
	err := &DedicatedTenantAuditNotSupportedError{TenantID: "vault", IsolationType: "volume"}
	if err.Error() == "" {
		t.Fatal("Error() returned empty string")
	}
}

func TestAuditFeatureNotActiveError_Error(t *testing.T) {
	err := &AuditFeatureNotActiveError{TenantID: "acme", ShardID: 1}
	if err.Error() == "" {
		t.Fatal("Error() returned empty string")
	}
}
