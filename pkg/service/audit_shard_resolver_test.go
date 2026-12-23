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

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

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

func TestSystemShardAuditResolver_NilIsolationRoutesEveryTenantToTheSystemShard(t *testing.T) {
	host := &mockHost{}
	r := NewSystemShardLogResolver(host, 1, nil, nil)
	_, shardID, err := r.ResolveAuditShard(context.Background(), "acme")
	if err != nil {
		t.Fatalf("ResolveAuditShard: %v", err)
	}
	if shardID != 1 {
		t.Fatalf("shardID = %d, want 1", shardID)
	}
}

func TestSystemShardAuditResolver_RoutesUnregisteredTenantToTheSystemShard(t *testing.T) {
	host := &mockHost{}
	r := NewSystemShardLogResolver(host, 1, &fakeIsolationLookup{tenants: map[string]*tenant.TenantInfo{}}, nil)
	_, shardID, err := r.ResolveAuditShard(context.Background(), "ghost")
	if err != nil {
		t.Fatalf("ResolveAuditShard: %v", err)
	}
	if shardID != 1 {
		t.Fatalf("shardID = %d, want 1", shardID)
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
// tenant's audit chain lives in its home group, under the tenant's key; a
// sealed barrier refuses it, and with no group source it fails closed.
func TestSystemShardAuditResolver_RoutesBarrierTenantsToTheirHomeGroup(t *testing.T) {
	lookup := &fakeIsolationLookup{tenants: map[string]*tenant.TenantInfo{
		"acme":    {ID: "acme", IsolationType: tenant.IsolationPrefix},
		"widgets": {ID: "widgets", IsolationType: tenant.IsolationBarrier},
		"vault":   {ID: "vault", IsolationType: tenant.IsolationBarrier},
	}}
	system, home := &mockHost{}, &mockHost{}
	groups := &fakeLogGroups{host: home, homes: map[string]uint64{"widgets": 9}, sealed: map[string]bool{"vault": true}}
	r := NewSystemShardAuditResolver(system, 1, lookup, groups)
	host, shardID, err := r.ResolveAuditShard(context.Background(), "widgets")
	if err != nil || shardID != 9 || host != home {
		t.Fatalf("ResolveAuditShard(widgets) = %v, %d, %v; want the home group 9", host, shardID, err)
	}
	if _, _, err := r.ResolveAuditShard(context.Background(), "vault"); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("ResolveAuditShard(vault) = %v, want tenant.ErrTenantSealed", err)
	}
	for _, id := range []string{tenantid.System, "acme"} {
		if host, shardID, err := r.ResolveAuditShard(context.Background(), id); err != nil || shardID != 1 || host != system {
			t.Fatalf("ResolveAuditShard(%q) = %v, %d, %v; want the system shard 1", id, host, shardID, err)
		}
	}
	bare := NewSystemShardAuditResolver(system, 1, lookup, nil)
	if _, _, err := bare.ResolveAuditShard(context.Background(), "widgets"); !errors.As(err, new(*BarrierStoreUnavailableError)) {
		t.Fatalf("no groups: ResolveAuditShard(widgets) = %v, want *BarrierStoreUnavailableError", err)
	}
}

// TestAuditResolver_UnknownTenantRefused: a tenant id with no metadata has no
// home, so its audit events, reads and verification are refused and the
// system store never takes a chain for it.
func TestAuditResolver_UnknownTenantRefused(t *testing.T) {
	system, cmds := recordingHost(sm.Result{Value: 1})
	r := NewSystemShardAuditResolver(system, 1, &fakeIsolationLookup{}, &fakeLogGroups{})
	if host, _, err := r.ResolveAuditShard(context.Background(), "ghost"); !errors.Is(err, tenant.ErrTenantNotFound) || host != nil {
		t.Fatalf("ResolveAuditShard(ghost) = %v, %v; want tenant.ErrTenantNotFound", host, err)
	}
	logger := NewReplicatedLogger(r)
	if err := logger.Emit(context.Background(), fixedAuditEvent("ghost")); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("Emit(ghost) = %v, want tenant.ErrTenantNotFound", err)
	}
	if _, err := logger.VerifyTenantChain(context.Background(), "ghost"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("VerifyTenantChain(ghost) = %v, want tenant.ErrTenantNotFound", err)
	}
	if len(*cmds) != 0 {
		t.Fatalf("the system store took %d proposals for an unknown tenant, want none", len(*cmds))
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
	for _, id := range []string{tenantid.System, "acme", "ghost"} {
		if _, shardID, err := r.ResolveAuditShard(context.Background(), id); err != nil || shardID != 1 {
			t.Fatalf("ResolveAuditShard(%q) = %d, %v; want shard 1", id, shardID, err)
		}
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
