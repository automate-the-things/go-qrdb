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

// TestSystemShardAuditResolver_RefusesUnregisteredTenants (row #1729): a
// tenant with no record, or any tenant but the system tenant when no tenant
// metadata is wired, gets a typed error and never the system shard.
func TestSystemShardAuditResolver_RefusesUnregisteredTenants(t *testing.T) {
	groups := &fakeLogGroups{host: &mockHost{}, homes: map[string]uint64{"ghost": 9}}
	for name, r := range map[string]*SystemShardAuditResolver{
		"nil lookup": NewSystemShardAuditResolver(&mockHost{}, 1, nil, groups),
		"no record":  NewSystemShardAuditResolver(&mockHost{}, 1, &fakeIsolationLookup{tenants: map[string]*tenant.TenantInfo{}}, groups),
	} {
		host, shardID, err := r.ResolveAuditShard(context.Background(), "ghost")
		var unregistered *AuditTenantUnregisteredError
		if !errors.As(err, &unregistered) || unregistered.TenantID != "ghost" || host != nil || shardID != 0 {
			t.Fatalf("%s: ResolveAuditShard(ghost) = %v, %d, %v; want *AuditTenantUnregisteredError", name, host, shardID, err)
		}
		if !errors.Is(err, tenant.ErrTenantNotFound) {
			t.Fatalf("%s: %v does not match tenant.ErrTenantNotFound", name, err)
		}
	}
}

// TestSystemShardAuditResolver_RefusesTenantsWithoutAnIsolatedStore (row
// #1729): a tenant whose type gives it no isolated home store (the removed
// shared-store type, or an unset type) is refused, never sent to the system
// shard.
func TestSystemShardAuditResolver_RefusesTenantsWithoutAnIsolatedStore(t *testing.T) {
	shared := tenant.IsolationType("prefix")
	lookup := &fakeIsolationLookup{tenants: map[string]*tenant.TenantInfo{
		"acme": {ID: "acme", IsolationType: shared},
	}}
	groups := &fakeLogGroups{host: &mockHost{}, homes: map[string]uint64{"acme": 9}}
	r := NewSystemShardAuditResolver(&mockHost{}, 1, lookup, groups)
	_, _, err := r.ResolveAuditShard(context.Background(), "acme")
	var refused *AuditSharedStoreRefusedError
	if !errors.As(err, &refused) || refused.TenantID != "acme" {
		t.Fatalf("ResolveAuditShard(acme) = %v, want *AuditSharedStoreRefusedError", err)
	}
	if refused.Error() == "" {
		t.Fatal("AuditSharedStoreRefusedError.Error() is empty")
	}
}

// TestSystemShardAuditResolver_RoutesEveryIsolatedTenantHome (row #1729):
// the audit chain of a barrier, volume or raft tenant resolves to its home
// group, for the audit logger and the log service alike; a sealed tenant
// barrier refuses with the error its other reads return, and with no group
// source an isolated tenant fails closed.
func TestSystemShardAuditResolver_RoutesEveryIsolatedTenantHome(t *testing.T) {
	lookup := &fakeIsolationLookup{tenants: map[string]*tenant.TenantInfo{
		"widgets": {ID: "widgets", IsolationType: tenant.IsolationBarrier},
		"vol":     {ID: "vol", IsolationType: tenant.IsolationVolume},
		"grp":     {ID: "grp", IsolationType: tenant.IsolationRaft},
		"vault":   {ID: "vault", IsolationType: tenant.IsolationBarrier},
	}}
	home := &mockHost{}
	system := &mockHost{}
	groups := &fakeLogGroups{host: home, homes: map[string]uint64{"widgets": 9, "vol": 10, "grp": 11}, sealed: map[string]bool{"vault": true}}
	for name, r := range map[string]*SystemShardAuditResolver{
		"audit": NewSystemShardAuditResolver(system, 1, lookup, groups),
		"log":   NewSystemShardLogResolver(system, 1, lookup, groups),
	} {
		for id, want := range map[string]uint64{"widgets": 9, "vol": 10, "grp": 11} {
			host, shardID, err := r.ResolveAuditShard(context.Background(), id)
			if err != nil || shardID != want || host != home {
				t.Fatalf("%s: ResolveAuditShard(%q) = %v, %d, %v; want the home group %d", name, id, host, shardID, err, want)
			}
		}
		if _, _, err := r.ResolveAuditShard(context.Background(), "vault"); !errors.Is(err, tenant.ErrTenantSealed) {
			t.Fatalf("%s: ResolveAuditShard(vault) = %v, want tenant.ErrTenantSealed", name, err)
		}
	}

	bare := NewSystemShardAuditResolver(system, 1, lookup, nil)
	for _, id := range []string{"widgets", "vol", "grp"} {
		var unavailable *BarrierStoreUnavailableError
		if _, _, err := bare.ResolveAuditShard(context.Background(), id); !errors.As(err, &unavailable) || unavailable.TenantID != id {
			t.Fatalf("no groups: ResolveAuditShard(%q) = %v, want *BarrierStoreUnavailableError", id, err)
		}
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
