// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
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

package server

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// homeServices returns the engines of tenantID's home, which hold its
// databases, or nil when they are in the shared store (homeOf). A home that
// cannot be opened is an error: nothing falls back to the shared store.
func (r *restServiceRegistry) homeServices(tenantID string, info *tenant.TenantInfo) (*DatabaseServices, error) {
	open := r.homeOf(tenantID, info)
	if open == nil {
		return nil, nil
	}
	if src := homeSourceOf(r.barrierReg); src != nil {
		return src.HomeServices(tenantID)
	}
	svcs, release, err := open(context.Background())
	if errors.Is(err, ErrRaftDatabaseUnknown) {
		// The tenant's home group is not placed: its data has no store,
		// which is not the same answer as a database nobody created.
		return nil, &rest.IsolationBackendUnavailableError{TenantID: tenantID, Isolation: string(tenant.IsolationBarrier)}
	}
	if err != nil {
		return nil, err
	}
	release() // a home group stays started; its release does nothing
	return svcs, nil
}

// clusterPolicySetter is a vector service that refuses a creation the
// cluster's isolation policy forbids.
type clusterPolicySetter interface {
	SetClusterIsolationPolicyReader(tenant.ClusterIsolationPolicyReader)
}

// databaseView returns (tenant, db)'s composite view of the tenant's home,
// its vectors included, or of shared when the tenant has none.
func (r *restServiceRegistry) databaseView(shared *DatabaseServices, tenantID, db string, info *tenant.TenantInfo, fence databaseFence) (*DatabaseServices, error) {
	home, err := r.homeServices(tenantID, info)
	if err != nil {
		return nil, err
	}
	if home == nil {
		return r.applyComposite(shared, tenantID, db, fence), nil
	}
	if v, ok := home.Vector.(clusterPolicySetter); ok {
		if policy, ok := r.tenantSvc.(tenant.ClusterIsolationPolicyReader); ok {
			v.SetClusterIsolationPolicyReader(policy)
		}
	}
	view := r.applyComposite(home, tenantID, db, fence)
	return r.homeCollections(view, tenantID, db, info, fence), nil
}

// homeGroupResolver reports the Raft home group that holds a tenant's
// databases. restServiceRegistry implements it.
type homeGroupResolver interface {
	// inHomeGroup reports whether tenantID's databases are in a home group.
	inHomeGroup(tenantID string) bool
	// homeGroup returns the ID of that group, or 0 when there is none.
	homeGroup(tenantID string) (uint64, error)
}

var _ homeGroupResolver = (*restServiceRegistry)(nil)

// inHomeGroup implements homeGroupResolver.
func (r *restServiceRegistry) inHomeGroup(tenantID string) bool {
	_, info, err := r.resolveTenant(tenantID)
	return err == nil && homeSourceOf(r.barrierReg) == nil && r.homeOf(tenantID, info) != nil
}

// homeGroup implements homeGroupResolver.
func (r *restServiceRegistry) homeGroup(tenantID string) (uint64, error) {
	if !r.inHomeGroup(tenantID) {
		return 0, nil
	}
	svcs, err := r.raftBackend.Services(context.Background(), tenantID, database.TenantHomeName)
	if err != nil {
		return 0, err
	}
	return svcs.ShardID, nil
}

// standaloneHomes calls fn with the engines of each standalone home open on
// this node, for the schedulers that sweep a store's databases.
func (s *Server) standaloneHomes(fn func(tenantID string, svcs *DatabaseServices)) {
	src := homeSourceOf(s.opts.barrierRegistry)
	if src == nil {
		return
	}
	for _, id := range src.OpenHomes() {
		if svcs, err := src.HomeServices(id); err == nil {
			fn(id, svcs)
		}
	}
}
