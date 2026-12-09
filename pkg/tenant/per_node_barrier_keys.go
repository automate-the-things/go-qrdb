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

package tenant

import (
	"context"
	"fmt"

	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// perNodeBarrierKeysGate holds the per-node-barrier-keys activation check.
// Every serving node initialises an isolated tenant's barrier with its own key
// from the owner's signed init statement (pkg/barrierinit); a node that
// predates the feature does neither, so until every node runs a binary that
// does, no tenant may become isolated. A nil check is a node that gates
// nothing -- a standalone node, which holds only this binary -- and is active
// from the start.
type perNodeBarrierKeysGate struct {
	perNodeBarrierKeysRequired func() error
}

// HasIsolatedStore reports whether t gives a tenant a store of its own:
// barrier, volume and raft do; any other type (the removed prefix type
// included) keeps the tenant's data in a store shared with other tenants
// (row 1729, ruling 1897).
func (t IsolationType) HasIsolatedStore() bool {
	switch t {
	case IsolationBarrier, IsolationVolume, IsolationRaft:
		return true
	}
	return false
}

// sharedStoreTypeRemains reports whether the default isolation type still
// has no isolated store. Until row 1729's type-removal slice makes ""
// mean barrier, the shared type stays the default and the system tenant's
// type, so only the strict floor (which FIPS 140-3 mode forces) refuses
// it; once the default is isolated, every tenant without an isolated
// store is refused.
func sharedStoreTypeRemains() bool {
	return !(&TenantInfo{}).EffectiveIsolationType().HasIsolatedStore()
}

// RefusesSharedStore reports whether tenant id of isolationType is refused
// for lacking an isolated store. strict is the effective isolation policy
// (the cluster floor or the tenant's own opt-in; FIPS 140-3 mode forces the
// floor strict). See sharedStoreTypeRemains: while the shared type is still
// the default, a non-strict tenant and the system tenant are not refused.
func RefusesSharedStore(id string, isolationType IsolationType, strict bool) bool {
	if isolationType.HasIsolatedStore() {
		return false
	}
	if !sharedStoreTypeRemains() {
		return true
	}
	return strict && id != tenantid.System
}

// NoIsolatedStoreError is returned when a tenant, or a tenant record, has
// an isolation type without an isolated store under a policy that admits
// only isolated stores.
type NoIsolatedStoreError struct {
	TenantID      string
	IsolationType IsolationType
}

func (e *NoIsolatedStoreError) Error() string {
	return fmt.Sprintf("tenant: tenant %q has isolation type %q, which has no isolated store; only barrier, volume and raft tenants are admitted",
		e.TenantID, e.IsolationType)
}

// admitIsolated refuses a tenant id of isolationType under policy (the
// tenant's own isolation policy) that RefusesSharedStore refuses, reading
// the cluster floor when the tenant's own policy is not strict; and, with
// the per-node-barrier-keys check's error, an isolated tenant before that
// feature is active.
func (s *TenantService) admitIsolated(ctx context.Context, id string, isolationType IsolationType, policy TenantIsolationPolicy) error {
	if !isolationType.HasIsolatedStore() {
		strict := policy == TenantIsolationPolicyStrict
		if !strict && sharedStoreTypeRemains() && id != tenantid.System {
			floor, err := getClusterIsolationPolicy(ctx, s.store)
			if err != nil {
				return err
			}
			strict = floor == ClusterIsolationPolicyStrict
		}
		if RefusesSharedStore(id, isolationType, strict) {
			return &NoIsolatedStoreError{TenantID: id, IsolationType: isolationType}
		}
		return nil
	}
	if s.perNodeBarrierKeysRequired == nil {
		return nil
	}
	return s.perNodeBarrierKeysRequired()
}

// WithPerNodeBarrierKeysGate injects the per-node-barrier-keys activation
// check: while required returns an error (the composer's
// *feature.NotActiveError), creating an isolated tenant, or changing a
// tenant to an isolated type, is refused with it. Without it nothing is
// refused, which is right for a node whose groups hold no other binary.
// The node composition passes the same check to the pkg/barrierinit Book, so
// no statement is recorded before the feature is active either.
func WithPerNodeBarrierKeysGate(required func() error) TenantServiceOption {
	return func(s *TenantService) { s.perNodeBarrierKeysRequired = required }
}
