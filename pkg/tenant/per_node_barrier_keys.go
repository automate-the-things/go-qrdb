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

// RefusesSharedStore reports whether tenant id of isolationType is refused
// for lacking an isolated store. Every tenant is isolated (ruling 1897), so
// every tenant without an isolated store is refused, under any isolation
// policy, FIPS 140-3 mode's forced strict floor included. The one exception
// is the system tenant, whose record carries no isolation type: it stays in
// the system store until plan 1729's slice 6 gives it a home store.
func RefusesSharedStore(id string, isolationType IsolationType) bool {
	return !isolationType.HasIsolatedStore() && id != tenantid.System
}

// NoIsolatedStoreError is returned when a tenant, or a tenant record, has
// an isolation type without an isolated store.
type NoIsolatedStoreError struct {
	TenantID      string
	IsolationType IsolationType
}

func (e *NoIsolatedStoreError) Error() string {
	return fmt.Sprintf("tenant: tenant %q has isolation type %q, which has no isolated store; only barrier, volume and raft tenants are admitted",
		e.TenantID, e.IsolationType)
}

// admitIsolated refuses a tenant id of isolationType that RefusesSharedStore
// refuses; and, with the per-node-barrier-keys check's error, an isolated
// tenant before that feature is active. The system tenant, which has no
// isolated store yet, has no key of its own and is never refused.
func (g perNodeBarrierKeysGate) admitIsolated(id string, isolationType IsolationType) error {
	if RefusesSharedStore(id, isolationType) {
		return &NoIsolatedStoreError{TenantID: id, IsolationType: isolationType}
	}
	if !isolationType.HasIsolatedStore() || g.perNodeBarrierKeysRequired == nil {
		return nil
	}
	return g.perNodeBarrierKeysRequired()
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
