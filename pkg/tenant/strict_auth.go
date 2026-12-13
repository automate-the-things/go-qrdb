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

// Strict isolation on a node with authentication disabled.
//
// A node run with authentication disabled has no authorizer: every caller is
// anonymous and every call is admitted, and a tenant-qualified call is bound
// to the tenant it names (AuthMiddleware.AuthorizeOperatorIdentityAccess,
// nil receiver). A strict tenant's records must never be reachable that way,
// so on such a node an explicit strict policy is refused where it is set: a
// tenant created or updated with TenantIsolationPolicyStrict, the
// cluster.IsolationPolicy verb setting a strict floor, and, at boot, a
// persisted tenant record whose own policy is strict. The floor a FIPS-140
// build applies at boot (lifecycle.ApplyFIPSIsolationFloor) is not a verb and
// is not refused here.

// StrictIsolationAuthDisabledError refuses strict isolation on a node whose
// authentication is disabled. TenantID names the tenant whose own policy is
// strict; it is empty when the refused policy is the cluster floor. Op names
// where the refusal was made: "create", "update", "floor" or "boot".
type StrictIsolationAuthDisabledError struct {
	TenantID string
	Op       string
}

// Error implements error.
func (e *StrictIsolationAuthDisabledError) Error() string {
	if e.TenantID == "" {
		return fmt.Sprintf("tenant isolation: %s: a strict cluster isolation floor is refused on a node with authentication disabled", e.Op)
	}
	return fmt.Sprintf("tenant isolation: %s: tenant %q: strict isolation is refused on a node with authentication disabled", e.Op, e.TenantID)
}

// AuthPosture is implemented by a tenant service that knows whether its
// node runs with authentication disabled (WithAuthenticationDisabled).
type AuthPosture interface {
	// AuthenticationDisabled reports whether the node runs with
	// authentication disabled.
	AuthenticationDisabled() bool
}

// AuthPostureWiring is implemented by the no-seal tenant service, which
// takes its authentication posture after construction rather than as an
// option.
type AuthPostureWiring interface {
	SetAuthenticationDisabled(disabled bool)
}

// authPosture holds whether the node runs with authentication disabled. The
// zero value is a node with authentication enabled: the composer
// (pkg/server/lifecycle) sets it from the node's configuration.
type authPosture struct {
	authDisabled bool
}

// AuthenticationDisabled reports whether the node runs with authentication
// disabled.
func (p authPosture) AuthenticationDisabled() bool { return p.authDisabled }

// SetAuthenticationDisabled sets the posture on a service built without
// options (NewKVTenantService); see WithAuthenticationDisabled.
func (p *authPosture) SetAuthenticationDisabled(disabled bool) { p.authDisabled = disabled }

var (
	_ AuthPosture       = (*TenantService)(nil)
	_ AuthPosture       = (*kvTenantService)(nil)
	_ AuthPostureWiring = (*kvTenantService)(nil)
)

// WithAuthenticationDisabled marks the service's node as running with
// authentication disabled: an explicit strict tenant policy is then refused
// at create and update with *StrictIsolationAuthDisabledError.
func WithAuthenticationDisabled() TenantServiceOption {
	return func(s *TenantService) { s.authDisabled = true }
}

// refuseStrictPolicyWithoutAuth refuses policy p for tenantID when it is
// strict and the node runs with authentication disabled.
func (p authPosture) refuseStrictPolicyWithoutAuth(op, tenantID string, policy TenantIsolationPolicy) error {
	if p.authDisabled && policy == TenantIsolationPolicyStrict {
		return &StrictIsolationAuthDisabledError{TenantID: tenantID, Op: op}
	}
	return nil
}

// clusterFloorSetter is the floor write of a tenant service.
type clusterFloorSetter interface {
	SetClusterIsolationPolicy(ctx context.Context, next ClusterIsolationPolicy) error
}

// SetClusterIsolationPolicyVerb is the cluster.IsolationPolicy set verb of
// every transport: it refuses a strict floor with
// *StrictIsolationAuthDisabledError when svc's node runs with authentication
// disabled, and otherwise sets the floor through svc. The floor a node
// applies itself at boot does not go through the verb.
func SetClusterIsolationPolicyVerb(ctx context.Context, svc clusterFloorSetter, next ClusterIsolationPolicy) error {
	if next == ClusterIsolationPolicyStrict {
		if p, ok := svc.(AuthPosture); ok && p.AuthenticationDisabled() {
			return &StrictIsolationAuthDisabledError{Op: "floor"}
		}
	}
	return svc.SetClusterIsolationPolicy(ctx, next)
}

// strictTenantLister lists every tenant record of a tenant service.
type strictTenantLister interface {
	AuthPosture
	floorTenants(ctx context.Context) ([]TenantInfo, error)
}

// RefuseStrictTenantsWithoutAuth is the boot check of a node: when svc's node
// runs with authentication disabled, a persisted tenant whose EFFECTIVE
// policy is strict -- its own policy is strict, or it inherits a strict
// cluster floor -- refuses the start with *StrictIsolationAuthDisabledError.
// A tenant list or a cluster floor that cannot be read refuses it too. A node with
// authentication enabled, or a service that holds no tenant registry, passes.
func RefuseStrictTenantsWithoutAuth(ctx context.Context, svc any) error {
	lister, ok := svc.(strictTenantLister)
	if !ok || !lister.AuthenticationDisabled() {
		return nil
	}
	tenants, err := lister.floorTenants(ctx)
	if err != nil {
		return fmt.Errorf("tenant isolation: boot: listing tenants for strict policies on a node with authentication disabled: %w", err)
	}
	if len(tenants) == 0 {
		return nil
	}
	floor := ClusterIsolationPolicyOperatorAccess
	if reader, ok := svc.(ClusterIsolationPolicyReader); ok {
		if floor, err = reader.ClusterIsolationPolicy(ctx); err != nil {
			return fmt.Errorf("tenant isolation: boot: reading the cluster isolation floor on a node with authentication disabled: %w", err)
		}
	}
	for i := range tenants {
		// The system tenant is the platform's own: on a node with
		// authentication disabled every caller already acts as the
		// operator, so it is not a tenant whose records the floor keeps
		// from that caller. An explicit strict policy on it still refuses.
		policy := EffectiveIsolationPolicy(floor, tenants[i].IsolationPolicy)
		if tenantid.IsSystem(tenants[i].ID) {
			policy = EffectiveIsolationPolicy(ClusterIsolationPolicyOperatorAccess, tenants[i].IsolationPolicy)
		}
		if policy == ClusterIsolationPolicyStrict {
			return &StrictIsolationAuthDisabledError{TenantID: tenants[i].ID, Op: "boot"}
		}
	}
	return nil
}
