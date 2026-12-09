// Copyright 2026 Jeremy Hahn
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

package lifecycle

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// SharedTenantDataError is returned when a node's data directory still
// holds a tenant record without an isolated store. Row 1729 removes the
// shared-store (prefix) tenant type and ruling 1881 rules out any
// migration: the node is wiped.
type SharedTenantDataError struct {
	TenantID      string
	IsolationType tenant.IsolationType
}

func (e *SharedTenantDataError) Error() string {
	return fmt.Sprintf("node refuses to start: its data directory holds tenant %q of isolation type %q, "+
		"which has no isolated store; there is no migration of shared-store tenants (ruling 1881): "+
		"wipe the node's data directory and start it again", e.TenantID, e.IsolationType)
}

// RefuseSharedTenantData is the boot check of row 1729: it returns
// *SharedTenantDataError for the first tenant record that
// tenant.RefusesSharedStore refuses. strict is whether the node wants the
// strict floor (FIPS 140-3 mode forces it); a floor already stored strict
// counts too. A tenant list that cannot be read within wait is an error
// when strict, and is logged otherwise: tenant admission still refuses
// every new tenant without an isolated store.
func RefuseSharedTenantData(ctx context.Context, svc tenant.TenantServicer, strict bool, wait time.Duration) error {
	if svc == nil {
		return nil
	}
	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	if !strict {
		if reader, ok := svc.(tenant.ClusterIsolationPolicyReader); ok {
			if floor, err := reader.ClusterIsolationPolicy(waitCtx); err == nil {
				strict = floor == tenant.ClusterIsolationPolicyStrict
			}
		}
	}
	tenants, err := listTenantsWithin(waitCtx, svc)
	if err != nil {
		if strict {
			return fmt.Errorf("node refuses to start: cannot read the tenant list to check for shared-store tenant data: %w", err)
		}
		slog.Warn("shared-store tenant data check skipped: the tenant list cannot be read", slog.Any("error", err))
		return nil
	}
	for i := range tenants {
		info := &tenants[i]
		if tenant.RefusesSharedStore(info.ID, info.EffectiveIsolationType(), strict) {
			return &SharedTenantDataError{TenantID: info.ID, IsolationType: info.EffectiveIsolationType()}
		}
	}
	return nil
}

// listTenantsWithin lists svc's tenants, retrying every isolationFloorRetry
// until ctx ends; it returns the last error when no read succeeds.
func listTenantsWithin(ctx context.Context, svc tenant.TenantServicer) ([]tenant.TenantInfo, error) {
	for {
		tenants, err := svc.ListTenants(ctx)
		if err == nil {
			return tenants, nil
		}
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(isolationFloorRetry):
		}
	}
}
