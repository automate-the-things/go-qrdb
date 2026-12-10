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

package bootstrap

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantadmin"
)

// withPendingAdmins completes deps for a cert-mode provisioning of a tenant
// of the default (barrier) type. Every tenant's identity records sit behind
// its own barrier (row 1729), so cert-mode provisioning records the admin
// as pending: it needs a pending-admin store, and the admin's CSR is signed
// by the cluster CA (PendingAdminSigner), the tenant's own being sealed.
// A test's Signer becomes that signer unless the test set one already, and
// the pending admin and SO stores are fresh in-memory ones unless the test
// set its own.
func withPendingAdmins(deps Dependencies) Dependencies {
	if deps.PendingAdminSigner == nil && deps.Signer != nil {
		deps.PendingAdminSigner = deps.Signer
	}
	if deps.PendingAdmins == nil {
		deps.PendingAdmins = tenantadmin.NewKVStore(kvstore.NewMemoryKVStore())
	}
	if deps.PendingSOs == nil {
		deps.PendingSOs = tenantadmin.NewSOKVStore(kvstore.NewMemoryKVStore())
	}
	return deps
}

// provisionAndComplete provisions a cert-mode tenant and then completes its
// pending admin as the tenant's barrier-ready hook does, so a test sees the
// roles, account and binding the two steps make together. It returns the
// provisioning's result and the first error of either step.
func provisionAndComplete(ctx context.Context, cfg TenantProvisionConfig, deps Dependencies) (*TenantProvisionResult, error) {
	result, err := ProvisionTenant(ctx, cfg, deps)
	if err != nil {
		return result, err
	}
	if _, err := CompletePendingTenantAdmin(tenant.WithTenantID(ctx, cfg.TenantID), cfg.TenantID, deps); err != nil {
		return result, err
	}
	return result, nil
}
