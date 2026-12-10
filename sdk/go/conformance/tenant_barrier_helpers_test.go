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

package conformance

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ensureTenantHome opens the tenant's home (catalog and data store) on its
// volume pool through the node's own home router, the same component that
// serves the tenant's requests once its barrier is unsealed.
func ensureTenantHome(ctx context.Context, t *testing.T, n *node.Node, tenantID string) {
	t.Helper()
	router, ok := n.Services().StoreResolver.(tenant.HomeRouter)
	if !ok {
		t.Fatalf("the node's StoreResolver (%T) does not route tenant homes", n.Services().StoreResolver)
	}
	if err := router.EnsureHome(ctx, tenantID); err != nil {
		t.Fatalf("EnsureHome(%s): %v", tenantID, err)
	}
}

// createConfiguredVolumePool creates the volume pool a cell's config names
// ("default") through the node's embedded client, as a system identity
// holding a role that grants volume-pool creation. A barrier tenant
// registers its store on that pool, so it must exist before the first
// CreateTenant (ruling 1897: every tenant is barrier-isolated).
func createConfiguredVolumePool(ctx context.Context, t *testing.T, n *node.Node) {
	t.Helper()
	sysCtx := tenant.WithTenantID(ctx, tenantid.System)
	r, err := n.Services().Role.CreateRole(sysCtx, &role.CreateRoleRequest{
		Name:        "volume-pool-operator",
		TenantID:    tenantid.System,
		Permissions: []permission.Permission{permission.VolumePoolCreate},
	})
	if err != nil {
		t.Fatalf("create volume-pool role: %v", err)
	}
	opCtx := tenant.WithTenantID(auth.WithIdentity(ctx, &auth.Identity{
		Subject:  "volume-pool-operator",
		TenantID: tenantid.System,
		Roles:    []string{r.ID},
	}), tenantid.System)
	if _, err := n.Client().VolumePools().CreatePool(opCtx, &transport.CreateVolumePoolRequest{Name: "default"}); err != nil {
		t.Fatalf("CreatePool(default): %v", err)
	}
}

// unsealTenantBarrier unseals a freshly created barrier tenant through the
// same passphrase path an operator takes (ruling 1897: every tenant is
// barrier-isolated, and a new barrier stays sealed until it is initialised
// and unsealed). Until then the tenant's roles, users and catalog are
// unreachable.
func unsealTenantBarrier(ctx context.Context, t *testing.T, tenants tenant.TenantServicer, tenantID string) {
	t.Helper()
	passphrase := []byte("conformance-" + tenantID + "-barrier-passphrase")
	if _, err := tenants.TenantBarrierInit(ctx, tenantID, passphrase, 0, 0); err != nil {
		t.Fatalf("TenantBarrierInit(%s): %v", tenantID, err)
	}
	st, err := tenants.TenantBarrierStatus(ctx, tenantID)
	if err != nil {
		t.Fatalf("TenantBarrierStatus(%s): %v", tenantID, err)
	}
	if st.Sealed {
		if err := tenants.TenantBarrierUnseal(ctx, tenantID, passphrase); err != nil {
			t.Fatalf("TenantBarrierUnseal(%s): %v", tenantID, err)
		}
	}
}
