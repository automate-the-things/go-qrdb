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

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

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
