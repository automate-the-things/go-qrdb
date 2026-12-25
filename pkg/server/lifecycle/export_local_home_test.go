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

package lifecycle

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// LocalTenantHomesOf returns n's standalone home opener, nil until
// AttachLocalTenantHomes has run, to the package's external tests
// (lifecycle_test). Node is part of the sdk/go public surface
// (server.LifecycleNode) and no public accessor was granted for the opener
// (ruling 2021), so this exists only in the test binary.
func LocalTenantHomesOf(n *Node) *LocalTenantHomes { return n.localHomes }

// LocalHomeHostOf returns the engine of tenantID's open standalone home on n,
// so an external test can read what the home itself holds.
func LocalHomeHostOf(t *testing.T, n *Node, registry *seal.BarrierRegistry, tenantID string) service.Host {
	t.Helper()
	tb, err := registry.GetTenant(tenantID)
	if err != nil {
		t.Fatalf("GetTenant(%s): %v", tenantID, err)
	}
	h, _, err := n.localHomes.openHome(t.Context(), tb, false)
	if err != nil {
		t.Fatalf("open %s's home: %v", tenantID, err)
	}
	return h.host
}
