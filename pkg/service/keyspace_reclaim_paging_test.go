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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestKeyspaceReclaim_DropReclaimsMoreThan100Namespaces drops a database
// holding more vector namespaces than one listing page, through the real
// vector service over the tenant's home store. Every namespace of the
// dropped database must go, and the namespace of another database (which
// sorts first, on the first page) must stay.
func TestKeyspaceReclaim_DropReclaimsMoreThan100Namespaces(t *testing.T) {
	homes := newFakeVectorHomes()
	vecSvc, _ := newHomedVectorService(t, homes)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	kept := tenant.ComposeNamespace("acme", "ledger") + "docs"
	dropped := tenant.ComposeNamespace("acme", "reports")
	create := func(name string) {
		_, err := vecSvc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: name, Dimension: 2, DistanceMetric: "cosine", IndexType: "FLAT"})
		require.NoError(t, err)
	}
	create(kept)
	const n = 205
	for i := 0; i < n; i++ {
		create(fmt.Sprintf("%sdocs%03d", dropped, i))
	}

	reclaimer := NewKeyspaceReclaimService(ReclaimTarget{KV: newMemoryKVSvc(), Vector: vecSvc})
	require.NoError(t, fenceThenReclaim(ctx, reclaimer, "acme", "reports", ""))

	list, err := vecSvc.ListNamespaces(ctx, &ListNamespacesRequest{Limit: 1000})
	require.NoError(t, err)
	left := make([]string, 0, len(list.Namespaces))
	for _, info := range list.Namespaces {
		left = append(left, info.Namespace)
	}
	require.Equal(t, []string{kept}, left, "the drop leaves every namespace of the dropped database gone and the other database's kept")
}
