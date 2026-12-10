// Copyright (c) 2025 Jeremy Hahn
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
	"io"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// floorLookup is a tenant lookup that also reads the cluster isolation
// floor, as the long-lived lookup of a node's tenant service does.
type floorLookup struct {
	floor tenant.ClusterIsolationPolicy
}

func (f *floorLookup) GetTenant(context.Context, string) (*tenant.TenantInfo, error) {
	return nil, errors.New("not used")
}

func (f *floorLookup) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	return f.floor, nil
}

// TestTenantVectors_ReadTheClusterIsolationFloor: row 1729 slice 5. A
// barrier tenant's vectors live in its own store (TenantVectors), so that
// store reads the cluster isolation floor the node's vector store reads: a
// namespace create that carries no tenant is refused under a strict floor,
// and allowed under an unset one.
func TestTenantVectors_ReadTheClusterIsolationFloor(t *testing.T) {
	for _, tc := range []struct {
		floor   tenant.ClusterIsolationPolicy
		refused bool
	}{
		{tenant.ClusterIsolationPolicyStrict, true},
		{tenant.ClusterIsolationPolicyUnset, false},
	} {
		t.Run(string(tc.floor)+"floor", func(t *testing.T) {
			opts := tenantVectorServiceOptions(TenantInfraConfig{TenantLookup: &floorLookup{floor: tc.floor}})
			vectors := NewTenantVectors(TenantVectorsConfig{
				Barriers:       homeTestRegistry(t, "acme"),
				DataRoot:       dirDataRoot(t.TempDir()),
				ServiceOptions: opts,
				Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
			})
			t.Cleanup(func() { _ = vectors.CloseAll() })

			_, err := vectors.Service("acme").CreateNamespace(context.Background(),
				&service.CreateNamespaceRequest{Namespace: "emb", Dimension: 2, DistanceMetric: "cosine"})
			var required *service.TenantRequiredError
			if got := errors.As(err, &required); got != tc.refused {
				t.Fatalf("CreateNamespace without a tenant under floor %q: err = %v, want refused = %v", tc.floor, err, tc.refused)
			}
			if !tc.refused && err != nil {
				t.Fatalf("CreateNamespace under floor %q: %v", tc.floor, err)
			}
		})
	}
}
