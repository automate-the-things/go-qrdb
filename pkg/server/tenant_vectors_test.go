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

package server

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestTenantVectors_StorePerTenant: each tenant's vectors live in its own
// store under its own data root; one tenant never sees another's namespace,
// closing one tenant's store leaves the other open, and a closed store
// reopens with its data.
func TestTenantVectors_StorePerTenant(t *testing.T) {
	reg := homeTestRegistry(t, "acme", "globex")
	root := t.TempDir()
	_, vectors := newTestHomes(t, reg, root, 4)

	for i, id := range []string{"acme", "globex"} {
		ctx := tenantCtx(id)
		svc := vectors.Service(id)
		if _, err := svc.CreateNamespace(ctx, &service.CreateNamespaceRequest{Namespace: "emb", Dimension: 2, DistanceMetric: "cosine"}); err != nil {
			t.Fatalf("%s CreateNamespace: %v", id, err)
		}
		if _, err := svc.UpsertVector(ctx, &service.UpsertVectorRequest{Namespace: "emb", ID: uint64(10 + i), Vector: []float32{1, float32(i)}}); err != nil {
			t.Fatalf("%s UpsertVector: %v", id, err)
		}
	}
	if !vectors.Open("acme") || !vectors.Open("globex") || vectors.OpenCount() != 2 {
		t.Fatalf("open stores = %d (acme %v, globex %v), want both", vectors.OpenCount(), vectors.Open("acme"), vectors.Open("globex"))
	}

	// Each tenant sees its own vector and not the other's.
	for i, id := range []string{"acme", "globex"} {
		ctx := tenantCtx(id)
		own, err := vectors.Service(id).GetVector(ctx, &service.GetVectorRequest{Namespace: "emb", ID: uint64(10 + i)})
		if err != nil || !own.Found {
			t.Fatalf("%s GetVector(own) = %+v, %v", id, own, err)
		}
		other, err := vectors.Service(id).GetVector(ctx, &service.GetVectorRequest{Namespace: "emb", ID: uint64(11 - i)})
		if err == nil && other.Found {
			t.Fatalf("%s sees the other tenant's vector %d", id, 11-i)
		}
	}

	// Each store is a separate directory under its tenant's data root.
	for _, id := range []string{"acme", "globex"} {
		dir := filepath.Join(root, id, "vector")
		n := 0
		if err := filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
			if err == nil && !d.IsDir() {
				n++
			}
			return err
		}); err != nil || n == 0 {
			t.Fatalf("%s vector store at %s: %d files, %v", id, dir, n, err)
		}
	}

	// Closing one tenant's store leaves the other open.
	if err := vectors.Close("acme"); err != nil {
		t.Fatalf("Close(acme): %v", err)
	}
	if vectors.Open("acme") || !vectors.Open("globex") {
		t.Fatalf("after Close(acme): acme open %v, globex open %v", vectors.Open("acme"), vectors.Open("globex"))
	}
	got, err := vectors.Service("globex").GetVector(tenantCtx("globex"), &service.GetVectorRequest{Namespace: "emb", ID: 11})
	if err != nil || !got.Found {
		t.Fatalf("globex GetVector after Close(acme) = %+v, %v", got, err)
	}

	// The closed store reopens with its data.
	got, err = vectors.Service("acme").GetVector(tenantCtx("acme"), &service.GetVectorRequest{Namespace: "emb", ID: 10, IncludeVector: true})
	if err != nil || !got.Found || len(got.Vector) != 2 {
		t.Fatalf("acme GetVector after reopen = %+v, %v", got, err)
	}

	// CloseAll closes every store; the directories stay.
	if err := vectors.CloseAll(); err != nil {
		t.Fatalf("CloseAll: %v", err)
	}
	if vectors.OpenCount() != 0 {
		t.Fatalf("%d stores open after CloseAll", vectors.OpenCount())
	}
	if _, err := os.Stat(filepath.Join(root, "acme", "vector")); err != nil {
		t.Fatalf("acme vector dir after CloseAll: %v", err)
	}
}
