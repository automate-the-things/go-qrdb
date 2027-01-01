//go:build qrdb_vector

// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package lifecycle_test

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestVectorDimensionLimit_HoldsInEveryDatabase: the services a transport
// resolves for a tenant's databases hold its vector_dims limit, and a
// namespace with fewer dimensions than that uses none of it up.
func TestVectorDimensionLimit_HoldsInEveryDatabase(t *testing.T) {
	n := newCollectionQuotaNode(t, &quota.Quotas{MaxDatabases: new(int64(-1)), MaxVectorDims: new(int64(4))})
	mustCreateDB(t, n.ctx, n.Node, "app")
	for _, db := range []string{lifecycle.SystemDatabase, "app"} {
		svc, err := n.reg.VectorService("acme", db)
		if err != nil {
			t.Fatalf("VectorService(%q): %v", db, err)
		}
		create := func(name string, dimension uint32) error {
			_, err := svc.CreateNamespace(n.ctx, &service.CreateNamespaceRequest{Namespace: name, Dimension: dimension})
			return err
		}
		for _, name := range []string{"one", "two"} {
			if err := create(name, 4); err != nil {
				t.Fatalf("create %s at the limit in %q: %v", name, db, err)
			}
		}
		wantExceeded(t, create("wide", 5), quota.ResourceVectorDims)
	}
}
