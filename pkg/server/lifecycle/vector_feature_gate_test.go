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
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// manhattanFlat is a create whose namespace record carries the Manhattan
// metric value, which waits for the vector-manhattan cluster feature.
func manhattanFlat() *service.CreateNamespaceRequest {
	return &service.CreateNamespaceRequest{
		Namespace: "gated", Dimension: 2, DistanceMetric: "manhattan", IndexType: "flat",
	}
}

// ivfPQ is a create whose namespace record carries the IVF_PQ index type,
// which waits for the vector-ivf-pq cluster feature.
func ivfPQ() *service.CreateNamespaceRequest {
	return &service.CreateNamespaceRequest{Namespace: "coded", Dimension: 8, IndexType: "ivf_pq"}
}

// The vector store is node-local, so the built vector service reads the
// cluster's feature gates from the host: on a host whose groups can hold
// other binaries, a Manhattan FLAT namespace is refused until
// vector-manhattan is activated, and an IVF_PQ one until vector-ivf-pq is.
func TestBuildServices_VectorNamespacesAreGatedOnTheHost(t *testing.T) {
	host := unactivatedHost{LocalBackend: newLocalHost()}
	t.Cleanup(func() { _ = host.Close() })
	node, _ := buildRoutedIAMNodeOn(t, host)

	_, err := node.Vector.CreateNamespace(context.Background(), manhattanFlat())
	var notActive *service.VectorMetricNotActiveError
	if !errors.As(err, &notActive) || notActive.Feature != featuregate.VectorManhattan {
		t.Fatalf("CreateNamespace(manhattan, flat) before activation = %v, want VectorMetricNotActiveError(%s)", err, featuregate.VectorManhattan)
	}

	_, err = node.Vector.CreateNamespace(context.Background(), ivfPQ())
	if !errors.As(err, &notActive) || notActive.Feature != featuregate.VectorIVFPQ {
		t.Fatalf("CreateNamespace(ivf_pq) before activation = %v, want VectorMetricNotActiveError(%s)", err, featuregate.VectorIVFPQ)
	}
}

// A standalone node holds only this binary and gates nothing: the same
// namespaces are created.
func TestBuildServices_StandaloneVectorNamespacesAreNotGated(t *testing.T) {
	node, _ := buildRoutedIAMNode(t)

	for _, req := range []*service.CreateNamespaceRequest{manhattanFlat(), ivfPQ()} {
		if _, err := node.Vector.CreateNamespace(context.Background(), req); err != nil {
			t.Fatalf("CreateNamespace(%s, %s) on a standalone node: %v", req.DistanceMetric, req.IndexType, err)
		}
	}
}
