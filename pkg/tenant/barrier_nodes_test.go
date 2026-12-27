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

package tenant

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal/clustersealtest"
)

// fixedBarrierNodes is a BarrierNodeSource answering every tenant with the
// same nodes, or err.
type fixedBarrierNodes struct {
	nodes []BarrierNode
	err   error
	asked []string
}

func (f *fixedBarrierNodes) BarrierNodes(_ context.Context, tenantID string) ([]BarrierNode, error) {
	f.asked = append(f.asked, tenantID)
	return f.nodes, f.err
}

var threeBarrierNodes = []BarrierNode{
	{Node: "n1:1", Endpoints: map[string]string{"rest": "n1:2"}},
	{Node: "n2:1", Endpoints: map[string]string{"rest": "n2:2"}},
	{Node: "n3:1"},
}

// TestTenantBarrierStatus_ListsServingNodes pins that both shapes of status
// -- a registered barrier and one not registered on this node yet -- carry
// the nodes a client fans a barrier init out to, read for the tenant asked.
func TestTenantBarrierStatus_ListsServingNodes(t *testing.T) {
	svc, _ := newClusterTenant(t, clustersealtest.New(true), "acme")
	source := &fixedBarrierNodes{nodes: threeBarrierNodes}
	svc.SetBarrierNodeSource(source)
	st, err := svc.TenantBarrierStatus(ownerCtx("acme"), "acme")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(st.Nodes, threeBarrierNodes) {
		t.Fatalf("registered barrier Nodes = %+v, want %+v", st.Nodes, threeBarrierNodes)
	}

	bare, _ := newTestService(t)
	if _, err := bare.CreateTenant(context.Background(), "bare", "Bare", "", testFirstAdmin()); err != nil {
		t.Fatal(err)
	}
	bare.SetBarrierNodeSource(source)
	st, err = bare.TenantBarrierStatus(ownerCtx("bare"), "bare")
	if err != nil {
		t.Fatal(err)
	}
	if st.Initialized || !reflect.DeepEqual(st.Nodes, threeBarrierNodes) {
		t.Fatalf("unregistered barrier status = %+v, want uninitialized with the serving nodes", st)
	}
	if want := []string{"acme", "bare"}; !reflect.DeepEqual(source.asked, want) {
		t.Fatalf("source asked for %v, want %v", source.asked, want)
	}
}

// TestTenantBarrierStatus_ServingNodesUnreadableOrUnwired pins that the node
// list is not the barrier's own state: a source that fails leaves it out and
// the status still answers, and a service with no source lists none.
func TestTenantBarrierStatus_ServingNodesUnreadableOrUnwired(t *testing.T) {
	svc, _ := newClusterTenant(t, clustersealtest.New(true), "acme")
	st, err := svc.TenantBarrierStatus(ownerCtx("acme"), "acme")
	if err != nil {
		t.Fatal(err)
	}
	if st.Nodes != nil {
		t.Fatalf("unwired Nodes = %+v, want none", st.Nodes)
	}
	if st.NodesUnreadable {
		t.Fatal("unwired source reported NodesUnreadable; a standalone barrier has a known serving set")
	}

	svc.SetBarrierNodeSource(&fixedBarrierNodes{nodes: threeBarrierNodes, err: errors.New("placements unreadable")})
	st, err = svc.TenantBarrierStatus(ownerCtx("acme"), "acme")
	if err != nil {
		t.Fatalf("status failed on an unreadable node list: %v", err)
	}
	if st.Nodes != nil {
		t.Fatalf("Nodes = %+v from a failing source, want none", st.Nodes)
	}
	if !st.NodesUnreadable {
		t.Fatal("NodesUnreadable = false from a failing source, want true")
	}
}
