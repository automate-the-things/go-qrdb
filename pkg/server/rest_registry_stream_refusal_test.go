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

package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestRESTRegistry_StreamRefusalNamesEverySealThatKeepsAStreamShut walks the
// reasons a stream on (tenant, database) may not open, re-asked after the
// stream subscribes so a seal landing in between still shuts it: the
// tenant's own barrier sealed on this node, the tenant's cluster seal
// record, this node unable to confirm the seal state, and the node barrier
// sealed. Each gets its typed refusal; an unsealed tenant on a confirmed node
// opens.
func TestRESTRegistry_StreamRefusalNamesEverySealThatKeepsAStreamShut(t *testing.T) {
	svc, reg := newRaftReattachFixture(t)
	ctx := context.Background()
	if _, err := svc.CreateTenant(ctx, "racme", "Acme", tenant.IsolationRaft, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(racme): %v", err)
	}
	cs := newTestClusterSeal()
	r := &restServiceRegistry{barrierReg: reg, clusterSeal: cs, systemTenant: tenantid.System}

	if err := r.StreamRefusal("racme", "app"); err != nil {
		t.Fatalf("StreamRefusal on an unsealed tenant = %v, want nil", err)
	}

	// The tenant's barrier sealed on this node.
	if err := reg.SealTenant("racme"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	var tenantSealed *service.BarrierSealedError
	if err := r.StreamRefusal("racme", "app"); !errors.As(err, &tenantSealed) || tenantSealed.TenantID != "racme" {
		t.Fatalf("StreamRefusal on a locally sealed tenant = %v, want *BarrierSealedError for racme", err)
	}

	// A tenant whose cluster seal record is sealed, though no barrier for it is
	// registered on this node.
	if _, err := cs.Seal(ctx, clusterseal.TenantBarrier("rother"), clusterseal.Principal{Name: "admin"}); err != nil {
		t.Fatalf("cluster Seal(rother): %v", err)
	}
	var recordSealed *service.BarrierSealedError
	if err := r.StreamRefusal("rother", "app"); !errors.As(err, &recordSealed) || recordSealed.TenantID != "rother" {
		t.Fatalf("StreamRefusal on a record-sealed tenant = %v, want *BarrierSealedError for rother", err)
	}

	// This node cannot confirm the seal state: every stream is refused, the
	// system tenant's included.
	cs.setRefusing(true)
	if err := r.StreamRefusal(tenantid.System, "app"); !errors.As(err, new(*clusterseal.SealStateUnconfirmedError)) {
		t.Fatalf("StreamRefusal while unconfirmed = %v, want *SealStateUnconfirmedError", err)
	}
	cs.setRefusing(false)

	// The node barrier itself sealed.
	if err := reg.SystemBarrier().Seal(); err != nil {
		t.Fatalf("system Seal: %v", err)
	}
	var nodeSealed *clusterseal.SealedError
	if err := r.StreamRefusal(tenantid.System, "app"); !errors.As(err, &nodeSealed) || nodeSealed.Barrier != clusterseal.NodeBarrier() {
		t.Fatalf("StreamRefusal with the node barrier sealed = %v, want *SealedError for the node barrier", err)
	}
}

// flagProbe is a SealedWindowProbe a test flips.
type flagProbe struct{ sealed bool }

func (p *flagProbe) IsSealed() bool { return p.sealed }

// TestRESTRegistry_StreamRefusalAsksTheNodeProbe: a listener stream's
// re-check after it subscribed asks the server's sealed-window probe, which a
// node the release check quarantined reports sealed, so a stream that
// subscribes after the quarantine ended every open stream is refused.
func TestRESTRegistry_StreamRefusalAsksTheNodeProbe(t *testing.T) {
	probe := &flagProbe{}
	s := &Server{opts: serverOptions{sealedWindowProbe: probe}}
	r := newRESTRegistry(nil, nil, tenantid.System, withNodeRefusal(s.nodeRefusal))
	if err := r.StreamRefusal("acme", "default"); err != nil {
		t.Fatalf("a serving node refused a stream: %v", err)
	}
	probe.sealed = true
	var sealed *clusterseal.SealedError
	if err := r.StreamRefusal("acme", "default"); !errors.As(err, &sealed) {
		t.Fatalf("a quarantined node's stream: err = %v, want the node's sealed refusal", err)
	}
}
