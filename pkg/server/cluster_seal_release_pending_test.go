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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// stateProbe is a sealed-window probe that reports its seal state directly,
// as the embedded node's listener probe does while its restart release check
// has not admitted it: closed, and not confirmed sealed.
type stateProbe struct{ sealed, unconfirmed bool }

func (p *stateProbe) IsSealed() bool { return p.sealed }

func (p *stateProbe) SealState() (sealed, unconfirmed bool) { return p.sealed, p.unconfirmed }

// TestNodeRefusal_ProbeUnconfirmedWithoutClusterSeal: a node with no cluster
// seal whose probe reports (sealed, unconfirmed) -- an embedded node still
// waiting on its restart release check -- refuses every request with the
// retryable unconfirmed refusal, and serves once the probe opens.
func TestNodeRefusal_ProbeUnconfirmedWithoutClusterSeal(t *testing.T) {
	probe := &stateProbe{sealed: true, unconfirmed: true}
	s := &Server{opts: serverOptions{sealedWindowProbe: probe}}

	if _, ok := errors.AsType[*clusterseal.SealStateUnconfirmedError](s.nodeRefusal()); !ok {
		t.Fatalf("pending node: nodeRefusal = %v, want *clusterseal.SealStateUnconfirmedError", s.nodeRefusal())
	}
	r := newRESTRegistry(nil, nil, tenantid.System, withNodeRefusal(s.nodeRefusal))
	if _, ok := errors.AsType[*clusterseal.SealStateUnconfirmedError](r.StreamRefusal("acme", "default")); !ok {
		t.Fatalf("pending node: StreamRefusal = %v, want *clusterseal.SealStateUnconfirmedError", r.StreamRefusal("acme", "default"))
	}

	probe.sealed, probe.unconfirmed = false, false
	if err := s.nodeRefusal(); err != nil {
		t.Fatalf("admitted node: nodeRefusal = %v, want nil", err)
	}
	if err := r.StreamRefusal("acme", "default"); err != nil {
		t.Fatalf("admitted node: StreamRefusal = %v, want nil", err)
	}
}
