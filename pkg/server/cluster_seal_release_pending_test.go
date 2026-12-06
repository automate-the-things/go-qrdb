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
