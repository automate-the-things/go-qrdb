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
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

func TestSQLDateGate_ActiveWithoutACluster(t *testing.T) {
	for name, host := range map[string]service.Host{"no host": nil, "standalone": newStandaloneHost()} {
		if gate := sqlDateGate(host); gate.Active != nil || gate.Await != nil {
			t.Errorf("%s: gate = %+v, want the zero gate (active)", name, gate)
		}
	}
}

func TestSQLDateGate_InactiveOnAnUngatedCluster(t *testing.T) {
	gate := sqlDateGate(&membershipHost{})
	if gate.Active() {
		t.Fatal("microsecond dates active on a cluster that gates no features, want the previous format")
	}
	if gate.Await != nil {
		t.Fatal("a cluster that gates no features has no activation to wait for")
	}
}

func TestSQLDateGate_FollowsTheGate(t *testing.T) {
	before := sqlDateGate(gatedHost{enabled: map[feature.Feature]bool{featuregate.TenantUndo: true}})
	if before.Active() {
		t.Fatalf("microsecond dates active before %s is, want the previous format", featuregate.SQLDateMicroseconds)
	}
	if before.Await != nil {
		t.Fatal("a host that cannot wait was given a wait")
	}
	after := sqlDateGate(gatedHost{enabled: map[feature.Feature]bool{featuregate.SQLDateMicroseconds: true}})
	if !after.Active() {
		t.Fatalf("microsecond dates inactive after %s activated", featuregate.SQLDateMicroseconds)
	}
}

// awaitingHost is a gated host that also waits for an activation.
type awaitingHost struct {
	gatedHost
	await func(ctx context.Context, f feature.Feature) (bool, error)
}

func (h awaitingHost) AwaitFeature(ctx context.Context, f feature.Feature) (bool, error) {
	return h.await(ctx, f)
}

func TestSQLDateGate_WaitsOnTheHost(t *testing.T) {
	errHost := errors.New("host answer")
	var asked feature.Feature
	gate := sqlDateGate(awaitingHost{await: func(ctx context.Context, f feature.Feature) (bool, error) {
		asked = f
		return true, errors.Join(errHost, ctx.Err())
	}})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	active, err := gate.Await(ctx)
	if !active || !errors.Is(err, errHost) || !errors.Is(err, context.Canceled) {
		t.Fatalf("Await = %v, %v, want the host's answer under the caller's context", active, err)
	}
	if asked != featuregate.SQLDateMicroseconds {
		t.Fatalf("waited for %q, want %q", asked, featuregate.SQLDateMicroseconds)
	}
}

// TestNode_DatabaseServicesCarryTheDateGate proves the bundle the registry
// builds every TableService from carries the node's gate.
func TestNode_DatabaseServicesCarryTheDateGate(t *testing.T) {
	n := &Node{sqlDateMicroseconds: service.TableLayoutGate{Active: func() bool { return false }}}
	if gate := n.DatabaseServices(SystemDatabase, 0).SQLDateMicroseconds; gate.Active == nil || gate.Active() {
		t.Fatal("the node's gate did not reach its DatabaseServices")
	}
}
