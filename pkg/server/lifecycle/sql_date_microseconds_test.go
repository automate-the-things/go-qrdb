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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

func TestSQLDateMicrosecondsActive_ActiveWithoutACluster(t *testing.T) {
	if active := SQLDateMicrosecondsActive(nil); active != nil {
		t.Fatalf("SQLDateMicrosecondsActive(nil) = %v, want nil (active)", active())
	}
	if active := SQLDateMicrosecondsActive(newStandaloneHost()); active != nil {
		t.Fatalf("SQLDateMicrosecondsActive(standalone) = %v, want nil (active)", active())
	}
}

func TestSQLDateMicrosecondsActive_InactiveOnAnUngatedCluster(t *testing.T) {
	if SQLDateMicrosecondsActive(&membershipHost{})() {
		t.Fatal("microsecond dates active on a cluster that gates no features, want the previous format")
	}
}

func TestSQLDateMicrosecondsActive_FollowsTheGate(t *testing.T) {
	before := gatedHost{enabled: map[feature.Feature]bool{featuregate.TenantUndo: true}}
	if SQLDateMicrosecondsActive(before)() {
		t.Fatalf("microsecond dates active before %s is, want the previous format", featuregate.SQLDateMicroseconds)
	}
	after := gatedHost{enabled: map[feature.Feature]bool{featuregate.SQLDateMicroseconds: true}}
	if !SQLDateMicrosecondsActive(after)() {
		t.Fatalf("microsecond dates inactive after %s activated", featuregate.SQLDateMicroseconds)
	}
}

// TestNode_DatabaseServicesCarryTheDateGate proves the bundle the registry
// builds every TableService from carries the node's check.
func TestNode_DatabaseServicesCarryTheDateGate(t *testing.T) {
	n := &Node{sqlDateMicroseconds: func() bool { return false }}
	if active := n.DatabaseServices(SystemDatabase, 0).SQLDateMicroseconds; active == nil || active() {
		t.Fatal("the node's check did not reach its DatabaseServices")
	}
}
