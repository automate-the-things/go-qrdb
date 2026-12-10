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

package service

import (
	"context"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
)

// TestProvisionTenantHome_PlacesOnExactlyTheServingSet proves a tenant's
// home group is replicated on every node its serving set admits and on no
// other: with two of four nodes admitted the group has RF 2 on those two,
// where RF = cluster size would have been refused.
func TestProvisionTenantHome_PlacesOnExactlyTheServingSet(t *testing.T) {
	nodes := healthyNodes("n1", "n2", "n3", "n4")
	svc, _ := newHomeDatabaseService(t, nodes)
	scheduler, err := placement.NewScheduler(&staticTopology{nodes: nodes},
		placement.WithReplicaFilter(servingSetOnly("n2:1", "n4:1")))
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}
	svc.placementScheduler = scheduler
	if got := scheduler.ServingSize("rt", 9); got != 2 {
		t.Fatalf("ServingSize = %d, want 2", got)
	}

	plan, err := svc.ProvisionTenantHome(context.Background(), "rt")
	if err != nil {
		t.Fatalf("ProvisionTenantHome: %v", err)
	}
	var addrs []string
	for _, r := range plan.Replicas {
		addrs = append(addrs, r.RaftAddr)
	}
	slices.Sort(addrs)
	if plan.RF != 2 || !slices.Equal(addrs, []string{"n2:1", "n4:1"}) {
		t.Fatalf("home group RF %d on %v, want RF 2 on [n2:1 n4:1]", plan.RF, addrs)
	}
}
