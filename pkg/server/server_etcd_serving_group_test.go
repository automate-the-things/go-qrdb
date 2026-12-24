// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build qrdb_etcd

package server

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// placedRegistry reports one placement for every (tenant, database) pair, or
// fails the lookup with err.
type placedRegistry struct {
	service.Registry
	placement     service.StorePlacement
	err           error
	tenant, named string
}

func (r *placedRegistry) storePlacement(tenantID, db string) (service.StorePlacement, error) {
	r.tenant, r.named = tenantID, db
	return r.placement, r.err
}

func TestEtcdServingGroup_FollowsStorePlacement(t *testing.T) {
	const issued = 1042
	tests := []struct {
		name      string
		placement service.StorePlacement
		want      uint64
	}{
		{"own group of a raft-isolated tenant", service.StorePlacementShard, issued},
		{"shared store whatever the backend", service.StorePlacementShared, shard.ShardKV},
		{"store on one node has no group", service.StorePlacementNode, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reg := &placedRegistry{placement: tt.placement}
			got, err := etcdServingGroup(reg, "acme", "orders", issued)
			if err != nil {
				t.Fatalf("etcdServingGroup: %v", err)
			}
			if got != tt.want {
				t.Errorf("group = %d, want %d", got, tt.want)
			}
			if reg.tenant != "acme" || reg.named != "orders" {
				t.Errorf("resolved (%q, %q), want (acme, orders)", reg.tenant, reg.named)
			}
		})
	}
}

// TestEtcdServingGroup_ReportsTheHomeGroup: a database in a raft home is served
// by the home's group; a standalone home reports the system store's shard.
func TestEtcdServingGroup_ReportsTheHomeGroup(t *testing.T) {
	for name, raft := range map[string]bool{"standalone": false, "raft": true} {
		t.Run(name, func(t *testing.T) {
			n := newHomeNode(t, raft)
			want := uint64(shard.ShardKV)
			if raft {
				want = n.home.ShardID
			}
			got, err := etcdServingGroup(n.registry(), homeTenant, "orders", 0)
			if err != nil || got != want {
				t.Errorf("etcdServingGroup = %d, %v; want %d", got, err, want)
			}
		})
	}
}

// unplacedHome is a registry whose tenants' home group cannot be resolved.
type unplacedHome struct {
	placedRegistry
	groupErr error
}

func (*unplacedHome) inHomeGroup(string) bool            { return true }
func (r *unplacedHome) homeGroup(string) (uint64, error) { return 0, r.groupErr }

// TestEtcdServingGroup_HomeGroupErrorIsReturned: a home group that cannot be
// resolved is an error, never the system store's shard.
func TestEtcdServingGroup_HomeGroupErrorIsReturned(t *testing.T) {
	reg := &unplacedHome{placedRegistry{placement: service.StorePlacementShared}, ErrRaftDatabaseUnknown}
	got, err := etcdServingGroup(reg, "acme", "orders", 1042)
	if !errors.Is(err, ErrRaftDatabaseUnknown) || got != 0 {
		t.Errorf("etcdServingGroup = %d, %v; want ErrRaftDatabaseUnknown", got, err)
	}
}

func TestEtcdServingGroup_ResolveErrorIsReturned(t *testing.T) {
	want := errors.New("tenant barrier sealed")
	got, err := etcdServingGroup(&placedRegistry{err: want}, "acme", "orders", 1042)
	if !errors.Is(err, want) {
		t.Fatalf("err = %v, want %v", err, want)
	}
	if got != 0 {
		t.Errorf("group = %d on error, want 0", got)
	}
}

func TestEtcdServingGroup_RegistryWithoutPlacementNamesNoGroup(t *testing.T) {
	var reg service.Registry
	got, err := etcdServingGroup(reg, "acme", "orders", 1042)
	if err != nil || got != 0 {
		t.Errorf("etcdServingGroup = %d, %v, want 0, nil", got, err)
	}
}
