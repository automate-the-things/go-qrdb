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
