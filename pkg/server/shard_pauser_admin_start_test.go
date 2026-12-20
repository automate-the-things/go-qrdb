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
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/internal/shardstart"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// adminStartHost is the admin service's host over a fakeShardHost: a shard
// StartShard brings up joins the shards the pauser lists, and onStart runs
// inside the start, before it does.
type adminStartHost struct {
	service.AdminHost
	node    *fakeShardHost
	onStart func()
	started []uint64
}

func (h *adminStartHost) NodeIdentity() string { return "" }

func (h *adminStartHost) StartShard(_ map[uint64]string, _ bool, _ sm.CreateFunc, cfg config.Config) error {
	if h.onStart != nil {
		h.onStart()
	}
	h.started = append(h.started, cfg.ShardID)
	h.node.shards = append(h.node.shards, cfg.ShardID)
	return nil
}

// gatedStartHost holds a start inside the pauser's start gate, as the
// lifecycle composer's admin host does.
type gatedStartHost struct {
	*adminStartHost
	p *ShardPauser
}

func (h *gatedStartHost) StartShard(members map[uint64]string, join bool, create sm.CreateFunc, cfg config.Config) error {
	// The gate lifecycle composes the admin service with: the one
	// shardstart hands it for a *ShardPauser.
	done, err := shardstart.Of(h.p)()
	if err != nil {
		return err
	}
	defer done()
	return h.adminStartHost.StartShard(members, join, create, cfg)
}

func newGatedAdminService(p *ShardPauser, host *adminStartHost) service.AdminServicer {
	return service.NewAdminService(&gatedStartHost{adminStartHost: host, p: p},
		service.WithStateMachineFactory(func(uint64, uint64) any { return nil }))
}

// TestShardPauser_NoAdminShardStartsBetweenThePauseAndTheWipe starts a shard
// through the admin service after a node seal's pause listed its targets
// and before the keys go: the pause would never stop it, so the start is
// refused as sealed, and goes ahead once the node is unsealed.
func TestShardPauser_NoAdminShardStartsBetweenThePauseAndTheWipe(t *testing.T) {
	reg := newEnforcerRegistry(t)
	node := &fakeShardHost{}
	p := newShardPauser(node, reg, nil)
	host := &adminStartHost{node: node}
	svc := newGatedAdminService(p, host)
	ctx := context.Background()
	req := &service.StartShardRequest{ShardID: 7, ReplicaID: 1, Members: map[uint64]string{1: "127.0.0.1:9100"}}

	if _, err := p.PauseShards(ctx); err != nil {
		t.Fatalf("PauseShards: %v", err)
	}
	if err := svc.StartShard(ctx, req); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("StartShard after the pause = %v, want %v", err, seal.ErrSealed)
	}
	if len(host.started) != 0 {
		t.Fatalf("the admin service started %v after the pause", host.started)
	}

	resumeNode(t, reg)
	if err := svc.StartShard(ctx, req); err != nil {
		t.Fatalf("StartShard after the unseal: %v", err)
	}
	if !slices.Equal(host.started, []uint64{7}) {
		t.Fatalf("started %v after the unseal, want [7]", host.started)
	}
}

// TestShardPauser_PauseWaitsForAnAdmittedAdminStart runs a node seal while an
// admin shard start is inside the host: the pause lists the host's shards
// only once the start has registered its shard, so the shard is paused
// before the keys go.
func TestShardPauser_PauseWaitsForAnAdmittedAdminStart(t *testing.T) {
	reg := newEnforcerRegistry(t)
	node := &fakeShardHost{}
	p := newShardPauser(node, reg, nil)
	entered, release := make(chan struct{}), make(chan struct{})
	host := &adminStartHost{node: node, onStart: func() {
		close(entered)
		<-release
	}}
	svc := newGatedAdminService(p, host)

	startErr := make(chan error, 1)
	go func() {
		startErr <- svc.StartShard(context.Background(), &service.StartShardRequest{
			ShardID: 7, ReplicaID: 1, Members: map[uint64]string{1: "127.0.0.1:9100"},
		})
	}()
	<-entered
	sealed := make(chan error, 1)
	go func() { sealed <- service.SealWholeNode(context.Background(), p, reg, nil, nil) }()
	close(release)
	if err := <-startErr; err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	if err := <-sealed; err != nil {
		t.Fatalf("SealWholeNode: %v", err)
	}
	if got := node.sortedPaused(); !slices.Equal(got, []uint64{7}) {
		t.Fatalf("paused %v, want the shard the admin start brought up [7]", got)
	}
}
