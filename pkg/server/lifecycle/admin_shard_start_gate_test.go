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

package lifecycle_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/server/internal/shardstart"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// sealingPauser is a node's shard pauser whose seal has begun: it refuses
// every shard start with errStartSealed.
type sealingPauser struct{ asked int }

var errStartSealed = errors.New("node sealing")

func (p *sealingPauser) PauseShards(context.Context) (uint64, error) { return 0, nil }

func (p *sealingPauser) AbortPause(context.Context, uint64) {}

func (p *sealingPauser) beginStart() (func(), error) {
	p.asked++
	return nil, errStartSealed
}

// init registers sealingPauser's start gate the way pkg/server registers
// *server.ShardPauser's, so BuildServices finds it through shardstart.
func init() {
	shardstart.Register(func(pauser any) (shardstart.Gate, bool) {
		p, ok := pauser.(*sealingPauser)
		if !ok {
			return nil, false
		}
		return p.beginStart, true
	})
}

// TestBuildServices_AdminShardStartPassesTheShardPauserGate: the admin
// service a raft composer builds starts shards through the node's shard
// pauser, so a start a node seal has begun to pause is refused, not run
// behind the pause.
func TestBuildServices_AdminShardStartPassesTheShardPauserGate(t *testing.T) {
	eng, err := engine.NewMVCCEngine(memory.NewStorage())
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	pauser := &sealingPauser{}
	node, err := lifecycle.BuildServices(context.Background(), lifecycle.Infra{
		Host:                host,
		WatchHub:            hub,
		DataDir:             t.TempDir(),
		ShardPauser:         pauser,
		StateMachineFactory: func(uint64, uint64) any { return nil },
	})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	t.Cleanup(func() { _ = node.Stop(context.Background()) })

	err = node.Admin.StartShard(context.Background(), &service.StartShardRequest{
		ShardID: 7, ReplicaID: 1, Members: map[uint64]string{1: "127.0.0.1:9100"},
	})
	if !errors.Is(err, errStartSealed) || pauser.asked != 1 {
		t.Fatalf("StartShard = %v after %d gate calls; want the pauser's refusal", err, pauser.asked)
	}
}
