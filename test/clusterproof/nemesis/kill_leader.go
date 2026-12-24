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

//go:build clusterproof

package nemesis

import (
	"context"
	"slices"
)

// killLeader narrows a kill to the node that leads when Inject runs.
type killLeader struct {
	kill   Nemesis
	leader func(ctx context.Context) (string, error)
}

var _ Nemesis = (*killLeader)(nil)

// KillLeader is kill aimed at the leader: Inject asks leader which node
// leads, and kills that one of its targets and no other; Heal is kill's, so
// it restarts the node that was killed even when another leads by then. kill
// is [Kill] or, for a cluster whose nodes restart sealed, [KillSealed].
//
// An unknown leader, or one that is not a target, fails the Inject with
// nothing killed: killing some other node would record a leader kill that
// never happened.
func KillLeader(kill Nemesis, leader func(ctx context.Context) (string, error)) Nemesis {
	return &killLeader{kill: kill, leader: leader}
}

func (k *killLeader) Name() string { return "kill-leader" }

func (k *killLeader) Inject(ctx context.Context, targets []Target) error {
	if len(targets) == 0 {
		return ErrNoTargets
	}
	l, err := k.leader(ctx)
	if err != nil {
		return err
	}
	i := slices.IndexFunc(targets, func(t Target) bool { return t.Name() == l })
	if i < 0 {
		return &ConfigError{Field: "kill-leader targets", Reason: "leader " + l + " is not a target"}
	}
	return k.kill.Inject(ctx, targets[i:i+1])
}

func (k *killLeader) Heal(ctx context.Context) error { return k.kill.Heal(ctx) }
