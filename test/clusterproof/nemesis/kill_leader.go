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

var _ Stopper = (*killLeader)(nil)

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

// Stops is kill's: only the node that was killed is held.
func (k *killLeader) Stops(node string) (bool, uint64) {
	if s, ok := k.kill.(Stopper); ok {
		return s.Stops(node)
	}
	return false, 0
}
