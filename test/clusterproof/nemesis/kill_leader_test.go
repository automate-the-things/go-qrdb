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
	"errors"
	"syscall"
	"testing"
)

func TestKillLeader_KillsTheLeaderAndRestartsIt(t *testing.T) {
	restart := []call{{Op: "restart"}}
	for _, tc := range []struct {
		name string
		kill Nemesis
		heal []call
	}{
		{"unsealed", Kill(), restart},
		{"sealed", KillSealed(), append(restart[:1:1], call{Op: "unseal"})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			nodes := []fakeUnsealer{newUnsealer("n1"), newUnsealer("n2"), newUnsealer("n3")}
			var leads int
			k := KillLeader(tc.kill, func(context.Context) (string, error) { return nodes[leads].name, nil })
			if k.Name() != "kill-leader" {
				t.Fatalf("name = %q", k.Name())
			}
			// Each window asks again, so the kill follows the leadership.
			for _, victim := range []int{1, 2, 0} {
				leads = victim
				if err := k.Inject(ctx, targets(nodes...)); err != nil {
					t.Fatal(err)
				}
				for i, n := range nodes {
					var want []call
					if i == victim {
						want = signals(syscall.SIGKILL)
					}
					assertCalls(t, n.fakeTarget, want)
				}
				// Another node leads by the heal; the killed one is restarted.
				leads = (victim + 1) % len(nodes)
				if err := k.Heal(ctx); err != nil {
					t.Fatal(err)
				}
				for i, n := range nodes {
					var want []call
					if i == victim {
						want = tc.heal
					}
					assertCalls(t, n.fakeTarget, want)
				}
				if err := k.Heal(ctx); err != nil {
					t.Fatal(err)
				}
				assertCalls(t, nodes[victim].fakeTarget, nil)
			}
		})
	}
}

func TestKillLeader_RefusesWithoutKilling(t *testing.T) {
	ctx := context.Background()
	leads := func(name string, err error) func(context.Context) (string, error) {
		return func(context.Context) (string, error) { return name, err }
	}
	a, plain := newRestarter("n1"), newFake("n2")
	both := []Target{a, plain}

	if err := KillLeader(Kill(), leads("n1", nil)).Inject(ctx, nil); !errors.Is(err, ErrNoTargets) {
		t.Errorf("no targets: err = %v, want ErrNoTargets", err)
	}
	if err := KillLeader(Kill(), leads("", errBoom)).Inject(ctx, both); !errors.Is(err, errBoom) {
		t.Errorf("unknown leader: err = %v, want errBoom", err)
	}
	err := KillLeader(Kill(), leads("n9", nil)).Inject(ctx, both)
	if _, ok := errors.AsType[*ConfigError](err); !ok {
		t.Errorf("leader outside the targets: err = %v, want a ConfigError", err)
	}
	if err := KillLeader(Kill(), leads("n2", nil)).Inject(ctx, both); !errors.Is(err, ErrUnsupported) {
		t.Errorf("leader that cannot restart: err = %v, want ErrUnsupported", err)
	}
	assertCalls(t, a.fakeTarget, nil)
	assertCalls(t, plain, nil)
}
