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

package main

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/test/clusterproof/clockrate"
	"github.com/jeremyhahn/go-qrdb/test/clusterproof/history"
	"github.com/jeremyhahn/go-qrdb/test/clusterproof/ledger"
	"github.com/jeremyhahn/go-qrdb/test/clusterproof/linearizability"
	"github.com/jeremyhahn/go-qrdb/test/clusterproof/soak"
)

func TestConfigureAddsTheLinearizabilityChecker(t *testing.T) {
	var o soak.Options
	if err := configure(&o); err != nil {
		t.Fatalf("configure: %v", err)
	}
	if len(o.Checkers) != 1 {
		t.Fatalf("Checkers = %v, want the linearizability checker alone", o.Checkers)
	}
	if _, ok := o.Checkers[0].(linearizability.Checker); !ok {
		t.Fatalf("Checkers[0] = %T, want linearizability.Checker", o.Checkers[0])
	}
}

func TestConfigureKeepsConfiguredCheckers(t *testing.T) {
	o := soak.Options{Checkers: []history.Checker{ledger.Checker{}}}
	if err := configure(&o); err != nil {
		t.Fatalf("configure: %v", err)
	}
	if len(o.Checkers) != 2 {
		t.Fatalf("Checkers = %v, want the configured checker and the linearizability checker", o.Checkers)
	}
	if _, ok := o.Checkers[0].(ledger.Checker); !ok {
		t.Fatalf("Checkers[0] = %T, want the checker already configured", o.Checkers[0])
	}
}

func TestCommands(t *testing.T) {
	for _, name := range []string{"run", "check", "clock-rate"} {
		if commands[name] == nil {
			t.Errorf("no %q subcommand", name)
		}
	}
}

func TestProofCommandsRefuseArguments(t *testing.T) {
	ran := false
	cmd := proofCommand(func(context.Context, soak.Env) int { ran = true; return 0 })
	if code := cmd(context.Background(), []string{"extra"}); code != soak.ExitInvalid || ran {
		t.Fatalf("exit %d, ran %v", code, ran)
	}
	if code := cmd(context.Background(), nil); code != 0 || !ran {
		t.Fatalf("exit %d, ran %v", code, ran)
	}
}

func TestClockRateRefusesBeforeTouchingTheKernel(t *testing.T) {
	// Neither -check nor -ppm, and no harness boot ID: refused as usage
	// before the kernel is read, let alone changed.
	for _, args := range [][]string{nil, {"-ppm", "-5000"}} {
		if code := commands["clock-rate"](context.Background(), args); code != clockrate.ExitUsage {
			t.Errorf("%q: exit %d, want %d", args, code, clockrate.ExitUsage)
		}
	}
}
