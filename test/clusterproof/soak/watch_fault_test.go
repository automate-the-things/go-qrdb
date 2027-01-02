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

package soak

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/test/clusterproof/nemesis"
)

// readContainer is a fakeContainer whose state reads the test answers. at is
// the time since the run began.
type readContainer struct {
	*fakeContainer
	read func(ctx context.Context, at time.Duration) (nemesis.ServerState, error)
}

func (c readContainer) State(ctx context.Context) (nemesis.ServerState, error) {
	// A synctest bubble's clock starts here.
	return c.read(ctx, time.Since(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)))
}

// hang answers no read before its context ends, as a stuck ssh would.
func hang(ctx context.Context) (nemesis.ServerState, error) {
	<-ctx.Done()
	return nemesis.ServerState{}, ctx.Err()
}

// windowOf returns the one fault window of o's bundle and its nemesis events.
func windowOf(t *testing.T, o Options) (WindowTiming, []EventRecord) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(o.Bundle, fileNemesis))
	if err != nil {
		t.Fatal(err)
	}
	events, err := decodeEvents(o.Bundle, data)
	if err != nil {
		t.Fatal(err)
	}
	windows := windowTimings(events)
	if len(windows) != 1 {
		t.Fatalf("%d fault windows, want 1", len(windows))
	}
	return windows[0], events
}

func diskFull(t *testing.T) nemesis.Nemesis {
	t.Helper()
	n, err := nemesis.NewDiskFull(nemesis.DiskFullConfig{Path: "/data"})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// TestUnreadNodeGetsNoStoppingFault: the node has exited, and the reads that
// would say so fail while a disk-full fault is due. The fault would explain
// the exit and its heal would clear it, so it is not injected.
func TestUnreadNodeGetsNoStoppingFault(t *testing.T) {
	o, nodes := containerOptions(t, diskFull(t), 5*time.Second, 10*time.Second)
	n1 := nodes["n1"]
	n1.exitAfter, n1.exit = 4900*time.Millisecond, oomExit
	o.Targets["n1"] = readContainer{n1, func(ctx context.Context, at time.Duration) (nemesis.ServerState, error) {
		if at > 4500*time.Millisecond && at < 12*time.Second {
			return nemesis.ServerState{}, errors.New("i/o timeout")
		}
		return n1.State(ctx)
	}}
	v := run(t, o)
	if len(v.Exits) != 1 || v.Exits[0].Node != "n1" || !v.Exits[0].OOMKilled {
		t.Fatalf("exits = %+v, want n1's memory kill; reasons %q", v.Exits, v.Reasons)
	}
	if n1.state.Running {
		t.Fatal("n1 was restarted after its exit")
	}
	if !hasReason(v, "nemesis check of disk-full failed: soak: node n1 is not known to run") || !hasReason(v, "i/o timeout") {
		t.Fatalf("reasons %q do not say why the fault was not injected", v.Reasons)
	}
}

// TestReadsBeforeAFaultAreNotItsOwn: the reads end before the window's start
// is taken, they run side by side, and one failed read is repeated.
func TestReadsBeforeAFaultAreNotItsOwn(t *testing.T) {
	const start, length, slow = 5 * time.Second, 30 * time.Second, 3 * time.Second
	o, nodes := containerOptions(t, nemesis.Kill(), start, length)
	s, err := nemesis.FixedSchedule(42, nemesis.Window{Nemesis: "kill", Targets: []string{"n1", "n2", "n3"}, Start: start, Length: length})
	if err != nil {
		t.Fatal(err)
	}
	o.Schedule = s
	for name, n := range nodes {
		o.Targets[name] = readContainer{n, func(ctx context.Context, at time.Duration) (nemesis.ServerState, error) {
			if at >= start && at < start+slow {
				if name == "n2" && at == start {
					return nemesis.ServerState{}, errors.New("i/o timeout")
				}
				time.Sleep(slow)
			}
			return n.State(ctx)
		}}
	}
	if v := run(t, o); v.Outcome != OutcomeProven {
		t.Fatalf("%s, reasons %q, want proven", v.Outcome, v.Reasons)
	}
	w, events := windowOf(t, o)
	if from, to := int64(start+slow), int64(start+slow+time.Second); w.StartNS < from || w.InjectNS > to {
		t.Fatalf("the fault went in from %v to %v, want between %v and %v, after reads side by side",
			time.Duration(w.StartNS), time.Duration(w.InjectNS), time.Duration(from), time.Duration(to))
	}
	i := slices.IndexFunc(events, func(e EventRecord) bool { return e.Op == "check" })
	if i < 0 || events[i].Phase != nemesis.PhaseInvoke || events[i].TimeNS != int64(start) ||
		events[i+1].Op != "check" || events[i+1].Phase != nemesis.PhaseOK {
		t.Fatalf("events = %+v, want the reads from %v recorded as a check", events, start)
	}
}

// TestSpentWindowIsNotExercised: reads that leave a fault too little of its
// window do not let it count.
func TestSpentWindowIsNotExercised(t *testing.T) {
	fault := &fakeNemesis{}
	o, nodes := containerOptions(t, fault, 5*time.Second, 10*time.Second)
	n1 := nodes["n1"]
	o.Targets["n1"] = readContainer{n1, func(ctx context.Context, at time.Duration) (nemesis.ServerState, error) {
		if at == 5*time.Second {
			time.Sleep(8 * time.Second) // it does not heed its context
		}
		return n1.State(ctx)
	}}
	v := run(t, o)
	if v.Outcome != OutcomeInvalid || !hasReason(v, "2s of its 10s left") || !hasReason(v, "the nemesis never injected a fault") {
		t.Fatalf("%s, reasons %q, want a window that was not exercised", v.Outcome, v.Reasons)
	}
}

// TestLastSweepKeepsTheDeadline: the last reads get a share of the post-run
// deadline, no more, and the bundle is written when they do not answer.
func TestLastSweepKeepsTheDeadline(t *testing.T) {
	const post, hangs = 8 * time.Second, 6500 * time.Millisecond
	const inconclusive = "node n2: the last read of its state was inconclusive: "
	setup := func(t *testing.T) (Options, map[string]*fakeContainer) {
		o, nodes := containerOptions(t, &fakeNemesis{}, time.Second, time.Second)
		o.PostTimeout = post
		n2 := nodes["n2"]
		o.Targets["n2"] = readContainer{n2, func(ctx context.Context, at time.Duration) (nemesis.ServerState, error) {
			if at > hangs {
				return hang(ctx)
			}
			return n2.State(ctx)
		}}
		return o, nodes
	}
	t.Run("full run", func(t *testing.T) {
		o, _ := setup(t)
		o.Duration = 7 * time.Second
		v, elapsed := runElapsed(t, o)
		if limit := o.Duration + post + time.Second; elapsed > limit {
			t.Errorf("the run took %v, want at most %v", elapsed, limit)
		}
		if v.Outcome != OutcomeInvalid || !hasReason(v, inconclusive) {
			t.Errorf("%s, reasons %q, want the last read inconclusive", v.Outcome, v.Reasons)
		}
	})
	t.Run("ended early", func(t *testing.T) {
		o, nodes := setup(t)
		nodes["n3"].exitAfter, nodes["n3"].exit = 7*time.Second, oomExit
		v, elapsed := runElapsed(t, o)
		if limit := 8*time.Second + post + time.Second; elapsed > limit {
			t.Errorf("the run took %v, want at most %v", elapsed, limit)
		}
		if len(v.Exits) != 1 || v.Exits[0].Node != "n3" || !hasReason(v, inconclusive) {
			t.Errorf("exits %+v, reasons %q, want n3's exit and n2's last read inconclusive", v.Exits, v.Reasons)
		}
	})
	t.Run("after a stalled check", func(t *testing.T) {
		o, nodes := containerOptions(t, &fakeNemesis{}, time.Second, time.Second)
		o.Duration, o.PostTimeout, o.RecoveryTimeout = 5*time.Second, post, time.Minute
		o.Replicas = stallReplicas{}
		// While the check stalls no poll is answered, so only the last read
		// can see the exit, and only in the time the check has left it.
		n2 := nodes["n2"]
		o.Targets["n2"] = readContainer{n2, func(ctx context.Context, at time.Duration) (nemesis.ServerState, error) {
			switch {
			case at < o.Duration:
				return n2.State(ctx)
			case at >= o.Duration+post*3/4 && at < o.Duration+post:
				return oomExit, ctx.Err()
			}
			return hang(ctx)
		}}
		v, elapsed := runElapsed(t, o)
		if limit := o.Duration + post + time.Second; elapsed > limit {
			t.Errorf("the run took %v, want at most %v", elapsed, limit)
		}
		if len(v.Exits) != 1 || v.Exits[0].Node != "n2" {
			t.Errorf("exits %+v, reasons %q, want n2's", v.Exits, v.Reasons)
		}
	})
}
