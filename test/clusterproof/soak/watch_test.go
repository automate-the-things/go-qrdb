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
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/test/clusterproof/nemesis"
)

// fakeContainer is a node whose server the test, or a kill, stops. exitAfter
// after the first read of its state it exits by itself.
type fakeContainer struct {
	name      string
	exitAfter time.Duration
	exit      nemesis.ServerState
	stateErr  error
	startErr  error

	mu      sync.Mutex
	exitAt  time.Time
	state   nemesis.ServerState
	signals []syscall.Signal
}

var (
	_ nemesis.StateReader = (*fakeContainer)(nil)
	_ nemesis.Restarter   = (*fakeContainer)(nil)
)

func (c *fakeContainer) Name() string { return c.name }

func (c *fakeContainer) Exec(context.Context, []string) ([]byte, error) { return nil, nil }

// step applies the exit that is due. The caller holds the mutex.
func (c *fakeContainer) step() {
	now := time.Now()
	if c.exitAfter > 0 && c.exitAt.IsZero() {
		c.exitAt = now.Add(c.exitAfter)
	}
	if c.state.Running && !c.exitAt.IsZero() && !now.Before(c.exitAt) {
		c.state = c.exit
	}
}

func (c *fakeContainer) Signal(_ context.Context, sig syscall.Signal) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.step()
	if !c.state.Running {
		return errors.New("container " + c.name + " is not running")
	}
	c.signals = append(c.signals, sig)
	if sig == syscall.SIGKILL {
		c.state = nemesis.ServerState{ExitCode: 137, FinishedAt: time.Now()}
	}
	return nil
}

func (c *fakeContainer) Restart(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.startErr != nil {
		return c.startErr
	}
	c.state = nemesis.ServerState{Running: true}
	return nil
}

func (c *fakeContainer) State(context.Context) (nemesis.ServerState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.step()
	return c.state, c.stateErr
}

var (
	endedAt = time.Date(2026, 12, 31, 1, 5, 20, 0, time.UTC)
	oomExit = nemesis.ServerState{ExitCode: 137, OOMKilled: true, FinishedAt: endedAt}
)

// containerOptions is testOptions over three running fakeContainers, a
// minute long, with fault on n1 from start for length.
func containerOptions(t *testing.T, fault nemesis.Nemesis, start, length time.Duration) (Options, map[string]*fakeContainer) {
	t.Helper()
	kv := newFakeKV()
	// A slow store keeps a minute's history small.
	kv.delay = 50 * time.Millisecond
	o := testOptions(t, kv, nil)
	o.Duration = time.Minute
	nodes := make(map[string]*fakeContainer)
	for _, n := range o.Nodes {
		c := &fakeContainer{name: n.Name, state: nemesis.ServerState{Running: true}}
		nodes[n.Name], o.Targets[n.Name] = c, c
	}
	s, err := nemesis.FixedSchedule(42, nemesis.Window{Nemesis: fault.Name(), Targets: []string{"n1"}, Start: start, Length: length})
	if err != nil {
		t.Fatalf("FixedSchedule: %v", err)
	}
	o.Nemeses, o.Schedule = map[string]nemesis.Nemesis{fault.Name(): fault}, s
	return o, nodes
}

// TestNodeExitEndsTheRun is #3854: a node that exits by itself between two
// faults ends the run at once, and the bundle and the verdict say how.
func TestNodeExitEndsTheRun(t *testing.T) {
	o, nodes := containerOptions(t, &fakeNemesis{}, time.Second, time.Second)
	nodes["n2"].exitAfter, nodes["n2"].exit = 10*time.Second, oomExit
	var progress bytes.Buffer
	o.Progress = &progress

	v, elapsed := runElapsed(t, o)
	if limit := nodes["n2"].exitAfter + 2*statePoll; elapsed > limit {
		t.Errorf("the run took %v, want it over by %v: an exit at %v of %v", elapsed, limit, nodes["n2"].exitAfter, o.Duration)
	}
	if v.Outcome != OutcomeInvalid || v.Exit != ExitInvalid {
		t.Errorf("verdict %s/%d, want invalid", v.Outcome, v.Exit)
	}
	const want = "node n2 exited by itself at 2026-12-31T01:05:20Z: exit code 137, killed for lack of memory"
	if !slices.Contains(v.Reasons, want) {
		t.Errorf("reasons %q lack %q", v.Reasons, want)
	}
	if hasReason(v, "interrupted") || hasReason(v, "context canceled") {
		t.Errorf("reasons %q blame an interrupt nobody made", v.Reasons)
	}
	if len(v.Exits) != 1 {
		t.Fatalf("verdict exits = %+v, want n2's", v.Exits)
	}
	e := v.Exits[0]
	if e.Node != "n2" || e.ExitCode != 137 || !e.OOMKilled || e.FinishedAt != "2026-12-31T01:05:20Z" || e.SeenNS < int64(nodes["n2"].exitAfter) {
		t.Errorf("verdict exit = %+v", e)
	}
	for _, id := range []string{"E3", "E4"} {
		if c := criterion(t, v, id); c.Status != StatusUnavailable || c.Detail != "not checked: the run ended early" {
			t.Errorf("%s = %s (%s), want not checked", id, c.Status, c.Detail)
		}
	}
	if !strings.Contains(progress.String(), want) {
		t.Errorf("progress lacks %q:\n%s", want, progress.String())
	}

	// The recorded evidence holds it, not only the verdict derived from it.
	data, err := os.ReadFile(filepath.Join(o.Bundle, fileRun))
	if err != nil {
		t.Fatal(err)
	}
	var rec RunRecord
	if err := decodeStrict(data, &rec); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(rec.Status.Exits, v.Exits) || rec.Status.Interrupted {
		t.Errorf("run.json status = %+v, want the verdict's exits and no interrupt", rec.Status)
	}
	if !slices.Equal(rec.Watched, []string{"n1", "n2", "n3"}) {
		t.Errorf("run.json watched = %q", rec.Watched)
	}
}

// TestOrdinaryExitIsToldFromAMemoryKill: the flag is written when false too,
// so an exit of the server reads as one.
func TestOrdinaryExitIsToldFromAMemoryKill(t *testing.T) {
	o, nodes := containerOptions(t, &fakeNemesis{}, time.Second, time.Second)
	nodes["n3"].exitAfter = 5 * time.Second
	nodes["n3"].exit = nemesis.ServerState{ExitCode: 2, FinishedAt: endedAt, Error: "mount lost"}
	v := run(t, o)
	if want := "node n3 exited by itself at 2026-12-31T01:05:20Z: exit code 2, not killed for lack of memory, runtime error: mount lost"; !slices.Contains(v.Reasons, want) {
		t.Fatalf("reasons %q lack %q", v.Reasons, want)
	}
	data, err := os.ReadFile(filepath.Join(o.Bundle, fileVerdict))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(data, []byte(`"oom_killed": false`)) {
		t.Fatalf("verdict.json does not say the exit was no memory kill:\n%s", data)
	}
}

// TestHarnessKillIsNoExit: a node the kill fault holds down is not reported,
// however many polls see it down.
func TestHarnessKillIsNoExit(t *testing.T) {
	o, nodes := containerOptions(t, nemesis.Kill(), 5*time.Second, 20*time.Second)
	v, elapsed := runElapsed(t, o)
	if v.Outcome != OutcomeProven || len(v.Exits) != 0 {
		t.Fatalf("a run with one kill: %s, exits %+v, reasons %q", v.Outcome, v.Exits, v.Reasons)
	}
	if elapsed < o.Duration {
		t.Fatalf("the run ended after %v of %v", elapsed, o.Duration)
	}
	if !slices.Equal(nodes["n1"].signals, []syscall.Signal{syscall.SIGKILL}) {
		t.Fatalf("n1 got signals %v, want one SIGKILL", nodes["n1"].signals)
	}
}

// TestExitDuringAnotherNodesKill: a kill of n1 does not excuse n2.
func TestExitDuringAnotherNodesKill(t *testing.T) {
	o, nodes := containerOptions(t, nemesis.Kill(), 5*time.Second, 40*time.Second)
	nodes["n2"].exitAfter, nodes["n2"].exit = 10*time.Second, oomExit
	v, elapsed := runElapsed(t, o)
	if len(v.Exits) != 1 || v.Exits[0].Node != "n2" {
		t.Fatalf("exits = %+v, want n2's alone", v.Exits)
	}
	if elapsed > 15*time.Second {
		t.Fatalf("the run took %v, want it over soon after n2's exit at 10s", elapsed)
	}
	if !nodes["n1"].state.Running {
		t.Fatal("the ended run left the killed n1 down")
	}
}

// TestExitJustBeforeAKillKeepsItsExitCode: the node exits between a poll and
// the kill aimed at it. The kill's heal would restart it and lose the code.
func TestExitJustBeforeAKillKeepsItsExitCode(t *testing.T) {
	o, nodes := containerOptions(t, nemesis.Kill(), 5*time.Second, 10*time.Second)
	nodes["n1"].exitAfter, nodes["n1"].exit = 4900*time.Millisecond, oomExit
	v := run(t, o)
	if len(v.Exits) != 1 || v.Exits[0].Node != "n1" || !v.Exits[0].OOMKilled {
		t.Fatalf("exits = %+v, want n1's memory kill; reasons %q", v.Exits, v.Reasons)
	}
	if n := nodes["n1"]; len(n.signals) != 0 || n.state.Running {
		t.Fatalf("n1 was touched after its exit: signals %v, running %v", n.signals, n.state.Running)
	}
	if !hasReason(v, "nemesis inject of kill failed: soak: node n1 exited by itself") {
		t.Fatalf("reasons %q do not say why the kill was refused", v.Reasons)
	}
}

// TestExitAsAFaultFails is the soak of #3166: a partition cannot reach a node
// that exited a moment before. Its error alone does not say how.
func TestExitAsAFaultFails(t *testing.T) {
	fault := &fakeNemesis{}
	o, nodes := containerOptions(t, fault, 5*time.Second, 10*time.Second)
	fault.inject = func() error {
		n := nodes["n1"]
		n.mu.Lock()
		defer n.mu.Unlock()
		n.state = oomExit
		return errors.New("cannot join network namespace of a non running container")
	}
	v := run(t, o)
	if len(v.Exits) != 1 || v.Exits[0].Node != "n1" {
		t.Fatalf("exits = %+v, want n1's", v.Exits)
	}
	if !hasReason(v, "cannot join network namespace") {
		t.Fatalf("reasons %q lost the fault's own error", v.Reasons)
	}
}

// TestNodeDownAfterItsRestart: once the kill has healed, the node is the
// server's own again.
func TestNodeDownAfterItsRestart(t *testing.T) {
	o, nodes := containerOptions(t, nemesis.Kill(), 5*time.Second, 5*time.Second)
	nodes["n1"].exitAfter, nodes["n1"].exit = 15*time.Second, oomExit
	v := run(t, o)
	if len(v.Exits) != 1 || v.Exits[0].Node != "n1" || !v.Exits[0].OOMKilled {
		t.Fatalf("exits = %+v, want n1's after its restart", v.Exits)
	}
}

// TestUnhealedKillIsNoExit: the harness left the node down; the unhealed
// fault is the reason, not an exit.
func TestUnhealedKillIsNoExit(t *testing.T) {
	o, nodes := containerOptions(t, nemesis.Kill(), 5*time.Second, 5*time.Second)
	nodes["n1"].startErr = errors.New("no space left on device")
	v := run(t, o)
	if len(v.Exits) != 0 || !hasReason(v, "a fault did not heal: kill") {
		t.Fatalf("exits %+v, reasons %q, want the unhealed kill alone", v.Exits, v.Reasons)
	}
}

func TestNodeDownAtTheStart(t *testing.T) {
	o, nodes := containerOptions(t, &fakeNemesis{}, 5*time.Second, 5*time.Second)
	nodes["n3"].state = oomExit
	v, elapsed := runElapsed(t, o)
	if len(v.Exits) != 1 || v.Exits[0].Node != "n3" {
		t.Fatalf("exits = %+v, want n3's", v.Exits)
	}
	if elapsed > statePoll {
		t.Fatalf("the run took %v with a node down from the start", elapsed)
	}
}

// TestExitInTheLastPoll: an exit after the last poll is found by the final
// read, so it is in the bundle of a run that otherwise passed.
func TestExitInTheLastPoll(t *testing.T) {
	o, nodes := containerOptions(t, &fakeNemesis{}, time.Second, time.Second)
	o.Duration = 5 * time.Second
	nodes["n2"].exitAfter, nodes["n2"].exit = 4500*time.Millisecond, oomExit
	v := run(t, o)
	if len(v.Exits) != 1 || v.Outcome != OutcomeInvalid {
		t.Fatalf("%s, exits %+v, want invalid with n2's exit", v.Outcome, v.Exits)
	}
}

// TestUnreadableNodeEndsTheRun: a node nobody can watch does not pass for a
// running one.
func TestUnreadableNodeEndsTheRun(t *testing.T) {
	o, nodes := containerOptions(t, &fakeNemesis{}, 30*time.Second, 5*time.Second)
	nodes["n2"].stateErr = errors.New("no such container")
	v, elapsed := runElapsed(t, o)
	if v.Outcome != OutcomeInvalid || !hasReason(v, "node n2: cannot tell whether its server is running: no such container") {
		t.Fatalf("%s, reasons %q, want invalid naming n2", v.Outcome, v.Reasons)
	}
	if limit := (stateAttempts + 1) * statePoll; elapsed > limit {
		t.Fatalf("the run took %v, want it over by %v", elapsed, limit)
	}
	if len(v.Exits) != 0 {
		t.Fatalf("exits = %+v for a node nobody could read", v.Exits)
	}
}

// flakyContainer fails every second read of its state.
type flakyContainer struct {
	*fakeContainer
	reads int
}

func (c *flakyContainer) State(ctx context.Context) (nemesis.ServerState, error) {
	if c.reads++; c.reads%2 == 1 {
		return nemesis.ServerState{}, errors.New("i/o timeout")
	}
	return c.fakeContainer.State(ctx)
}

func TestOneFailedReadEndsNothing(t *testing.T) {
	o, nodes := containerOptions(t, &fakeNemesis{}, 5*time.Second, 5*time.Second)
	flaky := &flakyContainer{fakeContainer: nodes["n2"]}
	o.Targets["n2"] = flaky
	if v := run(t, o); v.Outcome != OutcomeProven {
		t.Fatalf("%s, reasons %q, want proven", v.Outcome, v.Reasons)
	}
	if flaky.reads < 10 {
		t.Fatalf("n2 was read %d times in %v", flaky.reads, o.Duration)
	}
}

// TestUnwatchedNodesAreNotNamed: without a state command the run goes on as
// before, and run.json does not claim it watched the node.
func TestUnwatchedNodesAreNotNamed(t *testing.T) {
	o, nodes := containerOptions(t, &fakeNemesis{}, 5*time.Second, 5*time.Second)
	nodes["n2"].stateErr = nemesis.ErrUnsupported
	o.Targets["n3"] = fakeTarget{"n3"}
	if v := run(t, o); v.Outcome != OutcomeProven {
		t.Fatalf("%s, reasons %q, want proven", v.Outcome, v.Reasons)
	}
	data, err := os.ReadFile(filepath.Join(o.Bundle, fileRun))
	if err != nil {
		t.Fatal(err)
	}
	var rec RunRecord
	if err := decodeStrict(data, &rec); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(rec.Watched, []string{"n1"}) {
		t.Fatalf("watched = %q, want n1 alone", rec.Watched)
	}
}

// TestInterruptIsStillAnInterrupt: the operator's cancel is not the watch's.
func TestInterruptIsStillAnInterrupt(t *testing.T) {
	o, _ := containerOptions(t, &fakeNemesis{}, 5*time.Second, 5*time.Second)
	res, _, err := bubbleRun(t, func() context.Context {
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(20*time.Second, cancel)
		return ctx
	}, o)
	if err != nil {
		t.Fatal(err)
	}
	v := res.Verdict
	if !hasReason(v, "the run was interrupted") || len(v.Exits) != 0 {
		t.Fatalf("reasons %q, exits %+v, want an interrupt", v.Reasons, v.Exits)
	}
	if c := criterion(t, v, "E4"); c.Detail != "not checked: the run was interrupted" {
		t.Fatalf("E4 = %q", c.Detail)
	}
}
