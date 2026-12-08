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

package runmodes

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

var errStub = errors.New("stub failure")

// failKV is a KV client whose every call fails: the store the benchmark
// drives refusing a write or a read.
type failKV struct {
	transport.KVClient
}

func (failKV) Put(context.Context, string, []byte, ...transport.WriteOption) error { return errStub }
func (failKV) Get(context.Context, string, ...transport.ReadOption) ([]byte, error) {
	return nil, errStub
}

// faultTarget is a Target whose KV client, Kill and Restart each fail
// on demand; every other method is the embedded nil interface and is
// never reached by the paths under test.
type faultTarget struct {
	Target
	kv         transport.KVClient
	killErr    error
	restartErr error
}

func (faultTarget) Mode() string                    { return ModeRaft }
func (f faultTarget) KV() transport.KVClient        { return f.kv }
func (f faultTarget) Kill() error                   { return f.killErr }
func (f faultTarget) Restart(context.Context) error { return f.restartErr }

// okKV accepts every write, so MeasureRecovery reaches Kill and Restart.
type okKV struct {
	transport.KVClient
}

func (okKV) Put(context.Context, string, []byte, ...transport.WriteOption) error { return nil }

func wantStep(t *testing.T, err error, step string) {
	t.Helper()
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("got %v, want *Error at step %q", err, step)
	}
	if e.Step != step {
		t.Fatalf("step %q (%v), want %q", e.Step, err, step)
	}
	if !strings.Contains(err.Error(), step) {
		t.Fatalf("message %q does not name step %q", err.Error(), step)
	}
}

func TestMeasureRecoveryFailures(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		tgt  faultTarget
		step string
	}{
		{"write", faultTarget{kv: failKV{}}, "recovery writes"},
		{"kill", faultTarget{kv: okKV{}, killErr: errStub}, "kill"},
		{"restart", faultTarget{kv: okKV{}, restartErr: errStub}, "restart"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, err := MeasureRecovery(ctx, tc.tgt, 3)
			if d != 0 {
				t.Fatalf("duration %v on failure, want 0", d)
			}
			wantStep(t, err, tc.step)
			if !errors.Is(err, errStub) {
				t.Fatalf("%v does not wrap the store's error", err)
			}
		})
	}
}

// TestMeasureRecoveryFirstGetFails: the restart succeeds but the node
// never serves the last acknowledged key, so recovery is not measured.
func TestMeasureRecoveryFirstGetFails(t *testing.T) {
	tgt := &switchTarget{before: okKV{}, after: failKV{}}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	d, err := MeasureRecovery(ctx, tgt, 2)
	if d != 0 {
		t.Fatalf("duration %v on failure, want 0", d)
	}
	wantStep(t, err, "first get of bench/recovery/00000001")
	if !errors.Is(err, errStub) {
		t.Fatalf("%v does not carry the last read error", err)
	}
}

// switchTarget answers with one KV client before Restart and another after.
type switchTarget struct {
	Target
	before, after transport.KVClient
	restarted     bool
}

func (s *switchTarget) Mode() string { return ModeStandalone }
func (s *switchTarget) KV() transport.KVClient {
	if s.restarted {
		return s.after
	}
	return s.before
}
func (s *switchTarget) Kill() error { return nil }
func (s *switchTarget) Restart(context.Context) error {
	s.restarted = true
	return nil
}

func TestWaitFirstGetFailures(t *testing.T) {
	t.Run("cancelled before the first try", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := WaitFirstGet(ctx, func() transport.KVClient { return okKV{} }, "k", true)
		wantStep(t, err, "first get of k")
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("%v, want context.Canceled", err)
		}
	})
	t.Run("no client until the deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		calls := 0
		err := WaitFirstGet(ctx, func() transport.KVClient { calls++; return nil }, "k", false)
		wantStep(t, err, "first get of k")
		if !strings.Contains(err.Error(), "no KV client yet") {
			t.Fatalf("%v, want it to say no client answered", err)
		}
		if calls < 2 {
			t.Fatalf("asked for a client %d times, want it to retry", calls)
		}
	})
}

func TestRunCellFailures(t *testing.T) {
	ctx := context.Background()
	t.Run("operation error", func(t *testing.T) {
		w := Workload{Name: "fail", Op: func(context.Context, Target, Config, int, int) error { return errStub }}
		_, err := RunCell(ctx, countTarget{}, w, 4, Config{Ops: 8})
		wantStep(t, err, "standalone fail clients=4")
		if !errors.Is(err, errStub) {
			t.Fatalf("%v does not wrap the operation's error", err)
		}
	})
	t.Run("no operation completed", func(t *testing.T) {
		w := Workload{Name: "none", Op: func(context.Context, Target, Config, int, int) error { return nil }}
		// Zero clients run as one; zero ops leave nothing to time.
		_, err := RunCell(ctx, countTarget{}, w, 0, Config{Ops: 0})
		wantStep(t, err, "standalone none clients=1")
		if !strings.Contains(err.Error(), "no operation completed") {
			t.Fatalf("%v, want no operation completed", err)
		}
	})
	t.Run("duration bound ends the cell", func(t *testing.T) {
		// Each op blocks until its context ends; the bound ends the
		// second op, so the cell keeps the one that finished first.
		w := Workload{Name: "slow", Op: func(c context.Context, _ Target, _ Config, _, i int) error {
			if i == 0 {
				return nil
			}
			<-c.Done()
			return c.Err()
		}}
		start := time.Now()
		cell, err := RunCell(ctx, countTarget{}, w, 1, Config{Ops: 1000, Duration: 100 * time.Millisecond})
		if err != nil {
			t.Fatalf("RunCell: %v", err)
		}
		if cell.Ops != 1 {
			t.Fatalf("cell ran %d ops, want the 1 that finished before the bound", cell.Ops)
		}
		if el := time.Since(start); el > 10*time.Second {
			t.Fatalf("cell took %v, want it bounded near 100ms", el)
		}
	})
	t.Run("caller cancel is an error, not the bound", func(t *testing.T) {
		cctx, cancel := context.WithCancel(ctx)
		w := Workload{Name: "cancel", Op: func(c context.Context, _ Target, _ Config, _, _ int) error {
			cancel()
			return c.Err()
		}}
		_, err := RunCell(cctx, countTarget{}, w, 1, Config{Ops: 3, Duration: time.Minute})
		wantStep(t, err, "standalone cancel clients=1")
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("%v, want context.Canceled", err)
		}
	})
}

func TestRunWorkloadsFailures(t *testing.T) {
	ctx := context.Background()
	ok := func(context.Context, Target, Config, int, int) error { return nil }
	t.Run("skips a workload the target cannot run", func(t *testing.T) {
		ws := []Workload{
			{Name: "unsupported", Needs: func(Target) bool { return false }, Op: ok},
			{Name: "supported", Needs: func(Target) bool { return true }, Op: ok},
		}
		cells, err := RunWorkloads(ctx, countTarget{}, ws, []int{1, 2}, Config{Ops: 4})
		if err != nil {
			t.Fatalf("RunWorkloads: %v", err)
		}
		if len(cells) != 2 || cells[0].Workload != "supported" || cells[1].Workload != "supported" {
			t.Fatalf("cells %+v, want supported at 1 and 2 clients only", cells)
		}
	})
	t.Run("setup error", func(t *testing.T) {
		ran := false
		ws := []Workload{{Name: "setup", Setup: func(context.Context, Target, Config) error { return errStub },
			Op: func(context.Context, Target, Config, int, int) error { ran = true; return nil }}}
		cells, err := RunWorkloads(ctx, countTarget{}, ws, []int{1}, Config{Ops: 1})
		if !errors.Is(err, errStub) || cells != nil {
			t.Fatalf("got %v, %v; want the setup error and no cells", cells, err)
		}
		if ran {
			t.Fatal("an operation ran after its setup failed")
		}
	})
	t.Run("cell error", func(t *testing.T) {
		ws := []Workload{{Name: "fail", Op: func(context.Context, Target, Config, int, int) error { return errStub }}}
		cells, err := RunWorkloads(ctx, countTarget{}, ws, []int{1}, Config{Ops: 1})
		if cells != nil {
			t.Fatalf("cells %+v on failure, want none", cells)
		}
		wantStep(t, err, "standalone fail clients=1")
	})
}
