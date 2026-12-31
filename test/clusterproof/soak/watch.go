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
	"fmt"
	"io"
	"strconv"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/test/clusterproof/nemesis"
)

const (
	// statePoll is the pause between two reads of a node's server state.
	statePoll = 2 * time.Second
	// stateTimeout bounds one read.
	stateTimeout = 10 * time.Second
	// stateAttempts is how many reads in a row may fail before the node
	// counts as unreadable: one slow answer of the runtime ends no run.
	stateAttempts = 5
)

// errEnded is the cause of a run the node watch ended, as opposed to one the
// operator interrupted.
var errEnded = errors.New("soak: the run ended early")

// NodeExit is a node whose server exited although the harness did not stop
// it, as the node's container runtime reports it.
type NodeExit struct {
	Node string `json:"node"`
	// SeenNS is when the harness saw it, on the run's clock.
	SeenNS int64 `json:"seen_ns"`
	// FinishedAt is when the server exited, by the node host's clock.
	FinishedAt string `json:"finished_at"`
	ExitCode   int    `json:"exit_code"`
	// OOMKilled reports a kill for lack of memory. It is always written: a
	// false tells an exit of the server from such a kill.
	OOMKilled bool `json:"oom_killed"`
	// Error is the runtime's own error for the container.
	Error string `json:"error,omitempty"`
}

func (e NodeExit) String() string {
	s := "node " + e.Node + " exited by itself at " + e.FinishedAt + ": exit code " + strconv.Itoa(e.ExitCode)
	if e.OOMKilled {
		s += ", killed for lack of memory"
	} else {
		s += ", not killed for lack of memory"
	}
	if e.Error != "" {
		s += ", runtime error: " + e.Error
	}
	return s
}

// nodeWatch reads the state of every node's server through the whole run and
// ends the run when one is not running and no fault stopped it.
type nodeWatch struct {
	origin   time.Time
	progress io.Writer
	nemeses  map[string]nemesis.Nemesis
	readers  map[string]nemesis.StateReader
	// nodes are the watched nodes, in node order.
	nodes []string
	// end ends the run.
	end context.CancelCauseFunc

	mu     sync.Mutex
	exits  map[string]NodeExit
	unread map[string]error
}

// newNodeWatch reads every node once and watches those whose target can tell
// its state. A node that is already down ends the run before it starts.
func (o *Options) newNodeWatch(ctx context.Context, origin time.Time, end context.CancelCauseFunc) *nodeWatch {
	w := &nodeWatch{
		origin: origin, progress: o.Progress, nemeses: o.Nemeses, end: end,
		readers: make(map[string]nemesis.StateReader),
		exits:   make(map[string]NodeExit), unread: make(map[string]error),
	}
	var readable []string
	for _, n := range o.Nodes {
		if r, ok := o.Targets[n.Name].(nemesis.StateReader); ok {
			w.readers[n.Name] = r
			readable = append(readable, n.Name)
		}
	}
	supported := make([]bool, len(readable))
	var wg sync.WaitGroup
	for i, node := range readable {
		wg.Go(func() { supported[i] = !errors.Is(w.confirm(ctx, node), nemesis.ErrUnsupported) })
	}
	wg.Wait()
	for i, node := range readable {
		if supported[i] {
			w.nodes = append(w.nodes, node)
		}
	}
	return w
}

// start polls every watched node until ctx ends or stop is called.
func (w *nodeWatch) start(ctx context.Context) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for _, node := range w.nodes {
		wg.Go(func() {
			for pause(ctx, statePoll) {
				_ = w.confirm(ctx, node) // recorded by confirm; it has ended the run
			}
		})
	}
	return func() {
		cancel()
		wg.Wait()
	}
}

// finish reads every watched node a last time, so an exit since the last
// poll, or beside the one that ended the run, is in the bundle too, and
// records what the watch found in st. ctx must outlive the run's
// cancellation; the reads bound themselves.
func (w *nodeWatch) finish(ctx context.Context, st *RunStatus) {
	var wg sync.WaitGroup
	for _, node := range w.nodes {
		if !w.settled(node) {
			wg.Go(func() { _ = w.confirm(ctx, node) }) // recorded by confirm
		}
	}
	wg.Wait()
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, node := range w.nodes {
		if e, ok := w.exits[node]; ok {
			st.Exits = append(st.Exits, e)
		}
		if err := w.unread[node]; err != nil {
			st.Errors = append(st.Errors, "node "+node+": cannot tell whether its server is running: "+err.Error())
		}
	}
}

// settled reports whether the watch has already recorded node.
func (w *nodeWatch) settled(node string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, exited := w.exits[node]
	return exited || w.unread[node] != nil
}

// confirm reads node until one read succeeds. After stateAttempts failures
// it ends the run: a node nobody can watch must not pass for a running one.
func (w *nodeWatch) confirm(ctx context.Context, node string) error {
	var err error
	for i := range stateAttempts {
		if i > 0 && !pause(ctx, statePoll) {
			return nil
		}
		err = w.read(ctx, node)
		if err == nil || errors.Is(err, nemesis.ErrUnsupported) {
			return err
		}
		if ctx.Err() != nil {
			// The run ended under the read, which says nothing of the node.
			return nil
		}
	}
	w.mu.Lock()
	w.unread[node] = err
	w.mu.Unlock()
	w.end(errEnded)
	return err
}

// read reads node's state once and records an exit no fault caused. A fault
// that holds the node, or took hold of it during the read, explains whatever
// the read said, so its result is dropped.
func (w *nodeWatch) read(ctx context.Context, node string) error {
	held, count := w.stops(node)
	if held {
		return nil
	}
	rctx, cancel := context.WithTimeout(ctx, stateTimeout)
	st, err := w.readers[node].State(rctx)
	cancel()
	if h, c := w.stops(node); h || c != count {
		return nil
	}
	if err != nil || st.Running {
		return err
	}
	w.exited(NodeExit{
		Node: node, SeenNS: int64(time.Since(w.origin)), FinishedAt: st.FinishedAt.UTC().Format(time.RFC3339Nano),
		ExitCode: st.ExitCode, OOMKilled: st.OOMKilled, Error: st.Error,
	})
	return nil
}

// exited records e once per node and ends the run.
func (w *nodeWatch) exited(e NodeExit) {
	w.mu.Lock()
	_, known := w.exits[e.Node]
	if !known {
		w.exits[e.Node] = e
	}
	w.mu.Unlock()
	if known {
		return
	}
	if w.progress != nil {
		fmt.Fprintf(w.progress, "clusterproof: %s: %s\n", time.Duration(e.SeenNS).Round(time.Second), e)
	}
	w.end(errEnded)
}

// stops sums what the faults that can end a server say about node.
func (w *nodeWatch) stops(node string) (held bool, count uint64) {
	for _, n := range w.nemeses {
		if s, ok := n.(nemesis.Stopper); ok {
			h, c := s.Stops(node)
			held, count = held || h, count+c
		}
	}
	return held, count
}

// check reads each watched target once and returns the exit of the first one
// that is down by itself.
func (w *nodeWatch) check(ctx context.Context, targets []nemesis.Target) error {
	for _, t := range targets {
		if _, ok := w.readers[t.Name()]; !ok {
			continue
		}
		// A read that fails is the poll's to judge.
		_ = w.read(ctx, t.Name())
		w.mu.Lock()
		e, exited := w.exits[t.Name()]
		w.mu.Unlock()
		if exited {
			return &NodeExitError{Exit: e}
		}
	}
	return nil
}

// guard puts the watch in front of every fault the player injects.
func (w *nodeWatch) guard() map[string]nemesis.Nemesis {
	out := make(map[string]nemesis.Nemesis, len(w.nemeses))
	for name, n := range w.nemeses {
		out[name] = guardedNemesis{Nemesis: n, watch: w}
	}
	return out
}

// guardedNemesis refuses to inject a fault into a node that is already down:
// a kill or a full disk would explain the exit, and their heals restart the
// node, which clears its exit code.
type guardedNemesis struct {
	nemesis.Nemesis
	watch *nodeWatch
}

func (g guardedNemesis) Inject(ctx context.Context, targets []nemesis.Target) error {
	if err := g.watch.check(ctx, targets); err != nil {
		return err
	}
	err := g.Nemesis.Inject(ctx, targets)
	if err != nil {
		// A node that exited since the check is the likely cause; it is
		// recorded beside the fault's own error.
		_ = g.watch.check(ctx, targets)
	}
	return err
}

// endedWhy says why ctx ended before the run did.
func endedWhy(ctx context.Context) string {
	if errors.Is(context.Cause(ctx), errEnded) {
		return "the run ended early"
	}
	return "the run was interrupted"
}

// pause waits d and reports whether ctx is still live.
func pause(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return ctx.Err() == nil
	}
}
