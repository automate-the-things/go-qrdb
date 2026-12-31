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
	"bytes"
	"context"
	"encoding/json"
	"strconv"
	"sync"
	"time"
)

// ServerState is what the container runtime says about a node's server. The
// exit fields describe the last exit and mean nothing while Running.
type ServerState struct {
	Running bool
	// ExitCode is the server's exit code; 137 is a SIGKILL, whoever sent it.
	ExitCode int
	// OOMKilled reports a kill for lack of memory.
	OOMKilled bool
	// FinishedAt is when the server exited, by the node host's clock.
	FinishedAt time.Time
	// Error is the runtime's own error for the container, often empty.
	Error string
}

// StateReader is a Target that can say whether its server is running, and how
// it ended when it is not. A target with no way to tell returns an error
// wrapping [ErrUnsupported].
type StateReader interface {
	Target
	State(ctx context.Context) (ServerState, error)
}

// Stopper is a Nemesis whose fault can end a node's server. It lets a watch
// tell a node the harness stopped from one that exited by itself.
type Stopper interface {
	Nemesis
	// Stops reports whether the fault holds node now, from just before it is
	// applied until it has healed, and how often it has taken hold of it. A
	// count that moved between two calls means the fault acted in between,
	// even when neither call found it held.
	Stops(node string) (held bool, count uint64)
}

// stopLog is the [Stopper] bookkeeping of a fault. Its mutex is not the
// fault's: a watch must not wait for an inject or a heal to finish.
type stopLog struct {
	mu    sync.Mutex
	held  map[string]bool
	count map[string]uint64
}

func (l *stopLog) hold(node string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.held == nil {
		l.held, l.count = make(map[string]bool), make(map[string]uint64)
	}
	l.held[node] = true
	l.count[node]++
}

func (l *stopLog) release(node string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.held, node)
}

func (l *stopLog) get(node string) (bool, uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.held[node], l.count[node]
}

// inspected is the part of `docker inspect` (and `podman inspect`) this
// package reads. The pointers tell an absent field from a zero one.
type inspected struct {
	State *struct {
		Running    *bool
		ExitCode   *int
		OOMKilled  *bool
		FinishedAt *time.Time
		Error      string
	}
}

// stateFormat is the `docker inspect --format` text that prints only the
// fields of [inspected], in the shape the whole answer has. The rest of the
// answer, the container's environment among it, then never leaves the node's
// host.
const stateFormat = `[{"State":{"Running":{{json .State.Running}},"ExitCode":{{json .State.ExitCode}},` +
	`"OOMKilled":{{json .State.OOMKilled}},"FinishedAt":{{json .State.FinishedAt}},"Error":{{json .State.Error}}}}]`

// parseState reads the JSON array `docker inspect --type container` prints
// for the one container of node, whole or limited by [stateFormat]. The
// runner's output is stdout and stderr together, so a transport's warning
// line may come before or after the array. An error says what is wrong with
// the output and never quotes it (see [StateError]).
func parseState(node string, out []byte) (ServerState, error) {
	bad := func(reason string) (ServerState, error) {
		return ServerState{}, &StateError{Node: node, Reason: reason}
	}
	if !bytes.HasPrefix(out, []byte("[")) {
		i := bytes.Index(out, []byte("\n["))
		if i < 0 {
			return bad("the state command printed no JSON array")
		}
		out = out[i+1:]
	}
	var list []inspected
	if err := json.NewDecoder(bytes.NewReader(out)).Decode(&list); err != nil {
		// The decoder's error quotes the value it could not read.
		return bad("the state command printed malformed JSON")
	}
	if len(list) != 1 {
		return bad("the state command described " + strconv.Itoa(len(list)) + " containers, want 1")
	}
	s := list[0].State
	if s == nil || s.Running == nil {
		return bad("the state command printed no State.Running")
	}
	if *s.Running {
		return ServerState{Running: true}, nil
	}
	if s.ExitCode == nil || s.OOMKilled == nil || s.FinishedAt == nil {
		return bad("the state command printed no State.ExitCode, State.OOMKilled or State.FinishedAt for a stopped container")
	}
	return ServerState{ExitCode: *s.ExitCode, OOMKilled: *s.OOMKilled, FinishedAt: *s.FinishedAt, Error: s.Error}, nil
}
