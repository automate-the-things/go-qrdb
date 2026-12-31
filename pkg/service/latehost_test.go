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

package service

import (
	"bytes"
	"context"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// groupMachine is the state machine of one replicated group.
type groupMachine struct {
	update func(entries []sm.Entry, results []sm.Result) error
	lookup func(query interface{}) (interface{}, error)
}

// groupMachines opens each state machine a replicated group can run.
func groupMachines() map[string]func() groupMachine {
	ctx := context.Background()
	return map[string]func() groupMachine{
		"KVStateMachine": func() groupMachine {
			m := statemachine.NewKVStateMachine(statemachine.NewHighPerfBackend(nil))
			return groupMachine{update: m.Update, lookup: m.Lookup}
		},
		"RegularStateMachine": func() groupMachine {
			m := statemachine.NewRegularStateMachine()
			return groupMachine{
				update: func(e []sm.Entry, r []sm.Result) error { return m.Update(ctx, e, r) },
				lookup: func(q interface{}) (interface{}, error) { return m.Lookup(ctx, q) },
			}
		},
		"FastStateMachine": func() groupMachine {
			m := statemachine.NewFastStateMachine(1, 1, memory.NewStorage())
			return groupMachine{
				update: func(e []sm.Entry, r []sm.Result) error { return m.Update(ctx, e, r) },
				lookup: func(q interface{}) (interface{}, error) { return m.Lookup(ctx, q) },
			}
		},
	}
}

// lateApplyHost is a Host over a real state machine that can deliver
// proposals late. While it holds, a proposal ends with its caller's context
// error and the command stays on its way, exactly as the service built it;
// release applies it. That is a write whose caller gave up before the group
// applied it.
type lateApplyHost struct {
	*mockHost
	machine    groupMachine
	unenforced bool // the group does not run the guarded-writes feature

	mu    sync.Mutex
	index uint64
	held  bool
	late  [][]byte
}

var (
	_ Host             = (*lateApplyHost)(nil)
	_ FeatureGatedHost = (*lateApplyHost)(nil)
)

func newLateApplyHost(m groupMachine) *lateApplyHost {
	return &lateApplyHost{mockHost: &mockHost{}, machine: m}
}

// FeatureEnabled implements FeatureGatedHost.
func (h *lateApplyHost) FeatureEnabled(uint64, feature.Feature) bool { return !h.unenforced }

// SyncPropose implements Host.
func (h *lateApplyHost) SyncPropose(ctx context.Context, _ uint64, cmd []byte) (sm.Result, error) {
	h.mu.Lock()
	if h.held {
		h.late = append(h.late, bytes.Clone(cmd))
		h.mu.Unlock()
		<-ctx.Done()
		return sm.Result{}, ctx.Err()
	}
	defer h.mu.Unlock()
	return h.apply(cmd)
}

// ProposeWithMode implements Host.
func (h *lateApplyHost) ProposeWithMode(ctx context.Context, shardID uint64, cmd []byte, _ writemode.Mode) (sm.Result, error) {
	return h.SyncPropose(ctx, shardID, cmd)
}

// SyncRead implements Host.
func (h *lateApplyHost) SyncRead(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
	return h.machine.lookup(query)
}

// apply applies cmd as the group's next entry. The caller holds h.mu.
func (h *lateApplyHost) apply(cmd []byte) (sm.Result, error) {
	h.index++
	results := make([]sm.Result, 1)
	err := h.machine.update([]sm.Entry{{Index: h.index, Cmd: cmd}}, results)
	return results[0], err
}

// hold makes the proposals made while during runs late. Their context has
// ended, so each returns at once.
func (h *lateApplyHost) hold(during func(ctx context.Context)) {
	h.setHeld(true)
	defer h.setHeld(false)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	during(ctx)
}

func (h *lateApplyHost) setHeld(held bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.held = held
}

// release applies the late commands in the order they were proposed and
// returns their results.
func (h *lateApplyHost) release(t *testing.T) []sm.Result {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	results := make([]sm.Result, 0, len(h.late))
	for _, cmd := range h.late {
		res, err := h.apply(cmd)
		require.NoError(t, err)
		results = append(results, res)
	}
	h.late = nil
	return results
}

// groupSnapshot returns every key and value of the group, internal ones
// included.
func groupSnapshot(t *testing.T, kv KVServicer) map[string]string {
	t.Helper()
	ctx := context.Background()
	keys, err := kv.ListAll(ctx, "")
	require.NoError(t, err)
	all := make(map[string]string, len(keys))
	for _, key := range keys {
		value, err := kv.Get(ctx, key)
		require.NoError(t, err)
		all[key] = string(value)
	}
	return all
}
