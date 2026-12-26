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

package raft

import (
	"fmt"
	"runtime"
	"sync"
	"time"
	"weak"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
)

// ErrProposalsSealing refuses a proposal submitted once a seal has closed its
// host's proposal gate. It wraps quicraft.ErrShardPaused, so every transport
// reports it as the seal's unavailable refusal, as it does a proposal the
// paused shard refuses itself.
var ErrProposalsSealing = fmt.Errorf("%w: the at-rest barrier is sealing, proposals are refused", quicraft.ErrShardPaused)

// proposalGate counts one host's proposals from submit until their result,
// so a seal drains them before it pauses the host's shards. A proposal the
// pause catches already submitted is neither applied nor refused until the
// resume: it would end at its caller's deadline as a propose timeout.
type proposalGate struct {
	gate  quiesce.Gate
	lease *quiesce.Lease
}

// proposalGates maps each host, by a weak pointer that never keeps a closed
// host alive, to its *proposalGate. Every adapter over the same host shares
// one gate, and the seal reaches it from the host.
var proposalGates sync.Map // weak.Pointer[quicraft.Host] -> *proposalGate

// proposalGateFor returns h's gate, made on first use; nil for a nil host.
func proposalGateFor(h *quicraft.Host) *proposalGate {
	if h == nil {
		return nil
	}
	key := weak.Make(h)
	if v, ok := proposalGates.Load(key); ok {
		return mustProposalGate(v)
	}
	g := &proposalGate{}
	g.lease = g.gate.Register("raft proposals")
	if proposalGateStoreHook != nil {
		proposalGateStoreHook(key)
	}
	actual, loaded := proposalGates.LoadOrStore(key, g)
	if !loaded {
		runtime.AddCleanup(h, forgetProposalGate, key)
	}
	return mustProposalGate(actual)
}

// proposalGateStoreHook is a test seam, nil outside tests: it runs between
// a first-use miss and the store, where a concurrent first use can win.
var proposalGateStoreHook func(weak.Pointer[quicraft.Host])

// forgetProposalGate drops a collected host's gate from proposalGates.
func forgetProposalGate(key weak.Pointer[quicraft.Host]) {
	proposalGates.Delete(key)
}

// mustProposalGate asserts a proposalGates value. proposalGates holds only
// *proposalGate values, so any other type is a programming error.
func mustProposalGate(v any) *proposalGate {
	g, ok := v.(*proposalGate)
	if !ok {
		panic(fmt.Sprintf("raft: proposalGates holds a %T, want *proposalGate", v))
	}
	return g
}

// admitProposal holds h's proposal gate for one proposal, or refuses with
// ErrProposalsSealing once a seal closed it. Every nil error must be paired
// with one call of the returned release.
func admitProposal(h *quicraft.Host) (release func(), err error) {
	g := proposalGateFor(h)
	if g == nil {
		return func() {}, nil
	}
	// Acquire refuses only with quiesce.ErrSealing: the seal closed the gate.
	if g.lease.Acquire() != nil {
		return nil, ErrProposalsSealing
	}
	return g.lease.Release, nil
}

// DrainProposals closes h's proposal gate, so every proposal submitted after
// it is refused with ErrProposalsSealing, and waits up to timeout for the
// proposals already submitted to reach their result: each commits or fails
// on its own before the seal pauses the shards. It returns a
// *quiesce.DrainTimeoutError when timeout runs out first; the gate stays
// closed until ReopenProposals.
func DrainProposals(h *quicraft.Host, timeout time.Duration) error {
	g := proposalGateFor(h)
	if g == nil {
		return nil
	}
	g.gate.Close()
	return g.gate.Drain(timeout)
}

// ReopenProposals admits proposals on h again after the seal that closed its
// gate is undone. It is idempotent.
func ReopenProposals(h *quicraft.Host) {
	if g := proposalGateFor(h); g != nil {
		g.gate.Reopen()
	}
}
