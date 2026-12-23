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

import "context"

// HostProposerAdapter wraps a Host to satisfy the batch.Proposer interface
// from go-quicraft, whose SyncPropose returns only an error.
type HostProposerAdapter struct {
	host Host
}

// NewHostProposerAdapter creates a new adapter wrapping the given Host.
func NewHostProposerAdapter(host Host) *HostProposerAdapter {
	return &HostProposerAdapter{host: host}
}

// SyncPropose proposes a command through the underlying Host, converting an
// application error carried in the result into a Go error.
//
// The narrower interface cannot return an sm.Result, but that is not a licence
// to drop what the result says. The state machine encodes a not-configured
// subsystem INTO the result rather than returning it to Raft — returning it
// would stall every subsequent read on the shard — so an adapter that looked
// only at the Raft error reported a missing subsystem as a successful batch
// (go-qrdb#62). checkResultError answers nil for an ordinary result, so this
// changes nothing for a batch that actually applied.
func (a *HostProposerAdapter) SyncPropose(ctx context.Context, shardID uint64, cmd []byte) error {
	result, err := propose(ctx, a.host, shardID, cmd)
	if err != nil {
		return err
	}
	return checkResultError(result)
}
