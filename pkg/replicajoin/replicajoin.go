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

// Package replicajoin implements the ephemeral-replica-join row of
// docs/SPEC.md: a replica joins a Raft group only with a fresh attestation,
// and takes its state from the group, never from its own disk.
//
// Two pieces:
//
//   - Gate decides admission. It asks the injected auth.PeerAttestationVerifier
//     (go-xkms owns the concrete verifier; qrdb never parses evidence) for a
//     verdict on the joining peer and refuses unless the verdict passed, is
//     for this peer, and its evidence is younger than the gate's own maximum
//     age. Every error, missing verdict or unknown input is a refusal.
//   - Join runs the admission and then rebuilds the replica's data directory
//     from the group: whatever the directory held (a rolled-back copy, a
//     stale log, nothing) is discarded before the group's state is restored
//     into it. A refused replica's directory is not touched and the group is
//     never asked for its state.
package replicajoin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// ErrNotAttested is returned, wrapped with the reason, when a joining replica
// has no fresh, passing attestation for its own identity.
var ErrNotAttested = errors.New("replicajoin: replica has no fresh attestation")

// ErrInvalidConfig is returned by NewGate for a configuration it cannot
// enforce.
var ErrInvalidConfig = errors.New("replicajoin: invalid gate configuration")

// Config configures a Gate.
type Config struct {
	// Verifier renders the verdict on a peer's measured state. Required.
	Verifier auth.PeerAttestationVerifier

	// MaxEvidenceAge is the oldest evidence the gate accepts, measured from
	// the verdict's CollectedAt. Required, > 0. The gate applies it whatever
	// age bound the verifier itself uses.
	MaxEvidenceAge time.Duration

	// Now is the clock; nil means time.Now.
	Now func() time.Time
}

// Gate admits a joining replica only on a fresh, passing attestation.
type Gate struct {
	verifier auth.PeerAttestationVerifier
	maxAge   time.Duration
	now      func() time.Time
}

// NewGate returns a Gate, or ErrInvalidConfig when cfg has no verifier or no
// positive maximum evidence age.
func NewGate(cfg Config) (*Gate, error) {
	if cfg.Verifier == nil {
		return nil, fmt.Errorf("%w: no attestation verifier", ErrInvalidConfig)
	}
	if cfg.MaxEvidenceAge <= 0 {
		return nil, fmt.Errorf("%w: maximum evidence age %s is not positive", ErrInvalidConfig, cfg.MaxEvidenceAge)
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &Gate{verifier: cfg.Verifier, maxAge: cfg.MaxEvidenceAge, now: now}, nil
}

// Admit returns nil only when the verifier passes peer on evidence that
// belongs to peer and is no older than the gate's maximum age. Any other
// outcome, a verifier error included, is ErrNotAttested wrapped with why.
func (g *Gate) Admit(ctx context.Context, peer auth.AttestedPeer) error {
	if g == nil || g.verifier == nil {
		return fmt.Errorf("%w: no attestation gate configured", ErrNotAttested)
	}
	if peer.Thumbprint == "" {
		return fmt.Errorf("%w: peer has no certificate thumbprint", ErrNotAttested)
	}
	verdict, err := g.verifier.VerifyPeer(ctx, peer)
	if err != nil {
		return fmt.Errorf("%w: verifying peer %s: %w", ErrNotAttested, peer.Thumbprint, err)
	}
	if verdict == nil {
		return fmt.Errorf("%w: verifier returned no verdict for peer %s", ErrNotAttested, peer.Thumbprint)
	}
	if verdict.PeerThumbprint != peer.Thumbprint {
		return fmt.Errorf("%w: verdict is for peer %q, not %s", ErrNotAttested, verdict.PeerThumbprint, peer.Thumbprint)
	}
	if !verdict.Passed || verdict.Failure != auth.PeerAttestationFailureNone {
		return fmt.Errorf("%w: peer %s failed attestation (%s): %s", ErrNotAttested, peer.Thumbprint, verdict.Failure, verdict.Reason)
	}
	if verdict.CollectedAt.IsZero() {
		return fmt.Errorf("%w: peer %s evidence has no collection time", ErrNotAttested, peer.Thumbprint)
	}
	now := g.now()
	if verdict.CollectedAt.After(now) {
		return fmt.Errorf("%w: peer %s evidence collected in the future (%s)", ErrNotAttested, peer.Thumbprint, verdict.CollectedAt.UTC().Format(time.RFC3339))
	}
	if age := now.Sub(verdict.CollectedAt); age > g.maxAge {
		return fmt.Errorf("%w: peer %s evidence is %s old, maximum %s", ErrNotAttested, peer.Thumbprint, age, g.maxAge)
	}
	return nil
}

// GroupSource is the Raft group a replica joins: the holder of the state the
// replica takes.
type GroupSource interface {
	// Restore writes the group's current state into dir, which exists and is
	// empty, and returns the log index that state reflects.
	Restore(ctx context.Context, dir string) (uint64, error)
}

// Join admits peer through gate and then replaces dataDir with the group's
// state, returning the index the restored state reflects.
//
// A refused peer gets ErrNotAttested; its dataDir is left as it was and the
// group is not asked for anything. An admitted peer's dataDir is discarded
// whole before the group's state is written into it, so nothing the replica
// held on disk -- a rolled-back copy included -- survives into the state it
// starts from. If the restore fails, dataDir is removed again: the replica is
// left with no state rather than a partial or local one.
func Join(ctx context.Context, gate *Gate, peer auth.AttestedPeer, dataDir string, group GroupSource) (uint64, error) {
	if err := gate.Admit(ctx, peer); err != nil {
		return 0, err
	}
	if group == nil {
		return 0, errors.New("replicajoin: join: no group to take state from")
	}
	if dataDir == "" || filepath.Clean(dataDir) == string(filepath.Separator) {
		return 0, fmt.Errorf("replicajoin: join: refusing data directory %q", dataDir)
	}
	if err := os.RemoveAll(dataDir); err != nil {
		return 0, fmt.Errorf("replicajoin: join: discarding local state in %s: %w", dataDir, err)
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return 0, fmt.Errorf("replicajoin: join: creating data directory %s: %w", dataDir, err)
	}
	index, err := group.Restore(ctx, dataDir)
	if err != nil {
		restoreErr := fmt.Errorf("replicajoin: join: restoring group state into %s: %w", dataDir, err)
		if rmErr := os.RemoveAll(dataDir); rmErr != nil {
			return 0, errors.Join(restoreErr, fmt.Errorf("replicajoin: join: removing partial state in %s: %w", dataDir, rmErr))
		}
		return 0, restoreErr
	}
	return index, nil
}
