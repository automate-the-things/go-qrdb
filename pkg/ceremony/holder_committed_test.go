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

package ceremony

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestHolderScope_CommittedWithoutStagedSetIsRefused: Committed is told a
// blob is durable and swaps in the envelopes staged for it. When nothing is
// staged for that distribution -- another distribution replaced it -- the
// envelopes in force do not open the durable blob, and saying so is the only
// safe answer: Committed refuses with *StagedDistributionMissingError and
// changes nothing, rather than recording a share set no holder can claim.
func TestHolderScope_CommittedWithoutStagedSetIsRefused(t *testing.T) {
	ctx := context.Background()
	h, err := newHolderScope(ScopeTenant("acme"), seal.DomainUnseal, "acme", seal.NewMemoryBackend(), DefaultShareTTL, func() bool { return false }, testLogger())
	require.NoError(t, err)
	inForce := newSealedShareStore(DefaultShareTTL)
	require.NoError(t, inForce.Store(context.Background(), "alice", []byte("envelope-d0")))
	h.store = inForce
	staged := newSealedShareStore(DefaultShareTTL)
	require.NoError(t, staged.Store(context.Background(), "alice", []byte("envelope-d2")))
	h.staged, h.stagedDistribution = staged, "d2"

	err = h.committed(ctx, nil, &seal.HolderRoster{Domain: seal.DomainUnseal, Distribution: "d1"}, nil)
	var missing *StagedDistributionMissingError
	require.True(t, errors.As(err, &missing), "got %v", err)
	require.Equal(t, "d1", missing.Distribution)
	require.Same(t, inForce, h.store, "the envelopes in force are untouched")
	require.Same(t, staged, h.staged, "another distribution's staged set is untouched")

	require.NoError(t, h.committed(ctx, nil, &seal.HolderRoster{Domain: seal.DomainUnseal, Distribution: "d2"}, nil))
	require.Same(t, staged, h.store, "the matching staged set is swapped in")
}
