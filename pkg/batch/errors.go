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

package batch

import (
	qcbatch "github.com/jeremyhahn/go-quicraft/pkg/batch"
)

// Sentinel errors re-exported from go-quicraft.
var (
	// ErrClosed is returned when Submit is called on a closed aggregator.
	ErrClosed = qcbatch.ErrClosed

	// ErrQueueFull is returned when the proposal queue has reached capacity.
	ErrQueueFull = qcbatch.ErrQueueFull

	// ErrNilProposer is returned when NewAggregator is called with nil Proposer.
	ErrNilProposer = qcbatch.ErrNilProposer

	// ErrFlush is returned when a flush operation fails.
	ErrFlush = qcbatch.ErrFlush

	// ErrDecode is returned when batch decoding encounters malformed data.
	ErrDecode = qcbatch.ErrDecode
)

// Error type aliases re-exported from go-quicraft.
type (
	// ClosedError is returned when an operation is attempted on a closed aggregator.
	ClosedError = qcbatch.ClosedError

	// QueueFullError is returned when the proposal queue has reached capacity.
	QueueFullError = qcbatch.QueueFullError

	// NilProposerError is returned when a nil Proposer is passed to NewAggregator.
	NilProposerError = qcbatch.NilProposerError

	// FlushError wraps a flush failure with shard context for diagnostics.
	FlushError = qcbatch.FlushError

	// DecodeError is returned when batch decoding encounters malformed data.
	DecodeError = qcbatch.DecodeError
)
