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

package store

import (
	"errors"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// barrierSealed reports whether err is an at-rest barrier refusing to encrypt
// because it is sealed: qrdb's StorageBarrier, or the go-quicraft
// EpochBarrier under it, which a closing quicraft Host seals on its own; or a
// storage package's refusal of the same seal, which cannot carry pkg/seal's
// sentinels: a sealing barrier's closed quiesce gate, or Pebble's sealed
// at-rest barrier.
func barrierSealed(err error) bool {
	return errors.Is(err, seal.ErrSealed) || errors.Is(err, seal.ErrBarrierSealed) ||
		errors.Is(err, quiesce.ErrSealing) || errors.Is(err, pebbleStorage.ErrBarrierSealed)
}

// openPebble opens the state machine database in dir with a SealWatch
// attached, so that a barrier sealed under its encrypting filesystem ends the
// state machine's flushes with a typed error rather than a wait that never
// returns, and Pebble's retries log once rather than once per attempt. opts is
// cloned, so a state machine reopened over the same options carries one watch.
func openPebble(dir string, opts *pebble.Options) (*pebble.DB, *pebbleStorage.SealWatch, error) {
	return pebbleStorage.Open(dir, opts, barrierSealed)
}
