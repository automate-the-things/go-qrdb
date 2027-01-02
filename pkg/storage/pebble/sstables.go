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

package pebble

import (
	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// SSTables returns the database's live tables, level by level. It is gated
// like every other operation on the store: a closed store returns a
// *storage.ClosedError, and a sealed or sealing barrier refuses with a
// *SealedError before Pebble reads its manifest. An admitted call holds the
// store's quiesce lease until it returns, so a Seal waits for it.
func (s *PebbleStorage) SSTables() ([][]pebble.SSTableInfo, error) {
	s.gate.RLock()
	defer s.gate.RUnlock()
	if s.closed.Load() {
		return nil, &storage.ClosedError{}
	}
	if s.seals != nil {
		adm, err := s.seals.Admit()
		if err != nil {
			return nil, &storage.OpError{Op: "sstables", Err: err}
		}
		defer adm.Done()
	}
	levels, err := s.db.SSTables()
	if err != nil {
		return nil, &storage.OpError{Op: "sstables", Err: err}
	}
	return levels, nil
}
