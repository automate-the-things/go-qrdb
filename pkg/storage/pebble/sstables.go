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
