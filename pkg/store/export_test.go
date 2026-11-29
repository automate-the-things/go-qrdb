// Copyright (c) 2025 Jeremy Hahn
// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// RawReaderForTest returns a reader over the state machine's database for the
// external tests that inspect what an apply persisted. It exists only in
// tests: no production path reaches the state machine's database (#1798).
func RawReaderForTest(s *PebbleStateMachine) storage.Reader {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return pebbleStorage.NewFromDB(s.db, true)
}
