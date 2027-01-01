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

// uniqueStrictMarked reads the strict mark of name under s.mu, the lock
// Update writes it under, so a test reading it stays race-free.
func (s *PebbleStateMachine) uniqueStrictMarked(name string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.indexUniqueStrict[name]
}

// keyOrderRecordMarked reads the revised-form mark of name under s.mu.
func (s *PebbleStateMachine) keyOrderRecordMarked(name string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.indexKeyOrderRecord[name]
}
