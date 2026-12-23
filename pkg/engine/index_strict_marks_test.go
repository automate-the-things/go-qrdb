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

package engine

// uniqueStrictMarked reads the strict mark of name under indexMu, the lock
// the apply path writes it under, so a test reading it stays race-free.
func (e *MVCCEngine) uniqueStrictMarked(name string) bool {
	e.indexMu.RLock()
	defer e.indexMu.RUnlock()
	return e.indexUniqueStrict[name]
}
