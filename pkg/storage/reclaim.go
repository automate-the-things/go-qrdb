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

package storage

// Reclaimer is implemented by a store whose data lives outside the node's
// data directory, so removing that directory does not delete it: the
// object-storage engine, whose objects live with its provider. Reclaim
// deletes everything the store owns and holds there. The store stays open
// and empty; the caller closes it. A database drop reclaims such a store
// before it reports the database dropped.
type Reclaimer interface {
	Reclaim() error
}
