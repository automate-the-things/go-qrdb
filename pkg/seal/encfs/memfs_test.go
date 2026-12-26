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

package encfs

import (
	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// newBaseFS returns an in-memory filesys.LockFS, Pebble's MemFS seen through
// the pkg/storage/pebble adapter, so tests stay off the host file system.
func newBaseFS() filesys.LockFS {
	return pebblestore.FromVFS(vfs.NewMem()).(filesys.LockFS)
}
