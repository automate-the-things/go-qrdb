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

//go:build !unix && !windows

package database

import (
	"os"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// ownerOpenFlags adds nothing where the platform has no O_NOFOLLOW or
// O_NONBLOCK: readOwnerEntry's Lstat and same-file checks refuse an entry
// that is not the regular file it inspected.
const ownerOpenFlags = 0

// handleIdentity refuses where the platform reports no file identity (a
// plan9 or WebAssembly target): a migration that cannot identify its
// staging copy does not swap it.
func handleIdentity(*os.File) (seal.DirIdentity, error) {
	return seal.DirIdentity{}, errDirIdentityUnsupported
}
