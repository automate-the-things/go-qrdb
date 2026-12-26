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

package sdk

import (
	"github.com/jeremyhahn/go-qrdb/pkg/util/securefile"
)

// ---------------------------------------------------------------------------
// Atomic, mode-enforcing secure file writer (go-qrdb#580)
//
// go-xkms and quicbaas write files a user explicitly asked for -- an
// --output key, a share or cert export, an ACME cert deploy path, a
// pre-barrier sealed key block -- and consume go-qrdb exclusively through
// sdk/go (the ownership constitution), so pkg/util/securefile's writer is
// re-exported here rather than requiring a pkg/* import.
// ---------------------------------------------------------------------------

// WriteFileAtomic writes data to path by creating a uniquely named temporary
// file in path's directory, fsyncing it, chmoding it to perm, renaming it
// into place, and fsyncing the containing directory so the rename survives
// a crash. The temporary file is removed on every error path.
//
// A pre-existing symlink at path is refused with a typed *SymlinkRefusedError
// rather than replaced.
var WriteFileAtomic = securefile.WriteFileAtomic

// CreateExclusive writes data to path, refusing to create it if anything --
// a plain file, a directory, or a symlink of any kind, dangling or not --
// already occupies that name (a typed *FileExistsError). It is for outputs
// that must never silently overwrite an existing file.
var CreateExclusive = securefile.CreateExclusive

// SymlinkRefusedError is returned by WriteFileAtomic when its target path
// already exists and is a symlink.
type SymlinkRefusedError = securefile.SymlinkRefusedError

// FileExistsError is returned by CreateExclusive when its target path
// already exists.
type FileExistsError = securefile.FileExistsError
