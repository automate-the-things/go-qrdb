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

package securefile

import "strconv"

// SymlinkRefusedError is returned when WriteFileAtomic's target path already
// exists and is a symlink. The writer refuses it rather than replacing
// whatever the symlink names.
type SymlinkRefusedError struct {
	Path string
}

// Error returns a human-readable description.
func (e *SymlinkRefusedError) Error() string {
	return "securefile: refusing to write through a symlink at " + strconv.Quote(e.Path)
}

// FileExistsError is returned when CreateExclusive's target path already
// exists -- a plain file, a directory, or a symlink of any kind.
type FileExistsError struct {
	Path string
}

// Error returns a human-readable description.
func (e *FileExistsError) Error() string {
	return "securefile: " + strconv.Quote(e.Path) + " already exists"
}
