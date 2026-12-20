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

//go:build unix

package database

import (
	"io/fs"
	"syscall"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// ownerOpenFlags open a staging owner entry without following a symbolic
// link and without blocking on a FIFO or device that replaced it after its
// Lstat.
const ownerOpenFlags = syscall.O_NOFOLLOW | syscall.O_NONBLOCK

// dirIdentity returns the device and inode fi describes.
func dirIdentity(fi fs.FileInfo) (seal.DirIdentity, error) {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return seal.DirIdentity{}, errDirIdentityUnsupported
	}
	return seal.DirIdentity{Dev: widen(st.Dev), Ino: widen(st.Ino)}, nil
}

// widen converts a Stat_t field, whose integer type differs by platform, to
// uint64.
func widen[T ~int32 | ~uint32 | ~int64 | ~uint64](v T) uint64 { return uint64(v) }
