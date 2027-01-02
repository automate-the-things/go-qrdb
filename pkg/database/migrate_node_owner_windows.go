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

//go:build windows

package database

import (
	"os"
	"syscall"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// ownerOpenFlags adds nothing on Windows, which has no O_NOFOLLOW or
// O_NONBLOCK: readOwnerEntry's Lstat and same-file checks refuse an entry
// that is not the regular file it inspected.
const ownerOpenFlags = 0

// handleIdentity returns the volume serial number, file index and creation
// time of the directory f holds.
func handleIdentity(f *os.File) (seal.DirIdentity, error) {
	var info syscall.ByHandleFileInformation
	if err := syscall.GetFileInformationByHandle(syscall.Handle(f.Fd()), &info); err != nil {
		return seal.DirIdentity{}, err
	}
	return seal.DirIdentity{
		Dev:   uint64(info.VolumeSerialNumber),
		Ino:   uint64(info.FileIndexHigh)<<32 | uint64(info.FileIndexLow),
		Birth: info.CreationTime.Nanoseconds(),
	}, nil
}
