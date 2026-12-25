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
