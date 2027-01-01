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

//go:build unix

package secure

import (
	"os"
	"syscall"
)

// openSecretFile opens path read-only with O_NONBLOCK. An open(2) of a FIFO
// for reading blocks until a writer connects, and a device open may block on
// the device; with O_NONBLOCK both return at once, so checkSecretFile refuses
// them on the descriptor instead of the open stalling startup. O_NONBLOCK has
// no effect on reading a regular file, the only kind ever read.
func openSecretFile(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0) //nolint:gosec // the path is an operator-configured secret reference
}

// checkSecretOwner refuses a secret file, described by info from fstat on its
// open descriptor, that the process user does not own.
func checkSecretOwner(path string, info os.FileInfo) error {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return nil
	}
	if uid := os.Getuid(); uid >= 0 && uint32(uid) != stat.Uid { //nolint:gosec // uid is a non-negative process UID
		return &FileOwnerError{Path: path}
	}
	return nil
}
