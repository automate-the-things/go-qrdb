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

//go:build !unix

package secure

import "os"

// openSecretFile opens path read-only. Outside unix there is no FIFO in the
// file namespace whose open waits for a writer: a Windows named pipe lives
// under \\.\pipe\ and opening it fails at once when no server instance is
// listening, so a plain open cannot stall, and checkSecretFile refuses
// anything but a regular file on the descriptor.
func openSecretFile(path string) (*os.File, error) {
	return os.Open(path) //nolint:gosec // the path is an operator-configured secret reference
}

// checkSecretOwner has no POSIX owner to compare outside unix. Windows
// reports no owner-only permission bits either (every file reads as 0666 or
// 0444), so checkSecretFile's mode check already refuses every file there and
// a secret file reference fails closed.
func checkSecretOwner(string, os.FileInfo) error {
	return nil
}
