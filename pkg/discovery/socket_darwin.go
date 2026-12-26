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

package discovery

import "syscall"

// newDatagramSocket creates an AF_INET datagram socket with close-on-exec set,
// and non-blocking mode when nonblock is true.
//
// darwin's socket(2) defines no SOCK_CLOEXEC or SOCK_NONBLOCK type flags — a
// Linux extension the BSDs adopted and darwin did not — so both are applied
// after the fact with fcntl. The
// socket and the FD_CLOEXEC that follows it are taken under ForkLock so that a
// concurrent fork+exec cannot inherit the descriptor in the window between
// them; this is the discipline package net uses on the same platforms and for
// the same reason. Non-blocking mode needs no such guard: an inherited
// descriptor is the hazard, and by then it cannot be inherited.
func newDatagramSocket(nonblock bool) (int, error) {
	syscall.ForkLock.RLock()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_DGRAM, 0)
	if err == nil {
		syscall.CloseOnExec(fd)
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		return -1, err
	}

	if nonblock {
		if err := syscall.SetNonblock(fd, true); err != nil {
			closeSocket(fd, "set non-blocking")
			return -1, err
		}
	}
	return fd, nil
}
