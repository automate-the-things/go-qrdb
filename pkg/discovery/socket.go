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

//go:build !darwin

package discovery

import "syscall"

// newDatagramSocket creates an AF_INET datagram socket with close-on-exec set,
// and non-blocking mode when nonblock is true.
//
// On these platforms socket(2) accepts SOCK_CLOEXEC and SOCK_NONBLOCK as part
// of the socket type, so both flags are set atomically with the descriptor and
// no window exists in which a concurrent fork could inherit it. darwin has no
// such flags and applies them with fcntl instead; see socket_darwin.go.
func newDatagramSocket(nonblock bool) (int, error) {
	typ := syscall.SOCK_DGRAM | syscall.SOCK_CLOEXEC
	if nonblock {
		typ |= syscall.SOCK_NONBLOCK
	}
	return syscall.Socket(syscall.AF_INET, typ, 0)
}
