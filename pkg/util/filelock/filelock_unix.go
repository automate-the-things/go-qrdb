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

//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package filelock

import (
	"os"

	"golang.org/x/sys/unix"
)

// lockFile takes flock(2) LOCK_EX on f, retrying when a signal interrupts the
// blocking call (the Go runtime preempts threads with signals, so EINTR is an
// ordinary occurrence rather than a failure).
func lockFile(f *os.File) error {
	for {
		err := unix.Flock(int(f.Fd()), unix.LOCK_EX) // #nosec G115 -- a descriptor number fits in int
		if err != unix.EINTR {
			return err
		}
	}
}

// tryLockFile takes flock(2) LOCK_EX|LOCK_NB on f. It reports false, with a
// nil error, when another open file description holds the lock.
func tryLockFile(f *os.File) (bool, error) {
	// flock is retried while a signal interrupts it, as in lockFile.
	var err error = unix.EINTR
	for err == unix.EINTR {
		err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	}
	switch err {
	case nil:
		return true, nil
	case unix.EWOULDBLOCK:
		return false, nil
	default:
		return false, err
	}
}

// unlockFile releases the flock(2) lock on f.
func unlockFile(f *os.File) error {
	for {
		err := unix.Flock(int(f.Fd()), unix.LOCK_UN) // #nosec G115 -- a descriptor number fits in int
		if err != unix.EINTR {
			return err
		}
	}
}
