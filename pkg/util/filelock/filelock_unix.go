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
