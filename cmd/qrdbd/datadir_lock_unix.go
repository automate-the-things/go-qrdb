//go:build unix

package main

import (
	"errors"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// dataDirLockName is the file a standalone qrdbd holds an exclusive lock on
// for the life of its process.
const dataDirLockName = ".qrdbd.lock"

// errDataDirInUse is the cause of a DataDirError refusing a start whose data
// directory another qrdbd process holds.
var errDataDirInUse = errors.New("the data directory is in use by another qrdbd process")

// lockDataDir takes the exclusive lock on dataDir, held until the returned
// release runs (the process's exit releases it too). A standalone boot
// restore runs its preflight, import and cleanup under it, so a second
// start on the same directory can neither import a trail beside it nor
// take back the trail this process imported (#1777).
func lockDataDir(dataDir string) (release func(), err error) {
	path := filepath.Join(dataDir, dataDirLockName)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, &DataDirError{Path: path, Err: err}
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, &DataDirError{Path: dataDir, Err: errDataDirInUse}
		}
		return nil, &DataDirError{Path: path, Err: err}
	}
	return func() {
		_ = unix.Flock(int(f.Fd()), unix.LOCK_UN)
		_ = f.Close()
	}, nil
}
