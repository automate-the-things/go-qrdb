//go:build unix || windows

package main

import (
	"errors"
	"path/filepath"

	"github.com/jeremyhahn/go-qrdb/pkg/util/filelock"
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
// take back the trail this process imported (#1777). The lock is
// pkg/util/filelock's advisory lock (flock on Unix, LockFileEx on Windows),
// the one the storage and audit code take.
func lockDataDir(dataDir string) (release func(), err error) {
	path := filepath.Join(dataDir, dataDirLockName)
	l, err := filelock.Open(path)
	if err != nil {
		return nil, &DataDirError{Path: path, Err: err}
	}
	held, err := l.TryLock()
	if err != nil {
		_ = l.Close()
		return nil, &DataDirError{Path: path, Err: err}
	}
	if !held {
		_ = l.Close()
		return nil, &DataDirError{Path: dataDir, Err: errDataDirInUse}
	}
	return func() {
		_ = l.Unlock()
		_ = l.Close()
	}, nil
}
