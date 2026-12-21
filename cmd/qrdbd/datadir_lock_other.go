//go:build !unix && !windows

package main

import "errors"

// lockDataDir refuses a standalone start on a platform without advisory file
// locks: a boot restore's preflight, import and cleanup must hold the data
// directory exclusively (datadir_lock.go).
func lockDataDir(dataDir string) (release func(), err error) {
	return nil, &DataDirError{Path: dataDir, Err: errors.New("exclusive data-directory locking is not supported on this platform")}
}
