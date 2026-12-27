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

// lockDataDir takes the exclusive lock on dataDir, held until release runs or
// the process exits, so that two standalone nodes never open the same stores
// or audit trail. The directory must exist.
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
