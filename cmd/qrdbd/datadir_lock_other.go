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

//go:build !unix && !windows

package main

import "errors"

// lockDataDir refuses a standalone start on a platform without advisory file
// locks: nothing would keep a second node off the same stores.
func lockDataDir(dataDir string) (release func(), err error) {
	return nil, &DataDirError{Path: dataDir, Err: errors.New("exclusive data-directory locking is not supported on this platform")}
}
