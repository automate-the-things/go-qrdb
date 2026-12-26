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

//go:build desktop && !qrdb_console

package main

import (
	"errors"
	"io/fs"
)

// guiAssets is nil in a desktop build without the qrdb_console tag: this
// repository holds no front end, so launchGUI refuses with
// errConsoleNotBuilt instead of opening an empty window.
var guiAssets fs.FS

// errConsoleNotBuilt names where the desktop front end is built.
var errConsoleNotBuilt = errors.New("qrdb: front end not built: build the desktop client from https://github.com/automate-the-things/qrdb-console")
