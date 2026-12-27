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

//go:build desktop

package main

import "embed"

// The desktop front end is built in automate-the-things/qrdb-console and its
// bundle is staged in frontend/dist. With nothing staged there the pattern
// matches no file and the build stops, so a desktop build always holds the
// front end its window serves.

// guiAssets is the front end the Wails window serves.
//
//go:embed all:frontend/dist
var guiAssets embed.FS
