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

//go:build desktop && qrdb_console

package main

import (
	"embed"
	"io/fs"
)

// The desktop front end is built in automate-the-things/qrdb-console. Its
// build stages the bundle in frontend/dist and adds the qrdb_console tag,
// which embeds it here; without the tag gui_assets_none.go leaves guiAssets
// nil and launchGUI returns errConsoleNotBuilt.

//go:embed all:frontend/dist
var embeddedGUIAssets embed.FS

// guiAssets is the front end the Wails window serves.
var guiAssets fs.FS = embeddedGUIAssets
