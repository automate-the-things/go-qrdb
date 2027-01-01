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
