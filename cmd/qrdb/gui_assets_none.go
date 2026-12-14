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
