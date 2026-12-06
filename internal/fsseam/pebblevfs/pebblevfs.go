// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package pebblevfs holds the file system a pkg/storage/pebble Config with
// no FS opens on, when the power-loss harness installed one. It is a
// separate package so the fsync seam carries no Pebble import.
package pebblevfs

import (
	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/internal/fsseam"
)

// Default is the installed file system, empty in production, which leaves
// Pebble on vfs.Default.
var Default fsseam.Slot[vfs.FS]

// FS returns the installed file system, or nil when none is, which leaves
// Pebble on vfs.Default.
func FS() vfs.FS {
	if fs, ok := Default.Get(); ok {
		return fs
	}
	return nil
}
