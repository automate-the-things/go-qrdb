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
//
// It imports no Pebble package either: a lean standalone embedder compiles
// pkg/storage/pebble, and through it this package, so a Pebble import here
// would be a new Pebble edge in that embedder's graph. The slot therefore
// holds the installed vfs.FS untyped; pkg/storage/pebble, which imports
// Pebble anyway, asserts the type where it reads the slot.
package pebblevfs

import (
	"github.com/jeremyhahn/go-qrdb/internal/fsseam"
)

// Default is the installed file system, a Pebble vfs.FS, empty in
// production, which leaves Pebble on vfs.Default. Installing a value that
// is not a vfs.FS is a harness bug: pkg/storage/pebble panics on reading it.
var Default fsseam.Slot[any]

// FS returns the installed value, or nil when none is, which leaves Pebble
// on vfs.Default.
func FS() any {
	if fs, ok := Default.Get(); ok {
		return fs
	}
	return nil
}
