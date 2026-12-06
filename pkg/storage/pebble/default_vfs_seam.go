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

package pebble

import (
	"fmt"

	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/internal/fsseam/pebblevfs"
)

// defaultVFS returns the file system the power-loss harness installed in
// the module-internal pebblevfs slot, or nil when none is, which leaves
// Pebble on vfs.Default. Only code in this module can install one. The slot
// is untyped so it carries no Pebble import into a lean embedder's graph; a
// value that is not a vfs.FS is a harness bug and panics here.
func defaultVFS() vfs.FS {
	v := pebblevfs.FS()
	if v == nil {
		return nil
	}
	fs, ok := v.(vfs.FS)
	if !ok {
		panic(fmt.Sprintf("pebble: the pebblevfs slot holds %T, not a vfs.FS", v))
	}
	return fs
}
