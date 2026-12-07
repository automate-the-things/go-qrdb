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
	"testing"

	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/internal/fsseam/pebblevfs"
)

// TestDefaultVFS_EmptySlotIsNil checks an empty slot leaves Pebble on
// vfs.Default.
func TestDefaultVFS_EmptySlotIsNil(t *testing.T) {
	if fs := defaultVFS(); fs != nil {
		t.Fatalf("defaultVFS() = %v with nothing installed; want nil", fs)
	}
}

// TestDefaultVFS_ReturnsTheInstalledFS checks the untyped slot hands back
// the vfs.FS the harness installed.
func TestDefaultVFS_ReturnsTheInstalledFS(t *testing.T) {
	mem := vfs.NewMem()
	restore := pebblevfs.Default.Set(mem)
	defer restore()
	if got := defaultVFS(); got != mem {
		t.Fatalf("defaultVFS() = %v; want the installed file system", got)
	}
}

// TestDefaultVFS_WrongTypePanics checks a value that is not a vfs.FS is
// refused loudly rather than silently leaving Pebble on vfs.Default.
func TestDefaultVFS_WrongTypePanics(t *testing.T) {
	restore := pebblevfs.Default.Set("not a vfs.FS")
	defer restore()
	defer func() {
		if recover() == nil {
			t.Fatal("defaultVFS() with a non-vfs.FS installed did not panic")
		}
	}()
	_ = defaultVFS()
}
