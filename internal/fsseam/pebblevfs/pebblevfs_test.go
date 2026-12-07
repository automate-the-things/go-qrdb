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

package pebblevfs

import (
	"testing"

	"github.com/cockroachdb/pebble/v2/vfs"
)

// TestFS_EmptyInProduction checks nothing is installed without a test
// installing it, so Pebble stays on vfs.Default.
func TestFS_EmptyInProduction(t *testing.T) {
	if fs := FS(); fs != nil {
		t.Fatalf("FS() = %v with nothing installed; want nil", fs)
	}
}

// TestFS_InstallAndRestore installs a file system the way the power-loss
// harness does, checks FS returns it and that the restore empties the slot.
func TestFS_InstallAndRestore(t *testing.T) {
	mem := vfs.NewMem()
	restore := Default.Set(mem)
	if got := FS(); got != mem {
		t.Fatalf("FS() = %v; want the installed file system", got)
	}

	// The installed file system is the one Pebble would write through.
	fs, ok := FS().(vfs.FS)
	if !ok {
		t.Fatalf("FS() = %T; want the installed vfs.FS", FS())
	}
	f, err := fs.Create("probe", vfs.WriteCategoryUnspecified)
	if err != nil {
		t.Fatalf("Create on the installed FS: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := mem.Stat("probe"); err != nil {
		t.Fatalf("file created through FS() is not on the installed FS: %v", err)
	}

	restore()
	if fs := FS(); fs != nil {
		t.Fatalf("FS() = %v after restore; want nil", fs)
	}
}
