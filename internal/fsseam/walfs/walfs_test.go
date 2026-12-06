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

package walfs

import (
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
)

// TestOptions_EmptyInProduction checks Options adds nothing without a test
// installing a file system, so the WAL opens on waldb.DefaultFS().
func TestOptions_EmptyInProduction(t *testing.T) {
	if _, ok := Default.Get(); ok {
		t.Fatal("walfs.Default is installed without a test installing it")
	}
	in := []waldb.Option{waldb.WithFS(waldb.DefaultFS())}
	out := Options(in)
	if len(out) != len(in) {
		t.Fatalf("Options added %d options with nothing installed", len(out)-len(in))
	}
	if got := Options(nil); len(got) != 0 {
		t.Fatalf("Options(nil) = %d options; want none", len(got))
	}
}

// TestOptions_InstallAndRestore installs a file system the way the
// power-loss harness does: Options appends one option without touching
// the caller's backing array, and the restore empties the slot.
func TestOptions_InstallAndRestore(t *testing.T) {
	restore := Default.Set(waldb.DefaultFS())

	backing := make([]waldb.Option, 1, 4)
	backing[0] = waldb.WithFS(waldb.DefaultFS())
	spare := backing[:2]
	spare[1] = nil

	out := Options(backing)
	if len(out) != 2 {
		t.Fatalf("Options = %d options with an FS installed; want 2", len(out))
	}
	if out[1] == nil {
		t.Fatal("Options appended a nil option")
	}
	if spare[1] != nil {
		t.Fatal("Options wrote into the caller's backing array")
	}

	restore()
	if got := Options(backing); len(got) != 1 {
		t.Fatalf("Options = %d options after restore; want 1", len(got))
	}
}
