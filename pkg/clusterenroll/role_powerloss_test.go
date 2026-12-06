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

//go:build linux

package clusterenroll

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync/powerloss"
)

// rolePowerLossDirs returns a recorder root, its image directory and a data
// directory under the root that does not exist yet, so persistRole has to
// create it, as it does on a node's first boot.
func rolePowerLossDirs(t *testing.T) (root, image, dataDir string) {
	t.Helper()
	base := t.TempDir()
	root, image = filepath.Join(base, "root"), filepath.Join(base, "image")
	if err := os.MkdirAll(root, 0o750); err != nil {
		t.Fatal(err)
	}
	return root, image, filepath.Join(root, "data")
}

// TestPersistRole_PowerLoss_LeavesNoneOrTheRole cuts the power at every sync
// boundary of persistRole on a data directory it has to create, and after a
// completed call. The role file is the cached path's sole discriminator, so a
// completed persistRole must leave it loadable after a power loss, and a cut
// one must leave no role or the whole one, never a torn or unknown value.
func TestPersistRole_PowerLoss_LeavesNoneOrTheRole(t *testing.T) {
	const want = RoleFirstNode

	root, image, dataDir := rolePowerLossDirs(t)
	r := powerloss.New(t, root, image)
	if err := persistRole(dataDir, want); err != nil {
		t.Fatalf("persistRole: %v", err)
	}
	total := r.Syncs()
	powerloss.Restore(t, root, image)
	got, ok, err := loadRole(dataDir)
	if err != nil || !ok || got != want {
		t.Fatalf("after a completed persistRole and a power loss: loadRole = %q, %v, %v; want %q, true, nil",
			got, ok, err, want)
	}

	for n := 1; n <= total; n++ {
		t.Run(fmt.Sprintf("cut-%d", n), func(t *testing.T) {
			root, image, dataDir := rolePowerLossDirs(t)
			r := powerloss.New(t, root, image)
			r.CutAfter(n, nil)
			if err := persistRole(dataDir, want); err != nil {
				t.Fatalf("persistRole: %v", err)
			}
			if !r.Cut() {
				t.Fatalf("no cut at boundary %d of %d", n, total)
			}
			powerloss.Restore(t, root, image)

			got, ok, err := loadRole(dataDir)
			if err != nil {
				t.Fatalf("boot after the cut: loadRole: %v", err)
			}
			if ok && got != want {
				t.Fatalf("boot after the cut: loadRole = %q; want none or %q", got, want)
			}
		})
	}
}
