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

package lifecycle_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync/powerloss"
)

// TestClaimRunMode_PowerLoss_KeepsMarker cuts the power at every sync
// boundary of a first ClaimRunMode on a data directory that does not exist
// yet, two levels deep. After each cut the marker is either absent (the claim
// was not yet durable, and claiming again succeeds) or names the mode in full;
// never empty or torn. After the claim's last boundary the marker must be
// there: a claim that returned is durable, data directory and all.
func TestClaimRunMode_PowerLoss_KeepsMarker(t *testing.T) {
	for _, mode := range []string{capabilities.ModeStandalone, capabilities.ModeRaft} {
		t.Run(mode, func(t *testing.T) {
			total := claimBoundaries(t, mode)
			if total == 0 {
				t.Fatal("ClaimRunMode crossed no sync boundary: the marker is never made durable")
			}
			for cut := 1; cut <= total; cut++ {
				t.Run(fmt.Sprintf("cut-%d-of-%d", cut, total), func(t *testing.T) {
					root, image := t.TempDir(), t.TempDir()
					dataDir := filepath.Join(root, "node", "data")
					rec := powerloss.New(t, root, image)
					rec.CutAfter(cut, nil)
					if err := lifecycle.ClaimRunMode(dataDir, mode); err != nil {
						t.Fatalf("ClaimRunMode: %v", err)
					}
					if !rec.Cut() {
						t.Fatalf("boundary %d was never crossed", cut)
					}
					powerloss.Restore(t, root, image)

					marker := filepath.Join(dataDir, ".qrdb-run-mode")
					data, err := os.ReadFile(marker) // #nosec G304 -- the test's own directory
					switch {
					case errors.Is(err, os.ErrNotExist):
						if cut == total {
							t.Fatalf("after the claim's last sync boundary the marker %s is lost", marker)
						}
					case err != nil:
						t.Fatalf("read marker: %v", err)
					case strings.TrimSpace(string(data)) != mode:
						t.Fatalf("marker after the cut = %q, want %q", data, mode)
					}
					if err := lifecycle.ClaimRunMode(dataDir, mode); err != nil {
						t.Fatalf("ClaimRunMode after the power loss: %v", err)
					}
				})
			}
		})
	}
}

// claimBoundaries returns the number of sync boundaries an uncut first claim
// of mode crosses.
func claimBoundaries(t *testing.T, mode string) int {
	t.Helper()
	var n int
	t.Run("count", func(t *testing.T) {
		root := t.TempDir()
		rec := powerloss.New(t, root, t.TempDir())
		if err := lifecycle.ClaimRunMode(filepath.Join(root, "node", "data"), mode); err != nil {
			t.Fatalf("ClaimRunMode: %v", err)
		}
		n = rec.Syncs()
	})
	return n
}
