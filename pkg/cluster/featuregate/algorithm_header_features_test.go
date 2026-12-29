// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package featuregate

import (
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// TestSupported_ListsAlgorithmHeaderFeatures: each stored form another member
// reads takes its algorithm header under a feature of its own, and this binary
// advertises it under the name the other members know.
func TestSupported_ListsAlgorithmHeaderFeatures(t *testing.T) {
	for f, name := range map[feature.Feature]string{
		KeyWrapAlgorithmHeader: "key-wrap-algorithm-header",
		BackupAlgorithmHeader:  "backup-algorithm-header",
		DEKAlgorithmHeader:     "dek-algorithm-header",
	} {
		if !slices.Contains(Supported(), f) {
			t.Errorf("Supported does not list %s", f)
		}
		if !slices.Contains(SupportedNames(), name) {
			t.Errorf("SupportedNames does not advertise %q", name)
		}
	}
}
