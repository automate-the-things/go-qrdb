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

package seal

import (
	"testing"
)

func TestSealMode_Constants(t *testing.T) {
	if SealModeAuto != 0 {
		t.Errorf("expected SealModeAuto=0, got %d", SealModeAuto)
	}
	if SealModeShamir != 1 {
		t.Errorf("expected SealModeShamir=1, got %d", SealModeShamir)
	}
}
