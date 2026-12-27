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

package capabilities

import "testing"

// TestWireVersion_GetBeforeAndAfterSeal pins that the profile reports the
// build's wire version both from the unsealed fallback and from a sealed
// profile, in either run mode.
func TestWireVersion_GetBeforeAndAfterSeal(t *testing.T) {
	if WireVersion < 1 {
		t.Fatalf("WireVersion = %d, want at least 1", WireVersion)
	}
	for _, mode := range []string{ModeStandalone, ModeRaft} {
		t.Run(mode, func(t *testing.T) {
			Reset()
			t.Cleanup(Reset)

			if got := Get().WireVersion; got != WireVersion {
				t.Fatalf("unsealed Get().WireVersion = %d, want %d", got, WireVersion)
			}
			Seal(Capabilities{Mode: mode, KV: true})
			got := Get()
			if got.WireVersion != WireVersion {
				t.Fatalf("sealed Get().WireVersion = %d, want %d", got.WireVersion, WireVersion)
			}
			if got.Mode != mode {
				t.Fatalf("Mode = %q, want %q", got.Mode, mode)
			}
		})
	}
}

// TestWireVersion_SealOverwritesAnotherValue pins that a composition root
// cannot report a wire version other than the build's.
func TestWireVersion_SealOverwritesAnotherValue(t *testing.T) {
	Reset()
	t.Cleanup(Reset)

	Seal(Capabilities{Mode: ModeRaft, WireVersion: WireVersion + 41})
	if got := Get().WireVersion; got != WireVersion {
		t.Fatalf("Get().WireVersion = %d after sealing %d, want %d", got, WireVersion+41, WireVersion)
	}
}
