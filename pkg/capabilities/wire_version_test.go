package capabilities

import "testing"

// TestWireVersion_GetBeforeAndAfterSeal pins that the profile reports the
// build's wire version both from the unsealed fallback and from a sealed
// profile, in either run mode.
func TestWireVersion_GetBeforeAndAfterSeal(t *testing.T) {
	// 2: the MCP transaction and batch tools carry key and range_end as
	// base64 (a breaking MCP JSON change). A further breaking change raises
	// this pin with the constant.
	if WireVersion != 2 {
		t.Fatalf("WireVersion = %d, want 2", WireVersion)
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
