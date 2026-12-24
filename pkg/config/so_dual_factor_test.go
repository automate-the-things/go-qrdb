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

package config

import (
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

// TestAuthConfig_SODualFactor_DefaultOff verifies the SO dual-factor
// flag defaults to false so enabling the feature is always an explicit
// operator decision.
func TestAuthConfig_SODualFactor_DefaultOff(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.Auth.SODualFactor {
		t.Fatal("auth.so_dual_factor must default to false")
	}
}

// TestAuthConfig_SODualFactor_YAMLRoundTrip verifies the flag parses
// from its documented YAML key.
func TestAuthConfig_SODualFactor_YAMLRoundTrip(t *testing.T) {
	var cfg Config
	src := "auth:\n  so_dual_factor: true\n"
	if err := gocodecyaml.New[Config]().Unmarshal([]byte(src), &cfg); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !cfg.Auth.SODualFactor {
		t.Fatal("auth.so_dual_factor: true did not parse")
	}

	var off Config
	if err := gocodecyaml.New[Config]().Unmarshal([]byte("auth:\n  so_dual_factor: false\n"), &off); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if off.Auth.SODualFactor {
		t.Fatal("auth.so_dual_factor: false did not parse")
	}
}
