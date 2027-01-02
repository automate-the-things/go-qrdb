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

import "testing"

// TestLoad_ProtocolsHTTP3FromFile pins protocols.http3 read from the yaml
// file: false turns HTTP/3 off, true and an absent key keep it on.
func TestLoad_ProtocolsHTTP3FromFile(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml string
		want bool
	}{
		{name: "false", yaml: "protocols:\n  http3: false\n", want: false},
		{name: "true", yaml: "protocols:\n  http3: true\n", want: true},
		{name: "absent", yaml: "protocols:\n  rest: true\n", want: true},
		{name: "no protocols section", yaml: "logging:\n  level: info\n", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Load(writeMinimalConfig(t, tc.yaml))
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if got := cfg.Protocols.HTTP3Enabled(); got != tc.want {
				t.Errorf("Protocols.HTTP3Enabled() = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestLoad_ProtocolsHTTP3EnvOverride pins QRDB_PROTOCOLS_HTTP3: it beats the
// file's value either way, and applies when the file has no key.
func TestLoad_ProtocolsHTTP3EnvOverride(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml string
		env  string
		want bool
	}{
		{name: "env false over file true", yaml: "protocols:\n  http3: true\n", env: "false", want: false},
		{name: "env true over file false", yaml: "protocols:\n  http3: false\n", env: "true", want: true},
		{name: "env false over absent key", yaml: "logging:\n  level: info\n", env: "false", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeMinimalConfig(t, tc.yaml)
			t.Setenv("QRDB_PROTOCOLS_HTTP3", tc.env)

			cfg, err := Load(path)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if got := cfg.Protocols.HTTP3Enabled(); got != tc.want {
				t.Errorf("Protocols.HTTP3Enabled() = %v, want %v (QRDB_PROTOCOLS_HTTP3=%s)", got, tc.want, tc.env)
			}
		})
	}
}

// TestProtocolsConfig_HTTP3Enabled pins the nil reading: a ProtocolsConfig
// built without DefaultConfig serves HTTP/3.
func TestProtocolsConfig_HTTP3Enabled(t *testing.T) {
	t.Parallel()

	if !(ProtocolsConfig{}).HTTP3Enabled() {
		t.Error("nil HTTP3 must mean on")
	}
	if !(ProtocolsConfig{HTTP3: BoolPtr(true)}).HTTP3Enabled() {
		t.Error("HTTP3 true must mean on")
	}
	if (ProtocolsConfig{HTTP3: BoolPtr(false)}).HTTP3Enabled() {
		t.Error("HTTP3 false must mean off")
	}
	if !DefaultConfig().Protocols.HTTP3Enabled() {
		t.Error("DefaultConfig must serve HTTP/3")
	}
}
