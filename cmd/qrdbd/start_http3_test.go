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

package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// TestStartFlags_ZeroValueServesHTTP3 pins that a startFlags built without
// the HTTP/3 field set serves HTTP/3, as the --protocols-http3 default and
// protocols.http3 do, and that turning it off reaches the server config.
func TestStartFlags_ZeroValueServesHTTP3(t *testing.T) {
	t.Parallel()

	on, err := buildServerConfig(&startFlags{Config: qrdbconfig.Config{Mode: capabilities.ModeStandalone, Server: qrdbconfig.ServerConfig{AdminPort: 63002, Host: testBindHost}}})
	require.NoError(t, err)
	assert.True(t, on.Protocols.HTTP3Enabled(), "zero-value startFlags must serve HTTP/3")

	off, err := buildServerConfig(&startFlags{Config: qrdbconfig.Config{Mode: capabilities.ModeStandalone, Server: qrdbconfig.ServerConfig{AdminPort: 63002, Host: testBindHost}, Protocols: qrdbconfig.ProtocolsConfig{HTTP3: qrdbconfig.BoolPtr(false)}}})
	require.NoError(t, err)
	assert.False(t, off.Protocols.HTTP3Enabled(), "--protocols-http3=false must turn HTTP/3 off")
}

// TestStartFlags_EnableHTTP3Flag pins the --protocols-http3 flag: on by default,
// "--protocols-http3=false" turns it off, and a bare "--protocols-http3" turns it on.
func TestStartFlags_EnableHTTP3Flag(t *testing.T) {
	t.Parallel()

	cmd, _ := newStartCmdWithFlags()
	flag := cmd.Flags().Lookup("protocols-http3")
	require.NotNil(t, flag)
	assert.Equal(t, "true", flag.DefValue)
	assert.Equal(t, "bool", flag.Value.Type())

	assert.True(t, resolveWithArgs(t).Protocols.HTTP3Enabled())
	assert.False(t, resolveWithArgs(t, "--protocols-http3=false").Protocols.HTTP3Enabled())
	assert.True(t, resolveWithArgs(t, "--protocols-http3").Protocols.HTTP3Enabled())

	require.Error(t, cmd.ParseFlags([]string{"--protocols-http3=maybe"}))
}

// TestStartFlags_HTTP3Precedence pins that --protocols-http3 beats
// protocols.http3 in the config file, and that the file's value applies when
// the flag is not given, as for --protocols-quic and protocols.quic.
func TestStartFlags_HTTP3Precedence(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		yaml string
		args []string
		want bool
	}{
		{name: "flag off beats file on", yaml: "protocols:\n  http3: true\n", args: []string{"--protocols-http3=false"}, want: false},
		{name: "flag on beats file off", yaml: "protocols:\n  http3: false\n", args: []string{"--protocols-http3=true"}, want: true},
		{name: "file off without flag", yaml: "protocols:\n  http3: false\n", want: false},
		{name: "file on without flag", yaml: "protocols:\n  http3: true\n", want: true},
		{name: "no key no flag", yaml: "protocols:\n  rest: true\n", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(t.TempDir(), "qrdbd.yaml")
			require.NoError(t, os.WriteFile(path, []byte(tc.yaml), 0o600))
			f := resolveWithArgs(t, append([]string{"--config", path, "--mode", capabilities.ModeStandalone}, tc.args...)...)
			cfg, err := buildServerConfig(f)
			require.NoError(t, err)
			assert.Equal(t, tc.want, cfg.Protocols.HTTP3Enabled())
		})
	}
}
