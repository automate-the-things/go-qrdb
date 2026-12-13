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
// the HTTP/3 field set serves HTTP/3, as the --enable-http3 default and
// protocols.http3 do, and that turning it off reaches the server config.
func TestStartFlags_ZeroValueServesHTTP3(t *testing.T) {
	t.Parallel()

	on, err := buildServerConfig(&startFlags{mode: capabilities.ModeStandalone, adminPort: 63002, host: testBindHost})
	require.NoError(t, err)
	assert.True(t, on.Protocols.HTTP3Enabled(), "zero-value startFlags must serve HTTP/3")

	off, err := buildServerConfig(&startFlags{mode: capabilities.ModeStandalone, adminPort: 63002, host: testBindHost, disableHTTP3: true})
	require.NoError(t, err)
	assert.False(t, off.Protocols.HTTP3Enabled(), "--enable-http3=false must turn HTTP/3 off")
}

// TestStartFlags_EnableHTTP3Flag pins the --enable-http3 flag: on by default,
// "--enable-http3=false" turns it off, and a bare "--enable-http3" turns it on.
func TestStartFlags_EnableHTTP3Flag(t *testing.T) {
	t.Parallel()

	cmd, f := newStartCmdWithFlags()
	flag := cmd.Flags().Lookup("enable-http3")
	require.NotNil(t, flag)
	assert.Equal(t, "true", flag.DefValue)
	assert.Equal(t, "bool", flag.Value.Type())
	assert.False(t, f.disableHTTP3)

	require.NoError(t, cmd.ParseFlags([]string{"--enable-http3=false"}))
	assert.True(t, f.disableHTTP3)
	assert.Equal(t, "false", flag.Value.String())

	require.NoError(t, cmd.ParseFlags([]string{"--enable-http3"}))
	assert.False(t, f.disableHTTP3)

	require.Error(t, cmd.ParseFlags([]string{"--enable-http3=maybe"}))
}

// TestApplyConfigToFlags_HTTP3Precedence pins that --enable-http3 beats
// protocols.http3 in the config file, and that the file's value applies when
// the flag is not given, as for --enable-quic and protocols.quic.
func TestApplyConfigToFlags_HTTP3Precedence(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		yaml string
		args []string
		want bool
	}{
		{name: "flag off beats file on", yaml: "protocols:\n  http3: true\n", args: []string{"--enable-http3=false"}, want: false},
		{name: "flag on beats file off", yaml: "protocols:\n  http3: false\n", args: []string{"--enable-http3=true"}, want: true},
		{name: "file off without flag", yaml: "protocols:\n  http3: false\n", want: false},
		{name: "file on without flag", yaml: "protocols:\n  http3: true\n", want: true},
		{name: "no key no flag", yaml: "protocols:\n  rest: true\n", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(t.TempDir(), "qrdbd.yaml")
			require.NoError(t, os.WriteFile(path, []byte(tc.yaml), 0o600))
			loaded, err := qrdbconfig.Load(path)
			require.NoError(t, err)

			cmd, f := newStartCmdWithFlags()
			require.NoError(t, cmd.ParseFlags(tc.args))
			f.mode, f.adminPort, f.host = capabilities.ModeStandalone, 63002, testBindHost
			applyConfigToFlags(cmd, f, loaded)
			cfg, err := buildServerConfig(f)
			require.NoError(t, err)
			assert.Equal(t, tc.want, cfg.Protocols.HTTP3Enabled())
		})
	}
}
