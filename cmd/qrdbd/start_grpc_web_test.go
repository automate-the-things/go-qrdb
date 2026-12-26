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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// TestApplyConfigToFlags_GRPCWebFromConfig pins that the config file's
// server.grpc_web section reaches startFlags: no flag moves it, so the config
// file is its only source, and dropping it left gRPC-Web unserved on a node
// whose configuration enabled it.
func TestApplyConfigToFlags_GRPCWebFromConfig(t *testing.T) {
	t.Parallel()

	want := qrdbconfig.GRPCWebConfig{
		Enabled:          true,
		AllowedOrigins:   []string{"https://app.example.com"},
		AllowCredentials: true,
	}
	cmd := newStartCmd()
	f := &startFlags{mode: "raft", host: testBindHost}
	cfg := &qrdbconfig.Config{Server: qrdbconfig.ServerConfig{GRPCWeb: want}}
	applyConfigToFlags(cmd, f, cfg)

	assert.Equal(t, want, f.grpcWeb)
}

// TestApplyConfigToFlags_GRPCWebAbsentStaysOff pins that a config file with
// no server.grpc_web section leaves gRPC-Web off.
func TestApplyConfigToFlags_GRPCWebAbsentStaysOff(t *testing.T) {
	t.Parallel()

	cmd := newStartCmd()
	f := &startFlags{mode: "raft", host: testBindHost}
	applyConfigToFlags(cmd, f, &qrdbconfig.Config{})

	assert.Equal(t, qrdbconfig.GRPCWebConfig{}, f.grpcWeb)
}

// TestBuildServerConfig_CarriesGRPCWeb pins that buildServerConfig hands the
// server the gRPC-Web configuration startFlags holds, enabled or not.
func TestBuildServerConfig_CarriesGRPCWeb(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		web  qrdbconfig.GRPCWebConfig
	}{
		{name: "enabled", web: qrdbconfig.GRPCWebConfig{Enabled: true, AllowedOrigins: []string{"https://app.example.com"}}},
		{name: "default off", web: qrdbconfig.GRPCWebConfig{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			f := &startFlags{mode: capabilities.ModeStandalone, adminPort: 63002, host: testBindHost, grpcWeb: tc.web}
			cfg, err := buildServerConfig(f)
			require.NoError(t, err)
			assert.Equal(t, tc.web, cfg.Server.GRPCWeb)
		})
	}
}
