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

// TestApplyConfigToFlags_CORSFromConfig pins that the config file's cors
// section reaches startFlags: no flag moves it, so the config file is its
// only source, and dropping it left the REST server sending no CORS headers
// whatever the section said.
func TestApplyConfigToFlags_CORSFromConfig(t *testing.T) {
	t.Parallel()

	want := qrdbconfig.CORSConfig{
		AllowedOrigins: []string{"https://app.example.com"},
		AllowedHeaders: []string{"Authorization"},
		MaxAge:         600,
	}
	cmd := newStartCmd()
	f := &startFlags{mode: "raft", host: testBindHost}
	applyConfigToFlags(cmd, f, &qrdbconfig.Config{CORS: want})

	assert.Equal(t, want, f.cors)
}

// TestApplyConfigToFlags_CORSAbsentStaysOff pins that a config file with no
// cors section leaves CORS off.
func TestApplyConfigToFlags_CORSAbsentStaysOff(t *testing.T) {
	t.Parallel()

	cmd := newStartCmd()
	f := &startFlags{mode: "raft", host: testBindHost}
	applyConfigToFlags(cmd, f, &qrdbconfig.Config{})

	assert.Empty(t, f.cors.AllowedOrigins)
}

// TestBuildServerConfig_CarriesCORS pins that buildServerConfig hands the
// server the cors section startFlags holds, set or not.
func TestBuildServerConfig_CarriesCORS(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		cors qrdbconfig.CORSConfig
	}{
		{name: "origin listed", cors: qrdbconfig.CORSConfig{AllowedOrigins: []string{"https://app.example.com"}, MaxAge: 600}},
		{name: "default off", cors: qrdbconfig.CORSConfig{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			f := &startFlags{mode: capabilities.ModeStandalone, adminPort: 63002, host: testBindHost, cors: tc.cors}
			cfg, err := buildServerConfig(f)
			require.NoError(t, err)
			assert.Equal(t, tc.cors, cfg.CORS)
		})
	}
}
