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

			f := &startFlags{Config: qrdbconfig.Config{Mode: capabilities.ModeStandalone, CORS: tc.cors, Server: qrdbconfig.ServerConfig{AdminPort: 63002, Host: testBindHost}}}
			cfg, err := buildServerConfig(f)
			require.NoError(t, err)
			assert.Equal(t, tc.cors, cfg.CORS)
		})
	}
}
