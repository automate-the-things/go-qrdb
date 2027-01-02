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

//go:build !integration

package main

import (
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// TestApplyConfigToFlags_AllowDegradedVolumeBoot: the config file's
// storage.allow_degraded_volume_boot sets the flag when the command line
// did not, and an explicit --allow-degraded-volume-boot on the command
// line wins over the config file (owner ruling 2026-10-06).
func TestApplyConfigToFlags_AllowDegradedVolumeBoot(t *testing.T) {
	cmd, f := newStartCmdWithFlags()
	if f.allowDegradedVolumeBoot || f.storageConfig.AllowDegradedVolumeBoot {
		t.Fatal("allow-degraded-volume-boot must default to false")
	}

	cfg := &qrdbconfig.Config{Storage: qrdbconfig.StorageConfig{AllowDegradedVolumeBoot: true}}
	applyConfigToFlags(cmd, f, cfg)
	if !f.storageConfig.AllowDegradedVolumeBoot {
		t.Fatal("the config file's allow_degraded_volume_boot must be honored when the flag was not set")
	}

	// An explicit --allow-degraded-volume-boot=false on the command line
	// overrides a config file that turned it on.
	cmd, f = newStartCmdWithFlags()
	if err := cmd.Flags().Set("allow-degraded-volume-boot", "false"); err != nil {
		t.Fatal(err)
	}
	applyConfigToFlags(cmd, f, cfg)
	if f.storageConfig.AllowDegradedVolumeBoot {
		t.Fatal("an explicit command-line flag must win over the config file")
	}
}
