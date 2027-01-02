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

// Tests for --server-secure-memory-budget-mib / QRDB_SERVER_SECURE_MEMORY_BUDGET_MIB
// / server.secure_memory_budget_mib precedence (go-qrdb#114 review, round 2:
// the setting had no test proving flag/env/file/default resolve in the
// documented order, following the same shape bind_host_test.go already pins
// for --server-host).
package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// TestSecureMemoryBudget_DefaultsToDefaultsLayer proves the flag default is
// the defaults-layer value and not a second, independent literal, and that
// the value is zero: "not configured", so runStart derives the budget from
// the host instead of assuming 64 MiB fits under its RLIMIT_MEMLOCK.
func TestSecureMemoryBudget_DefaultsToDefaultsLayer(t *testing.T) {
	f := resolveWithArgs(t)
	assert.Equal(t, qrdbconfig.DefaultConfig().Server.SecureMemoryBudgetMiB, f.Server.SecureMemoryBudgetMiB)
	assert.Zero(t, f.Server.SecureMemoryBudgetMiB, "an unconfigured budget must reach runStart as 0 so it is derived")
}

// TestSecureMemoryBudget_FromConfigFile: server.secure_memory_budget_mib in
// YAML reaches the resolved flags.
func TestSecureMemoryBudget_FromConfigFile(t *testing.T) {
	cfgPath := writeBindHostConfig(t, `  host: "127.0.0.1"
  admin_port: 19443
  secure_memory_budget_mib: 128`)
	f := resolveWithArgs(t, "--config", cfgPath)
	assert.Equal(t, int64(128), f.Server.SecureMemoryBudgetMiB)
}

// TestSecureMemoryBudget_FromEnv: QRDB_SERVER_SECURE_MEMORY_BUDGET_MIB reaches
// the resolved flags and beats the file.
func TestSecureMemoryBudget_FromEnv(t *testing.T) {
	cfgPath := writeBindHostConfig(t, `  host: "127.0.0.1"
  admin_port: 19443
  secure_memory_budget_mib: 128`)
	t.Setenv("QRDB_SERVER_SECURE_MEMORY_BUDGET_MIB", "256")
	f := resolveWithArgs(t, "--config", cfgPath)
	assert.Equal(t, int64(256), f.Server.SecureMemoryBudgetMiB)
}

// TestSecureMemoryBudget_FlagBeatsEnvAndFile pins the documented precedence
// flags > env > file > defaults on this key.
func TestSecureMemoryBudget_FlagBeatsEnvAndFile(t *testing.T) {
	cfgPath := writeBindHostConfig(t, `  host: "127.0.0.1"
  admin_port: 19443
  secure_memory_budget_mib: 128`)
	t.Setenv("QRDB_SERVER_SECURE_MEMORY_BUDGET_MIB", "256")
	f := resolveWithArgs(t, "--config", cfgPath, "--server-secure-memory-budget-mib", "512")
	assert.Equal(t, int64(512), f.Server.SecureMemoryBudgetMiB)
}

// TestSecureMemoryBudget_InvalidValueFailsConfigValidation proves a negative
// configured value is refused at config load rather than reaching runStart,
// mirroring the other server.* range checks in pkg/config.
func TestSecureMemoryBudget_InvalidValueFailsConfigValidation(t *testing.T) {
	cfgPath := writeBindHostConfig(t, `  host: "127.0.0.1"
  admin_port: 19443
  secure_memory_budget_mib: -1`)
	_, err := resolveStartFlagsErr(t, cfgPath)
	require.Error(t, err)
}

// resolveStartFlagsErr is resolveWithArgs's error-returning counterpart, for
// the one case here that must fail rather than resolve.
func resolveStartFlagsErr(t *testing.T, cfgPath string) (*startFlags, error) {
	t.Helper()
	cmd, f := newStartCmdWithFlags()
	if err := cmd.ParseFlags([]string{"--config", cfgPath}); err != nil {
		return nil, err
	}
	return f, resolveStartFlags(cmd, f)
}
