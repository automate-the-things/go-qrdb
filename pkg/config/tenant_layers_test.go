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
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
)

func loadYAML(t *testing.T, text string) (*Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "qrdb.yaml")
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return Load(path)
}

// The name of a layer's dimension is one key of tenant.default_quotas.layers
// and tenant.default_entitlements.layers, as the file spells it.
func TestDefaultQuotas_ALayersDottedNameIsOneKey(t *testing.T) {
	cfg, err := loadYAML(t, `
tenant:
  default_quotas:
    max_databases: 7
    layers:
      quicbaas.units: 0
      quicbaas.maxConns: -1
      xkms.keys: 12
  default_entitlements:
    allow_sqlite_vfs: true
    layers:
      xkms.hsm_keys: {granted: true}
      quicbaas.Modes: {names: [a, B]}
`)
	if err != nil {
		t.Fatal(err)
	}
	quotas := cfg.Tenant.DefaultQuotas.ToQuotas()
	if want := map[string]int64{"quicbaas.units": 0, "quicbaas.maxConns": -1, "xkms.keys": 12}; !reflect.DeepEqual(quotas.Layers, want) {
		t.Errorf("default_quotas.layers = %v, want %v", quotas.Layers, want)
	}
	if *quotas.MaxDatabases != 7 {
		t.Errorf("max_databases = %d, want 7", *quotas.MaxDatabases)
	}
	entitlements := cfg.Tenant.DefaultEntitlements.ToEntitlements()
	want := map[string]quota.EntitlementValue{
		"xkms.hsm_keys":  {Granted: true},
		"quicbaas.Modes": {Names: []string{"a", "B"}},
	}
	if !reflect.DeepEqual(entitlements.Layers, want) {
		t.Errorf("default_entitlements.layers = %v, want %v", entitlements.Layers, want)
	}
	if !entitlements.AllowSQLiteVFS {
		t.Error("allow_sqlite_vfs = false, want true")
	}
}

// A file without layers has none, and a value that is no number is refused.
func TestDefaultQuotas_Layers(t *testing.T) {
	cfg, err := loadYAML(t, "tenant:\n  default_quotas:\n    max_databases: 7\n")
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Tenant.DefaultQuotas.ToQuotas().Layers; len(got) != 0 {
		t.Errorf("layers = %v, want none", got)
	}
	if _, err := loadYAML(t, "tenant:\n  default_quotas:\n    layers:\n      quicbaas.units: many\n"); err == nil {
		t.Error("a limit that is no number was accepted")
	}
}
