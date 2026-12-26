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
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestDatabaseDefaultsValidate(t *testing.T) {
	tests := []struct {
		name      string
		d         DatabaseDefaults
		wantField string
	}{
		{name: "empty", d: DatabaseDefaults{}},
		{name: "all set", d: DatabaseDefaults{Backend: "raft", Replicas: 3,
			Raft: DatabaseRaftDefaults{ClusterMode: "distributed", StateStorage: "file"}}},
		{name: "unknown backend", d: DatabaseDefaults{Backend: "rocks"}, wantField: "database_defaults.backend"},
		{name: "negative replicas", d: DatabaseDefaults{Replicas: -1}, wantField: "database_defaults.replicas"},
		{name: "unknown cluster mode", d: DatabaseDefaults{Raft: DatabaseRaftDefaults{ClusterMode: "global"}},
			wantField: "database_defaults.raft.clusterMode"},
		{name: "unknown state storage", d: DatabaseDefaults{Raft: DatabaseRaftDefaults{StateStorage: "raft"}},
			wantField: "database_defaults.raft.state_storage"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.d.Validate()
			if tc.wantField == "" {
				if err != nil {
					t.Fatalf("Validate() = %v, want nil", err)
				}
				return
			}
			var de *DatabaseDefaultsError
			if !errors.As(err, &de) {
				t.Fatalf("Validate() = %v, want *DatabaseDefaultsError", err)
			}
			if de.Field != tc.wantField {
				t.Fatalf("Field = %q, want %q", de.Field, tc.wantField)
			}
		})
	}
}

func TestConfigValidateRefusesBadDatabaseDefaults(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DatabaseDefaults.Backend = "rocks"
	var de *DatabaseDefaultsError
	if err := cfg.Validate(); !errors.As(err, &de) {
		t.Fatalf("Validate() = %v, want *DatabaseDefaultsError", err)
	}
}

func TestLoadDatabaseDefaults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "qrdb.yaml")
	body := "database_defaults:\n  backend: raft\n  replicas: 3\n  raft:\n    clusterMode: distributed\n    state_storage: file\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	want := DatabaseDefaults{Backend: "raft", Replicas: 3,
		Raft: DatabaseRaftDefaults{ClusterMode: "distributed", StateStorage: "file"}}
	if cfg.DatabaseDefaults != want {
		t.Fatalf("DatabaseDefaults = %+v, want %+v", cfg.DatabaseDefaults, want)
	}
}

// TestTenantDefaultsABACPolicies checks the operator's default policy cap
// reaches the domain type unchanged, -1 and unset included.
func TestTenantDefaultsABACPolicies(t *testing.T) {
	for _, limit := range []int64{-1, 0, 4} {
		if q := (TenantQuotaDefaults{MaxABACPolicies: limit}).ToQuotas(); q.MaxABACPolicies != limit {
			t.Fatalf("MaxABACPolicies = %d, want %d", q.MaxABACPolicies, limit)
		}
	}
}

// TestTenantDefaultsSQLiteVFS checks the sqlite-vfs entitlement and the
// SQLite database cap reach the domain types, and that their zero values
// mean "not entitled" and "unlimited".
func TestTenantDefaultsSQLiteVFS(t *testing.T) {
	if q := (TenantQuotaDefaults{}).ToQuotas(); q.MaxSQLiteDatabases != 0 {
		t.Fatalf("zero default MaxSQLiteDatabases = %d, want 0 (unlimited)", q.MaxSQLiteDatabases)
	}
	if e := (TenantEntitlementDefaults{}).ToEntitlements(); e.AllowSQLiteVFS {
		t.Fatal("zero default AllowSQLiteVFS = true, want false")
	}
	if q := (TenantQuotaDefaults{MaxSQLiteDatabases: 4}).ToQuotas(); q.MaxSQLiteDatabases != 4 {
		t.Fatalf("MaxSQLiteDatabases = %d, want 4", q.MaxSQLiteDatabases)
	}
	if e := (TenantEntitlementDefaults{AllowSQLiteVFS: true}).ToEntitlements(); !e.AllowSQLiteVFS {
		t.Fatal("AllowSQLiteVFS = false, want true")
	}
}
