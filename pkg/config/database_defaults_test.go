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
	"strings"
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
			wantField: "database_defaults.raft.cluster_mode"},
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

// loadDatabaseDefaults loads a file whose raft block has the lines raft.
func loadDatabaseDefaults(t *testing.T, raft string) (*Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "qrdb.yaml")
	body := "database_defaults:\n  backend: raft\n  replicas: 3\n  raft:\n" + raft + "    state_storage: file\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return Load(path)
}

// TestLoadDatabaseDefaults: a file names the cluster mode cluster_mode, and the
// environment overrides it.
func TestLoadDatabaseDefaults(t *testing.T) {
	const env = "QRDB_DATABASE_DEFAULTS_RAFT_CLUSTER_MODE"
	for _, tc := range []struct{ name, raft, env, want string }{
		{"set", "    cluster_mode: distributed\n", "", "distributed"},
		{"absent", "", "", ""},
		{"environment", "    cluster_mode: distributed\n", "local", "local"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.env != "" {
				t.Setenv(env, tc.env)
			}
			cfg, err := loadDatabaseDefaults(t, tc.raft)
			if err != nil {
				t.Fatalf("Load() = %v", err)
			}
			want := DatabaseDefaults{Backend: "raft", Replicas: 3,
				Raft: DatabaseRaftDefaults{ClusterMode: tc.want, StateStorage: "file"}}
			if cfg.DatabaseDefaults != want {
				t.Fatalf("DatabaseDefaults = %+v, want %+v", cfg.DatabaseDefaults, want)
			}
		})
	}
}

// TestLoadDatabaseDefaults_RefusesOtherSpellings: any other spelling of
// cluster_mode, clusterMode among them, is an unknown key wherever it stands.
func TestLoadDatabaseDefaults_RefusesOtherSpellings(t *testing.T) {
	for _, tc := range []struct{ name, raft, key string }{
		{"clusterMode", "    clusterMode: distributed\n", "clusterMode"},
		{"clusterMode without a value", "    clusterMode:\n", "clusterMode"},
		{"clusterMode merged in", "    <<: {clusterMode: local}\n", "clusterMode"},
		{"both", "    cluster_mode: local\n    clusterMode: local\n", "clusterMode"},
		{"ClusterMode", "    ClusterMode: local\n", "ClusterMode"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadDatabaseDefaults(t, tc.raft)
			var unknown *UnknownFieldError
			if !errors.As(err, &unknown) || unknown.Path != "database_defaults.raft."+tc.key {
				t.Fatalf("Load() = %v, want an *UnknownFieldError on database_defaults.raft.%s", err, tc.key)
			}
		})
	}
}

// TestLoadDatabaseDefaults_RefusesBadValue: a bad cluster mode is refused with
// the key and the value named.
func TestLoadDatabaseDefaults_RefusesBadValue(t *testing.T) {
	_, err := loadDatabaseDefaults(t, "    cluster_mode: global\n")
	var de *DatabaseDefaultsError
	if !errors.As(err, &de) || de.Field != "database_defaults.raft.cluster_mode" {
		t.Fatalf("Load() = %v, want a *DatabaseDefaultsError on database_defaults.raft.cluster_mode", err)
	}
	if !strings.Contains(err.Error(), `database_defaults.raft.cluster_mode "global"`) {
		t.Errorf("Load() = %q, want the key and the value named", err)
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
