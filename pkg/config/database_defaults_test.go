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

// TestLoadDatabaseDefaults: a file may name the cluster mode cluster_mode or,
// as before, clusterMode, with the same result.
func TestLoadDatabaseDefaults(t *testing.T) {
	for _, tc := range []struct{ name, raft, want string }{
		{"present name", "    cluster_mode: distributed\n", "distributed"},
		{"former name", "    clusterMode: distributed\n", "distributed"},
		{"former name merged in", "    <<: {clusterMode: distributed}\n", "distributed"},
		{"former name without a value", "    clusterMode:\n", ""},
		{"neither", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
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

// TestLoadDatabaseDefaults_FormerNameEnv: the environment still overrides a
// cluster mode the file gives under its former name, by either name.
func TestLoadDatabaseDefaults_FormerNameEnv(t *testing.T) {
	for _, name := range []string{"QRDB_DATABASE_DEFAULTS_RAFT_CLUSTERMODE", "QRDB_DATABASE_DEFAULTS_RAFT_CLUSTER_MODE"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, "local")
			cfg, err := loadDatabaseDefaults(t, "    clusterMode: distributed\n")
			if err != nil {
				t.Fatalf("Load() = %v", err)
			}
			if got := cfg.DatabaseDefaults.Raft.ClusterMode; got != "local" {
				t.Fatalf("ClusterMode = %q, want local", got)
			}
		})
	}
}

// TestLoadDatabaseDefaults_Refuses: both names in one file, a former name's
// bad value, and any other spelling are refused, each naming its key.
func TestLoadDatabaseDefaults_Refuses(t *testing.T) {
	for _, tc := range []struct {
		name, raft string
	}{
		{"both names", "    cluster_mode: local\n    clusterMode: local\n"},
		{"both names, one without a value", "    cluster_mode: local\n    clusterMode:\n"},
		{"both names, one merged in", "    <<: {clusterMode: local}\n    cluster_mode: local\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadDatabaseDefaults(t, tc.raft)
			var ve *ValidationError
			if !errors.As(err, &ve) || ve.Field != "database_defaults.raft.cluster_mode" {
				t.Fatalf("Load() = %v, want a *ValidationError on database_defaults.raft.cluster_mode", err)
			}
		})
	}
	_, err := loadDatabaseDefaults(t, "    clusterMode: global\n")
	var de *DatabaseDefaultsError
	if !errors.As(err, &de) || de.Field != "database_defaults.raft.cluster_mode" {
		t.Errorf("Load() with a bad value = %v, want a *DatabaseDefaultsError on database_defaults.raft.cluster_mode", err)
	} else if !strings.Contains(err.Error(), `database_defaults.raft.cluster_mode "global"`) {
		t.Errorf("Load() with a bad value = %q, want the key and the value named", err)
	}
	_, err = loadDatabaseDefaults(t, "    ClusterMode: local\n")
	var unknown *UnknownFieldError
	if !errors.As(err, &unknown) || unknown.Path != "database_defaults.raft.ClusterMode" {
		t.Errorf("Load() with another spelling = %v, want an *UnknownFieldError", err)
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
