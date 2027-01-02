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
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/spf13/pflag"
)

// loadSources loads a file holding yaml, unless it is empty, and the flags of
// args.
func loadSources(t *testing.T, yaml string, args ...string) (*Config, error) {
	t.Helper()
	path := ""
	if yaml != "" {
		path = filepath.Join(t.TempDir(), "qrdb.yaml")
		if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	if err := RegisterFlags(flags); err != nil {
		t.Fatal(err)
	}
	if err := flags.Parse(args); err != nil {
		t.Fatal(err)
	}
	return LoadWithFlags(path, flags)
}

// walkErr returns what one step of the unknown-key walk adds to its errors.
func walkErr(step func(errs *errorList)) error {
	var errs errorList
	step(&errs)
	return errs.err()
}

func TestLoadWithFlags_Precedence(t *testing.T) {
	const file = "raft:\n  data_dir: /from/file\n"
	tests := []struct {
		name string
		yaml string
		env  string
		args []string
		want string
	}{
		{name: "default alone", want: "./data"},
		{name: "file over default", yaml: file, want: "/from/file"},
		{name: "environment over file", yaml: file, env: "/from/env", want: "/from/env"},
		{name: "environment with no file", env: "/from/env", want: "/from/env"},
		{name: "flag over environment", yaml: file, env: "/from/env", args: []string{"--raft-data-dir=/from/flag"}, want: "/from/flag"},
		{name: "flag over file", yaml: file, args: []string{"--raft-data-dir=/from/flag"}, want: "/from/flag"},
		{name: "a flag set to the default counts as set", yaml: file, args: []string{"--raft-data-dir=./data"}, want: "./data"},
		{name: "another flag set", yaml: file, args: []string{"--raft-replica-id=2"}, want: "/from/file"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("QRDB_RAFT_DATA_DIR", tc.env)
			cfg, err := loadSources(t, tc.yaml, tc.args...)
			if err != nil {
				t.Fatalf("LoadWithFlags: %v", err)
			}
			if cfg.Raft.DataDir != tc.want {
				t.Fatalf("raft.data_dir = %q, want %q", cfg.Raft.DataDir, tc.want)
			}
		})
	}
}

// A key with no default was not read from the environment before the registry
// named it.
func TestLoad_EnvironmentOfEveryKind(t *testing.T) {
	t.Setenv("QRDB_RAFT_LEASE_READ", "false")
	t.Setenv("QRDB_CORS_ALLOWED_ORIGINS", "https://a.example, https://b.example")
	t.Setenv("QRDB_BOOTSTRAP_JOIN_APPROVAL_POLL_INTERVAL", "3s")
	t.Setenv("QRDB_DATABASES", "[{name: orders, backend: memory}]")
	t.Setenv("QRDB_SERVER_ADMIN_PORT", "7001")
	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Raft.LeaseRead == nil || *cfg.Raft.LeaseRead {
		t.Errorf("raft.lease_read = %v, want false", cfg.Raft.LeaseRead)
	}
	if want := []string{"https://a.example", "https://b.example"}; !reflect.DeepEqual(cfg.CORS.AllowedOrigins, want) {
		t.Errorf("cors.allowed_origins = %v, want %v", cfg.CORS.AllowedOrigins, want)
	}
	if cfg.Bootstrap.JoinApprovalPollInterval != 3*time.Second {
		t.Errorf("bootstrap.join_approval_poll_interval = %v, want 3s", cfg.Bootstrap.JoinApprovalPollInterval)
	}
	if len(cfg.Databases) != 1 || cfg.Databases[0].Name != "orders" {
		t.Errorf("databases = %+v, want orders alone", cfg.Databases)
	}
	if cfg.Server.AdminPort != 7001 {
		t.Errorf("server.admin_port = %d, want 7001", cfg.Server.AdminPort)
	}
}

func TestLoad_ReportsEveryError(t *testing.T) {
	t.Setenv("QRDB_SERVER_GRPC_PORT", "s3cret")
	_, err := loadSources(t, "raft:\n  dta_dir: /x\n  shard: 4\nmcp:\n  port: -1\nlogging:\n  level: loud\n")
	var all *InvalidConfigError
	if !errors.As(err, &all) {
		t.Fatalf("error = %v, want an InvalidConfigError", err)
	}
	var unknown, invalid []string
	for _, e := range all.Errs {
		var u *UnknownFieldError
		var v *ValidationError
		switch {
		case errors.As(e, &u):
			unknown = append(unknown, u.Path)
		case errors.As(e, &v):
			invalid = append(invalid, v.Field)
		default:
			t.Errorf("unexpected error %v", e)
		}
	}
	if want := []string{"raft.dta_dir", "raft.shard"}; !reflect.DeepEqual(unknown, want) {
		t.Errorf("unknown keys = %v, want %v", unknown, want)
	}
	if want := []string{"server.grpc_port", "mcp.port", "logging.level"}; !reflect.DeepEqual(invalid, want) {
		t.Errorf("invalid keys = %v, want %v", invalid, want)
	}
	for _, name := range append(unknown, invalid...) {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("error text does not name %s: %v", name, err)
		}
	}
	if strings.Contains(err.Error(), "s3cret") {
		t.Errorf("error text repeats a value: %v", err)
	}
}

// Each of these sections has a check of its own, and that check goes on after
// its first error too.
func TestValidate_ReportsEveryErrorOfASection(t *testing.T) {
	uid := uint32(7)
	tests := []struct {
		name string
		edit func(*Config)
		want int
	}{
		{"mode", func(c *Config) {
			c.Mode = "standalone"
			c.Raft.Join = true
			c.Raft.Peers = "1=a:1,2=b:1"
		}, 2},
		{"volume pools", func(c *Config) {
			c.Storage.VolumePools = []VolumePoolConfig{{Path: "relative"}, {Name: "b"}}
		}, 3},
		{"peer credentials", func(c *Config) {
			c.Unix.PeerCredentials = []UnixPeerCredential{{User: "a"}, {UID: &uid}}
		}, 2},
		{"rate limit", func(c *Config) {
			c.Transport.ClientRateLimit = ClientRateLimitConfig{
				RatePerSecond:  -1,
				TrustedProxies: []TrustedProxyConfig{{Address: "nowhere"}, {Address: "10.0.0.1", Header: "x"}},
			}
		}, 4},
		{"database defaults", func(c *Config) {
			c.DatabaseDefaults.Backend = "tape"
			c.DatabaseDefaults.Replicas = -1
		}, 2},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			tc.edit(cfg)
			var all *InvalidConfigError
			if err := cfg.Validate(); !errors.As(err, &all) || len(all.Errs) != tc.want {
				t.Fatalf("Validate() = %v, want %d errors", err, tc.want)
			}
		})
	}
}

func TestLoad_UnknownKeyInsideAnEnvironmentList(t *testing.T) {
	t.Setenv("QRDB_DATABASES", "[{name: orders, backnd: memory}]")
	_, err := Load("")
	var unknown *UnknownFieldError
	if !errors.As(err, &unknown) || unknown.Path != "databases[0].backnd" || unknown.File != "QRDB_DATABASES" {
		t.Fatalf("error = %v, want databases[0].backnd of QRDB_DATABASES refused", err)
	}
}

func TestRegisterFlags_OneForEveryKey(t *testing.T) {
	keys, err := configKeys()
	if err != nil {
		t.Fatal(err)
	}
	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	if err := RegisterFlags(flags); err != nil {
		t.Fatal(err)
	}
	count := 0
	flags.VisitAll(func(*pflag.Flag) { count++ })
	if count != len(keys) {
		t.Errorf("%d flags for %d keys", count, len(keys))
	}
	variables := map[string]string{}
	for _, key := range keys {
		if other, taken := variables[envName(key.name)]; taken {
			t.Errorf("%s and %s share the variable %s", key.name, other, envName(key.name))
		}
		variables[envName(key.name)] = key.name

		flag := flags.Lookup(flagName(key.name))
		if flag == nil {
			t.Errorf("%s has no flag", key.name)
			continue
		}
		if flag.Hidden != (key.scope == scopeCluster) {
			t.Errorf("--%s hidden = %v, scope %s", flag.Name, flag.Hidden, key.scope)
		}
		// The default a flag shows parses back to the key's default.
		if flag.DefValue == "" {
			continue
		}
		if err := flag.Value.Set(flag.DefValue); err != nil {
			t.Errorf("--%s refuses its own default: %v", flag.Name, err)
			continue
		}
		flag.Changed = true
		value, ok := setFlagValue(flags, key.name)
		if !ok || !reflect.DeepEqual(value.Interface(), key.defaultValue) {
			t.Errorf("--%s default reads back as %v, want %v", flag.Name, value, key.defaultValue)
		}
		// The field is found under the key's name and takes the value.
		cfg := &Config{}
		fieldOfKey(reflect.ValueOf(cfg).Elem(), key.name).Set(value)
		if reflect.DeepEqual(cfg, &Config{}) != value.IsZero() {
			t.Errorf("%s did not reach its field", key.name)
		}
	}
}

func TestReferenceTable_OneRowForEveryKey(t *testing.T) {
	keys, err := configKeys()
	if err != nil {
		t.Fatal(err)
	}
	table, err := ReferenceTable()
	if err != nil {
		t.Fatal(err)
	}
	rows := strings.Split(strings.TrimSpace(table), "\n")[2:]
	if len(rows) != len(keys) {
		t.Fatalf("%d rows for %d keys", len(rows), len(keys))
	}
	for i, key := range keys {
		if !strings.HasPrefix(rows[i], "| `"+key.name+"` | `--"+flagName(key.name)+"` | `"+envName(key.name)+"` | ") || strings.Count(rows[i], " |") != 6 {
			t.Errorf("row of %s = %s", key.name, rows[i])
		}
	}
}

func TestRegisterFlags_RefusesAValueOfAnotherType(t *testing.T) {
	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	if err := RegisterFlags(flags); err != nil {
		t.Fatal(err)
	}
	for _, arg := range []string{
		"--server-admin-port=many", "--raft-join=perhaps", "--raft-replica-id=-1",
		"--bootstrap-join-approval-poll-interval=soon", "--databases={", "--no-such-key=1",
	} {
		if err := flags.Parse([]string{arg}); err == nil {
			t.Errorf("%s was accepted", arg)
		}
	}
}

func TestKeySet(t *testing.T) {
	tests := []struct {
		name string
		env  string
		args []string
		key  string
		want bool
	}{
		{name: "nothing set", key: "seal.strategy"},
		{name: "its flag", args: []string{"--seal-strategy=shamir"}, key: "seal.strategy", want: true},
		{name: "its flag set to the default", args: []string{"--raft-data-dir=./data"}, key: "raft.data_dir", want: true},
		{name: "its variable", env: "QRDB_SEAL_STRATEGY", key: "seal.strategy", want: true},
		{name: "a key of the section", args: []string{"--seal-strategy=shamir"}, key: "seal", want: true},
		{name: "a variable of the section", env: "QRDB_SEAL_STRATEGY", key: "seal", want: true},
		{name: "another key", args: []string{"--seal-strategy=shamir"}, key: "seal.enabled"},
		{name: "another section", args: []string{"--raft-data-dir=/x"}, key: "seal"},
		{name: "a variable of the prefix that names no key", env: "QRDB_SEAL_OTHER", key: "seal"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.env != "" {
				t.Setenv(tc.env, "shamir")
			}
			flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
			if err := RegisterFlags(flags); err != nil {
				t.Fatal(err)
			}
			if err := flags.Parse(tc.args); err != nil {
				t.Fatal(err)
			}
			if got := KeySet(flags, tc.key); got != tc.want {
				t.Fatalf("KeySet(%s) = %v, want %v", tc.key, got, tc.want)
			}
		})
	}
}

func TestLoad_JoinListenerTakesTheHostOfTheServer(t *testing.T) {
	const enabled = "server:\n  host: 10.0.0.5\nseal:\n  enabled: true\n  strategy: none\n" +
		"cluster_join:\n  enabled: true\n"
	cfg, err := loadSources(t, enabled)
	if err != nil {
		t.Fatalf("LoadWithFlags: %v", err)
	}
	if cfg.ClusterJoin.ListenHost != "10.0.0.5" {
		t.Errorf("cluster_join.listen_host = %q, want the host of the server", cfg.ClusterJoin.ListenHost)
	}
	cfg, err = loadSources(t, enabled+"  listen_host: 10.0.0.6\n")
	if err != nil {
		t.Fatalf("LoadWithFlags: %v", err)
	}
	if cfg.ClusterJoin.ListenHost != "10.0.0.6" {
		t.Errorf("cluster_join.listen_host = %q, want its own host", cfg.ClusterJoin.ListenHost)
	}
}
