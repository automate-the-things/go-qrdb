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
	"strings"
	"testing"
	"time"
)

// validSQLConfig returns a Config that passes Validate with MySQL protocol
// enabled. It satisfies all prerequisites: TLS enabled with cert/key paths,
// auth enabled with admin username and default tenant, and SQL defaults set.
func validSQLConfig() *Config {
	cfg := validConfig()
	cfg.Protocols.MySQL = true
	cfg.TLS.Enabled = true
	cfg.TLS.CertFile = "/etc/tls/cert.pem"
	cfg.TLS.KeyFile = "/etc/tls/key.pem"
	cfg.Auth.Enabled = BoolPtr(true)
	cfg.Auth.AdminUsername = "admin"
	cfg.Auth.DefaultTenant = "system"
	cfg.SQL.DefaultDatabase = "qrdb"
	cfg.SQL.MaxConnections = 100
	cfg.SQL.QueryTimeout = "30s"
	return cfg
}

// ---------------------------------------------------------------------------
// SQL protocol requires TLS
// ---------------------------------------------------------------------------

func TestValidate_MySQL_RequiresTLS(t *testing.T) {
	cfg := validSQLConfig()
	cfg.Protocols.MySQL = true
	cfg.TLS.Enabled = false

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error when MySQL enabled without TLS")
	}

	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("expected *ValidationError, got %T: %v", err, err)
	}
	if ve.Field != "tls.enabled" {
		t.Errorf("Field: got %q, want %q", ve.Field, "tls.enabled")
	}
	if !strings.Contains(ve.Reason, "TLS must be enabled") {
		t.Errorf("Reason: got %q, want substring %q", ve.Reason, "TLS must be enabled")
	}
}

func TestValidate_PgSQL_RequiresTLS(t *testing.T) {
	cfg := validSQLConfig()
	cfg.Protocols.MySQL = false
	cfg.Protocols.PostgreSQL = true
	cfg.TLS.Enabled = false

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error when PostgreSQL enabled without TLS")
	}

	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("expected *ValidationError, got %T: %v", err, err)
	}
	if ve.Field != "tls.enabled" {
		t.Errorf("Field: got %q, want %q", ve.Field, "tls.enabled")
	}
	if !strings.Contains(ve.Reason, "TLS must be enabled") {
		t.Errorf("Reason: got %q, want substring %q", ve.Reason, "TLS must be enabled")
	}
}

// ---------------------------------------------------------------------------
// SQL protocol requires auth
// ---------------------------------------------------------------------------

func TestValidate_MySQL_RequiresAuth(t *testing.T) {
	cfg := validSQLConfig()
	cfg.Protocols.MySQL = true
	cfg.Auth.Enabled = BoolPtr(false)

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error when MySQL enabled without auth")
	}

	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("expected *ValidationError, got %T: %v", err, err)
	}
	if ve.Field != "auth.enabled" {
		t.Errorf("Field: got %q, want %q", ve.Field, "auth.enabled")
	}
	if !strings.Contains(ve.Reason, "auth must be enabled") {
		t.Errorf("Reason: got %q, want substring %q", ve.Reason, "auth must be enabled")
	}
}

func TestValidate_PgSQL_RequiresAuth(t *testing.T) {
	cfg := validSQLConfig()
	cfg.Protocols.MySQL = false
	cfg.Protocols.PostgreSQL = true
	cfg.Auth.Enabled = BoolPtr(false)

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error when PostgreSQL enabled without auth")
	}

	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("expected *ValidationError, got %T: %v", err, err)
	}
	if ve.Field != "auth.enabled" {
		t.Errorf("Field: got %q, want %q", ve.Field, "auth.enabled")
	}
	if !strings.Contains(ve.Reason, "auth must be enabled") {
		t.Errorf("Reason: got %q, want substring %q", ve.Reason, "auth must be enabled")
	}
}

// ---------------------------------------------------------------------------
// SQL protocol requires default database
// ---------------------------------------------------------------------------

func TestValidate_SQL_EmptyDefaultDatabase(t *testing.T) {
	cfg := validSQLConfig()
	cfg.SQL.DefaultDatabase = ""

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error when SQL protocol enabled with empty default_database")
	}

	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("expected *ValidationError, got %T: %v", err, err)
	}
	if ve.Field != "sql.default_database" {
		t.Errorf("Field: got %q, want %q", ve.Field, "sql.default_database")
	}
	if !strings.Contains(ve.Reason, "must not be empty when SQL protocols are enabled") {
		t.Errorf("Reason: got %q, want substring %q", ve.Reason, "must not be empty when SQL protocols are enabled")
	}
}

// ---------------------------------------------------------------------------
// SQL valid config
// ---------------------------------------------------------------------------

func TestValidate_SQL_ValidConfig(t *testing.T) {
	cfg := validSQLConfig()

	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected no error for valid SQL config, got %v", err)
	}
}

func TestValidate_SQL_ValidConfig_PostgreSQL(t *testing.T) {
	cfg := validSQLConfig()
	cfg.Protocols.MySQL = false
	cfg.Protocols.PostgreSQL = true

	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected no error for valid PostgreSQL config, got %v", err)
	}
}

func TestValidate_SQL_ValidConfig_BothProtocols(t *testing.T) {
	cfg := validSQLConfig()
	cfg.Protocols.MySQL = true
	cfg.Protocols.PostgreSQL = true

	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected no error when both MySQL and PostgreSQL are enabled with valid config, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// SQL max connections
// ---------------------------------------------------------------------------

func TestValidate_SQL_NegativeMaxConnections(t *testing.T) {
	cfg := validConfig()
	cfg.SQL.MaxConnections = -1

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error for negative max_connections")
	}

	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("expected *ValidationError, got %T: %v", err, err)
	}
	if ve.Field != "sql.max_connections" {
		t.Errorf("Field: got %q, want %q", ve.Field, "sql.max_connections")
	}
	if !strings.Contains(ve.Reason, "must not be negative") {
		t.Errorf("Reason: got %q, want substring %q", ve.Reason, "must not be negative")
	}
}

func TestValidate_SQL_ZeroMaxConnections(t *testing.T) {
	cfg := validConfig()
	cfg.SQL.MaxConnections = 0

	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected no error for zero max_connections (unlimited), got %v", err)
	}
}

// ---------------------------------------------------------------------------
// SQL query timeout
// ---------------------------------------------------------------------------

func TestValidate_SQL_InvalidQueryTimeout(t *testing.T) {
	cfg := validConfig()
	cfg.SQL.QueryTimeout = "invalid"

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error for invalid query_timeout")
	}

	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("expected *ValidationError, got %T: %v", err, err)
	}
	if ve.Field != "sql.query_timeout" {
		t.Errorf("Field: got %q, want %q", ve.Field, "sql.query_timeout")
	}
	if !strings.Contains(ve.Reason, "must be a valid Go duration string") {
		t.Errorf("Reason: got %q, want substring %q", ve.Reason, "must be a valid Go duration string")
	}
}

func TestValidate_SQL_ValidQueryTimeout(t *testing.T) {
	cfg := validConfig()
	cfg.SQL.QueryTimeout = "30s"

	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected no error for valid query_timeout, got %v", err)
	}
}

func TestValidate_SQL_EmptyQueryTimeout(t *testing.T) {
	cfg := validConfig()
	cfg.SQL.QueryTimeout = ""

	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected no error for empty query_timeout (skips parsing), got %v", err)
	}
}

func TestValidate_SQL_QueryTimeout_VariousDurations(t *testing.T) {
	durations := []string{"1s", "500ms", "5m", "1h30m", "100us"}
	for _, d := range durations {
		t.Run(d, func(t *testing.T) {
			cfg := validConfig()
			cfg.SQL.QueryTimeout = d
			if err := cfg.Validate(); err != nil {
				t.Errorf("expected no error for query_timeout=%q, got %v", d, err)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// SQL wait timeout / write timeout
// ---------------------------------------------------------------------------

func TestValidate_SQL_InvalidWaitTimeout(t *testing.T) {
	cfg := validConfig()
	cfg.SQL.WaitTimeout = "invalid"

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error for invalid wait_timeout")
	}

	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("expected *ValidationError, got %T: %v", err, err)
	}
	if ve.Field != "sql.wait_timeout" {
		t.Errorf("Field: got %q, want %q", ve.Field, "sql.wait_timeout")
	}
	if !strings.Contains(ve.Reason, "must be a valid Go duration string") {
		t.Errorf("Reason: got %q, want substring %q", ve.Reason, "must be a valid Go duration string")
	}
}

func TestValidate_SQL_InvalidWriteTimeout(t *testing.T) {
	cfg := validConfig()
	cfg.SQL.WriteTimeout = "invalid"

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error for invalid write_timeout")
	}

	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("expected *ValidationError, got %T: %v", err, err)
	}
	if ve.Field != "sql.write_timeout" {
		t.Errorf("Field: got %q, want %q", ve.Field, "sql.write_timeout")
	}
	if !strings.Contains(ve.Reason, "must be a valid Go duration string") {
		t.Errorf("Reason: got %q, want substring %q", ve.Reason, "must be a valid Go duration string")
	}
}

// TestSQLConfig_WaitTimeoutDuration: unset is the default, "0" disables the
// bound, a duration is itself, and a malformed or negative one is refused --
// by the accessor the MySQL listener reads and by Validate alike.
func TestSQLConfig_WaitTimeoutDuration(t *testing.T) {
	for in, want := range map[string]time.Duration{"": DefaultSQLWaitTimeout, "0": 0, "45s": 45 * time.Second} {
		got, err := SQLConfig{WaitTimeout: in}.WaitTimeoutDuration()
		if err != nil || got != want {
			t.Errorf("WaitTimeoutDuration(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, bad := range []string{"invalid", "-5s"} {
		var ve *ValidationError
		if _, err := (SQLConfig{WaitTimeout: bad}).WaitTimeoutDuration(); !errors.As(err, &ve) || ve.Field != "sql.wait_timeout" {
			t.Errorf("WaitTimeoutDuration(%q) err = %v, want a sql.wait_timeout ValidationError", bad, err)
		}
	}
	cfg := validSQLConfig()
	cfg.SQL.WaitTimeout = "-1s"
	var ve *ValidationError
	if err := cfg.Validate(); !errors.As(err, &ve) || ve.Field != "sql.wait_timeout" {
		t.Fatalf("Validate with a negative wait_timeout = %v", err)
	}
}

// TestSQLConfig_WriteTimeoutDuration mirrors TestSQLConfig_WaitTimeoutDuration
// for WriteTimeout.
func TestSQLConfig_WriteTimeoutDuration(t *testing.T) {
	for in, want := range map[string]time.Duration{"": DefaultSQLWriteTimeout, "0": 0, "45s": 45 * time.Second} {
		got, err := SQLConfig{WriteTimeout: in}.WriteTimeoutDuration()
		if err != nil || got != want {
			t.Errorf("WriteTimeoutDuration(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, bad := range []string{"invalid", "-5s"} {
		var ve *ValidationError
		if _, err := (SQLConfig{WriteTimeout: bad}).WriteTimeoutDuration(); !errors.As(err, &ve) || ve.Field != "sql.write_timeout" {
			t.Errorf("WriteTimeoutDuration(%q) err = %v, want a sql.write_timeout ValidationError", bad, err)
		}
	}
	cfg := validSQLConfig()
	cfg.SQL.WriteTimeout = "-1s"
	var ve *ValidationError
	if err := cfg.Validate(); !errors.As(err, &ve) || ve.Field != "sql.write_timeout" {
		t.Fatalf("Validate with a negative write_timeout = %v", err)
	}
}

// ---------------------------------------------------------------------------
// MySQL port validation
// ---------------------------------------------------------------------------

func TestValidate_MySQLPort_Invalid(t *testing.T) {
	tests := []struct {
		name string
		port int
	}{
		{name: "negative", port: -1},
		{name: "too_large", port: 99999},
		{name: "exceeds_max", port: 65536},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validConfig()
			cfg.Server.MySQLPort = tc.port

			err := cfg.Validate()
			if err == nil {
				t.Fatalf("expected validation error for MySQLPort=%d", tc.port)
			}

			var ve *ValidationError
			if !errors.As(err, &ve) {
				t.Fatalf("expected *ValidationError, got %T: %v", err, err)
			}
			if ve.Field != "server.mysql_port" {
				t.Errorf("Field: got %q, want %q", ve.Field, "server.mysql_port")
			}
			if !strings.Contains(ve.Reason, "must be between 0 and 65535") {
				t.Errorf("Reason: got %q, want substring %q", ve.Reason, "must be between 0 and 65535")
			}
		})
	}
}

func TestValidate_MySQLPort_Valid(t *testing.T) {
	tests := []struct {
		name string
		port int
	}{
		{name: "zero", port: 0},
		{name: "default", port: 3306},
		{name: "max", port: 65535},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validConfig()
			cfg.Server.MySQLPort = tc.port

			if err := cfg.Validate(); err != nil {
				t.Fatalf("expected no error for MySQLPort=%d, got %v", tc.port, err)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// PgSQL port validation
// ---------------------------------------------------------------------------

func TestValidate_PgSQLPort_Invalid(t *testing.T) {
	tests := []struct {
		name string
		port int
	}{
		{name: "negative", port: -1},
		{name: "too_large", port: 99999},
		{name: "exceeds_max", port: 65536},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validConfig()
			cfg.Server.PgSQLPort = tc.port

			err := cfg.Validate()
			if err == nil {
				t.Fatalf("expected validation error for PgSQLPort=%d", tc.port)
			}

			var ve *ValidationError
			if !errors.As(err, &ve) {
				t.Fatalf("expected *ValidationError, got %T: %v", err, err)
			}
			if ve.Field != "server.pgsql_port" {
				t.Errorf("Field: got %q, want %q", ve.Field, "server.pgsql_port")
			}
			if !strings.Contains(ve.Reason, "must be between 0 and 65535") {
				t.Errorf("Reason: got %q, want substring %q", ve.Reason, "must be between 0 and 65535")
			}
		})
	}
}

func TestValidate_PgSQLPort_Valid(t *testing.T) {
	tests := []struct {
		name string
		port int
	}{
		{name: "zero", port: 0},
		{name: "default", port: 5432},
		{name: "max", port: 65535},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validConfig()
			cfg.Server.PgSQLPort = tc.port

			if err := cfg.Validate(); err != nil {
				t.Fatalf("expected no error for PgSQLPort=%d, got %v", tc.port, err)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// DefaultConfig SQL defaults
// ---------------------------------------------------------------------------

func TestDefaultConfig_SQLDefaults(t *testing.T) {
	cfg := DefaultConfig()

	if cfg.SQL.DefaultDatabase != "qrdb" {
		t.Errorf("SQL.DefaultDatabase: got %q, want %q", cfg.SQL.DefaultDatabase, "qrdb")
	}
	if cfg.SQL.MaxConnections != 100 {
		t.Errorf("SQL.MaxConnections: got %d, want 100", cfg.SQL.MaxConnections)
	}
	if cfg.SQL.QueryTimeout != "30s" {
		t.Errorf("SQL.QueryTimeout: got %q, want %q", cfg.SQL.QueryTimeout, "30s")
	}
	if cfg.SQL.WaitTimeout != "8h" {
		t.Errorf("SQL.WaitTimeout: got %q, want %q", cfg.SQL.WaitTimeout, "8h")
	}
	if cfg.SQL.WriteTimeout != "60s" {
		t.Errorf("SQL.WriteTimeout: got %q, want %q", cfg.SQL.WriteTimeout, "60s")
	}
}

func TestDefaultConfig_SQLPortDefaults(t *testing.T) {
	cfg := DefaultConfig()

	if cfg.Server.MySQLPort != 3306 {
		t.Errorf("Server.MySQLPort: got %d, want 3306", cfg.Server.MySQLPort)
	}
	if cfg.Server.PgSQLPort != 5432 {
		t.Errorf("Server.PgSQLPort: got %d, want 5432", cfg.Server.PgSQLPort)
	}
}

func TestDefaultConfig_SQLProtocolsDisabled(t *testing.T) {
	cfg := DefaultConfig()

	if cfg.Protocols.MySQL {
		t.Error("Protocols.MySQL: got true, want false (disabled by default)")
	}
	if cfg.Protocols.PostgreSQL {
		t.Error("Protocols.PostgreSQL: got true, want false (disabled by default)")
	}
}

// TestSQLConfig_QueryTimeoutDuration: unset is the default, "0" disables the
// timeout, a duration is itself, and a malformed or negative one is refused --
// by the accessor the MySQL listener reads and by Validate alike.
func TestSQLConfig_QueryTimeoutDuration(t *testing.T) {
	for in, want := range map[string]time.Duration{"": DefaultSQLQueryTimeout, "0": 0, "45s": 45 * time.Second} {
		got, err := SQLConfig{QueryTimeout: in}.QueryTimeoutDuration()
		if err != nil || got != want {
			t.Errorf("QueryTimeoutDuration(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, bad := range []string{"invalid", "-5s"} {
		var ve *ValidationError
		if _, err := (SQLConfig{QueryTimeout: bad}).QueryTimeoutDuration(); !errors.As(err, &ve) || ve.Field != "sql.query_timeout" {
			t.Errorf("QueryTimeoutDuration(%q) err = %v, want a sql.query_timeout ValidationError", bad, err)
		}
	}
	cfg := validSQLConfig()
	cfg.SQL.QueryTimeout = "-1s"
	var ve *ValidationError
	if err := cfg.Validate(); !errors.As(err, &ve) || ve.Field != "sql.query_timeout" {
		t.Fatalf("Validate with a negative query_timeout = %v", err)
	}
}
