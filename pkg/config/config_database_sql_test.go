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

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

func TestConfig_Validate_DatabaseSQLConcurrency(t *testing.T) {
	for _, mode := range []string{"", "optimistic", "pessimistic"} {
		cfg := validConfig()
		cfg.Databases = []DatabaseConfig{{Name: "shop", Backend: "pebble", SQL: &DatabaseSQLConfig{Concurrency: mode}}}
		if err := cfg.Validate(); err != nil {
			t.Errorf("Validate(%q) = %v, want nil", mode, err)
		}
	}

	cfg := validConfig()
	cfg.Databases = []DatabaseConfig{{Name: "shop", Backend: "pebble", SQL: &DatabaseSQLConfig{Concurrency: "eager"}}}
	err := cfg.Validate()
	var dce *DatabaseConfigError
	if !errors.As(err, &dce) || !strings.Contains(dce.Message, "sql.concurrency") {
		t.Fatalf("Validate(eager) = %v, want a DatabaseConfigError naming sql.concurrency", err)
	}
}

func TestConfig_DatabaseSQL_YAMLShape(t *testing.T) {
	var db DatabaseConfig
	doc := "name: shop\nbackend: pebble\nsql:\n  concurrency: pessimistic\n"
	if err := gocodecyaml.New[DatabaseConfig]().Unmarshal([]byte(doc), &db); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if db.SQL == nil || db.SQL.Concurrency != "pessimistic" {
		t.Fatalf("SQL = %+v, want pessimistic", db.SQL)
	}
}
