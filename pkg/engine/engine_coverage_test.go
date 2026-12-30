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

package engine

import (
	"context"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// ---------------------------------------------------------------------------
// WithKVDatabase — option function
// ---------------------------------------------------------------------------

// TestWithKVDatabase_SetsDatabase verifies that the WithKVDatabase option
// stores the database name on the KVEngine.
func TestWithKVDatabase_SetsDatabase(t *testing.T) {
	stg := memory.NewStorage()
	defer func() { _ = stg.Close() }()

	eng := NewKVEngine(stg, WithKVDatabase("mydb"))
	if eng.database != "mydb" {
		t.Errorf("expected database = %q, got %q", "mydb", eng.database)
	}
}

// TestWithKVDatabase_EmptyString verifies that an empty database string
// leaves the engine in backward-compatible mode: it clears an earlier name,
// and index names carry no prefix.
func TestWithKVDatabase_EmptyString(t *testing.T) {
	stg := memory.NewStorage()
	defer func() { _ = stg.Close() }()

	eng := NewKVEngine(stg, WithKVDatabase("mydb"), WithKVDatabase(""))
	if eng.database != "" {
		t.Errorf("expected empty database, got %q", eng.database)
	}
	if name := eng.buildIndexName("users", "email"); name != "users.email" {
		t.Errorf("buildIndexName = %q, want the unprefixed %q", name, "users.email")
	}
}

// ---------------------------------------------------------------------------
// buildIndexName — database-prefix path
// ---------------------------------------------------------------------------

// TestBuildIndexName_WithDatabase verifies that the database prefix is
// prepended when a database namespace is configured.
func TestBuildIndexName_WithDatabase(t *testing.T) {
	stg := memory.NewStorage()
	defer func() { _ = stg.Close() }()

	eng := NewKVEngine(stg, WithKVDatabase("mydb"))
	name := eng.buildIndexName("users", "email")
	want := "mydb.users.email"
	if name != want {
		t.Errorf("buildIndexName = %q, want %q", name, want)
	}
}

// TestBuildIndexName_WithoutDatabase verifies the legacy format when no
// database namespace is configured.
func TestBuildIndexName_WithoutDatabase(t *testing.T) {
	stg := memory.NewStorage()
	defer func() { _ = stg.Close() }()

	eng := NewKVEngine(stg)
	name := eng.buildIndexName("users", "email")
	want := "users.email"
	if name != want {
		t.Errorf("buildIndexName = %q, want %q", name, want)
	}
}

// ---------------------------------------------------------------------------
// defaultLogger — non-nil logger path inside RegisterEntityType
// ---------------------------------------------------------------------------

// TestDefaultLogger_CreatesValidLogger verifies that defaultLogger returns
// a non-nil logger without panicking.
func TestDefaultLogger_CreatesValidLogger(t *testing.T) {
	log := defaultLogger()
	if log == nil {
		t.Fatal("defaultLogger() returned nil")
	}
	ctx := context.Background()
	if h := log.Slog().Handler(); !h.Enabled(ctx, slog.LevelError) || h.Enabled(ctx, slog.LevelWarn) {
		t.Error("the default logger must log errors and nothing below them")
	}
}

// TestRegisterEntityType_UsesDefaultLogger verifies that RegisterEntityType
// creates a default logger when none is configured on the engine.
func TestRegisterEntityType_UsesDefaultLogger(t *testing.T) {
	stg := memory.NewStorage()
	defer func() { _ = stg.Close() }()

	// Create engine with no logger configured.
	eng := NewKVEngine(stg)

	if eng.logger != nil {
		t.Fatal("the engine has a logger, so the default one is not used")
	}

	err := eng.RegisterEntityType("products", []EntityIndex{
		{FieldName: "name", JSONFieldName: "name"},
	})
	if err != nil {
		t.Fatalf("RegisterEntityType: unexpected error: %v", err)
	}
	if _, ok := eng.indexes["products.name"]; !ok {
		t.Errorf("index %q was not registered, got indexes: %v", "products.name", eng.indexes)
	}
}

// TestRegisterEntityType_WithDatabase verifies that RegisterEntityType uses
// the database-qualified index name when WithKVDatabase is set.
func TestRegisterEntityType_WithDatabase(t *testing.T) {
	stg := memory.NewStorage()
	defer func() { _ = stg.Close() }()

	eng := NewKVEngine(stg, WithKVDatabase("catalog"))
	err := eng.RegisterEntityType("items", []EntityIndex{
		{FieldName: "sku", JSONFieldName: "sku"},
	})
	if err != nil {
		t.Fatalf("RegisterEntityType with database: unexpected error: %v", err)
	}

	// The index should be registered under the qualified name.
	idxName := "catalog.items.sku"
	if _, ok := eng.indexes[idxName]; !ok {
		t.Errorf("expected index %q to be registered, got indexes: %v", idxName, eng.indexes)
	}
}
