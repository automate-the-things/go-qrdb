//go:build qrdb_sql

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package provider

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/entity"
)

// registerScopedEntity registers entityType for db ("" is every database) and
// removes it when the test ends.
func registerScopedEntity(t *testing.T, entityType, db string) {
	t.Helper()
	require.NoError(t, entity.Global().Register(providerEntityRegistrationForDB(entityType, db)))
	t.Cleanup(func() { entity.Global().Unregister(entityType) })
}

// scopeTestDatabase returns the database name of a provider that serves it.
func scopeTestDatabase(t *testing.T, name string) *Database {
	t.Helper()
	db, err := NewProvider(name, &mockKVService{}).Database(sessionContext("acme"), name)
	require.NoError(t, err)
	return db.(*Database)
}

// openEntity opens name in db and returns its entity type, or "" when db has
// no table of that name.
func openEntity(t *testing.T, db *Database, name string) string {
	t.Helper()
	tbl, found, err := db.GetTableInsensitive(sessionContext("acme"), name)
	require.NoError(t, err)
	if !found {
		return ""
	}
	entityTbl, ok := tbl.(*EntityTable)
	require.True(t, ok, "%s in %s is a %T, want *EntityTable", name, db.Name(), tbl)
	return entityTbl.reg.EntityType
}

// An entity registered for one database opens from that database alone.
func TestGetTableInsensitive_EntityScopedToItsDatabase(t *testing.T) {
	registerScopedEntity(t, "scopeonly", "a")

	require.Equal(t, "scopeonly", openEntity(t, scopeTestDatabase(t, "a"), "scopeonly"))
	require.Empty(t, openEntity(t, scopeTestDatabase(t, "b"), "scopeonly"))
}

// An entity registered without a database opens from every database.
func TestGetTableInsensitive_UnscopedEntityOpensEverywhere(t *testing.T) {
	registerScopedEntity(t, "scopenone", "")

	for _, name := range []string{"a", "b"} {
		require.Equal(t, "scopenone", openEntity(t, scopeTestDatabase(t, name), "scopenone"))
	}
}

// An entity of database a does not hide b's own relational table of its name.
func TestGetTableInsensitive_ScopedEntityDoesNotHideRelationalTable(t *testing.T) {
	h := newDDLHarness()
	_, err := h.tableSvc.CreateTable(context.Background(), autoIncCreateRequest())
	require.NoError(t, err)
	registerScopedEntity(t, "widgets", "a")
	db := h.newDDLDatabase("shop")

	tbl, found, err := db.GetTableInsensitive(newTestContext(), "widgets")
	require.NoError(t, err)
	require.True(t, found)
	require.IsType(t, &RelationalTable{}, tbl)
}

// A database opens exactly the entities it lists, each under its listed name.
func TestEntityListingAndLookupAgree(t *testing.T) {
	registerScopedEntity(t, "scopeagree_a", "a")
	registerScopedEntity(t, "scopeagree_b", "b")
	registerScopedEntity(t, "scopeagree_all", "")
	registerScopedEntity(t, "ScopeAgree_Upper", "a")
	registerScopedEntity(t, "scopeagree_upper", "a")

	for _, name := range []string{"a", "b", "c"} {
		db := scopeTestDatabase(t, name)
		names, err := db.GetTableNames(sessionContext("acme"))
		require.NoError(t, err)
		listed := map[string]bool{}
		for _, n := range names {
			listed[n] = true
		}
		for _, reg := range entity.Global().List() {
			require.Equal(t, listed[reg.EntityType], openEntity(t, db, reg.EntityType) == reg.EntityType,
				"database %s: listing and lookup of %s disagree", name, reg.EntityType)
		}
	}
}

// An entity type registered with upper-case letters opens in any case.
func TestGetTableInsensitive_UpperCaseEntityType(t *testing.T) {
	registerScopedEntity(t, "ScopeUpper", "a")

	for _, name := range []string{"ScopeUpper", "scopeupper", "SCOPEUPPER"} {
		require.Equal(t, "ScopeUpper", openEntity(t, scopeTestDatabase(t, "a"), name))
	}
}
