//go:build qrdb_sql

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

package provider

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/entity"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// With a registry the kv table is served from the servicer the registry
// resolves for (session tenant, database), with no second prefix, and a
// refused resolution -- a sealed database -- fails the lookup.
func TestDatabase_KVTable_ResolvedThroughRegistry(t *testing.T) {
	resolved := &mockKVService{}
	reg := &fakeRelationalRegistry{kvSvc: resolved}
	p := NewProvider("shop", &mockKVService{}, WithRegistry(reg))
	db, err := p.Database(sessionContext("acme"), "shop")
	require.NoError(t, err)

	tbl, found, err := db.(*Database).GetTableInsensitive(sessionContext("acme"), tableName)
	require.NoError(t, err)
	require.True(t, found)
	kvTbl, ok := tbl.(*KVTable)
	require.True(t, ok)
	require.Same(t, resolved, kvTbl.kvSvc)
	require.Empty(t, kvTbl.prefix)
	require.Equal(t, []relationalScopeCall{{service: "kv", tenant: "acme", db: "shop"}}, reg.calls)

	reg.kvErr = &service.BarrierSealedError{TenantID: "acme", Database: "shop"}
	_, _, err = db.(*Database).GetTableInsensitive(sessionContext("acme"), tableName)
	var sealed *service.BarrierSealedError
	require.True(t, errors.As(err, &sealed), "err = %v, want the registry's refusal", err)
}

// Entity tables resolve the same way.
func TestDatabase_EntityTable_ResolutionRefused(t *testing.T) {
	const entityType = "kvresolutionwidget"
	require.NoError(t, entity.Global().Register(providerEntityRegistration(entityType)))
	t.Cleanup(func() { entity.Global().Unregister(entityType) })

	reg := &fakeRelationalRegistry{kvErr: &service.BarrierSealedError{Database: "shop"}}
	p := NewProvider("shop", &mockKVService{}, WithRegistry(reg))
	db, err := p.Database(sessionContext("acme"), "shop")
	require.NoError(t, err)
	_, _, err = db.(*Database).GetTableInsensitive(sessionContext("acme"), entityType)
	var sealed *service.BarrierSealedError
	require.True(t, errors.As(err, &sealed), "err = %v, want the registry's refusal", err)
}
