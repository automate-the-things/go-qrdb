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

//go:build qrdb_pgsql

package pgsql

import (
	"context"
	"testing"

	"github.com/dolthub/go-mysql-server/sql/variables"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

func TestNewConnectionSessionHandler_StoresSessionInContext(t *testing.T) {
	handler := newConnectionSessionHandler(variables.NewEngineVariables())
	ctx, err := handler(context.Background())
	require.NoError(t, err)

	sess := connectionSessionFromContext(ctx)
	require.NotNil(t, sess)
}

func TestNewConnectionSessionHandler_CarriesIdentity(t *testing.T) {
	identity := &auth.Identity{Subject: "alice", TenantID: "acme"}
	ctx := context.WithValue(context.Background(), identityContextKey{}, identity)

	handler := newConnectionSessionHandler(variables.NewEngineVariables())
	ctx, err := handler(ctx)
	require.NoError(t, err)

	sess := connectionSessionFromContext(ctx)
	require.NotNil(t, sess)
	assert.Equal(t, identity, sess.Identity())
	assert.Equal(t, "acme", sess.TenantID())
}

func TestConnectionSessionFromContext_MissingReturnsNil(t *testing.T) {
	assert.Nil(t, connectionSessionFromContext(context.Background()))
}

// TestBuildSQLContext_ReusesConnectionSessionAcrossStatements is the
// regression test for the bug this package's interactive-transaction
// support fixes: buildSQLContext used to construct a brand-new
// *provider.QRDBSession on every call (one per statement), which silently
// discarded any BEGIN/COMMIT/ROLLBACK state between statements even after
// QRDBSession itself gained a sql.TransactionSession implementation. Every
// call sharing the same connection-derived context (as psql-wire's
// SessionMiddleware chain guarantees -- see newConnectionSessionHandler's
// doc comment) must now observe the identical session instance.
func TestBuildSQLContext_ReusesConnectionSessionAcrossStatements(t *testing.T) {
	h := newTestParseHandler(t)

	connCtx, err := newConnectionSessionHandler(h.sqlEngine.Variables())(context.Background())
	require.NoError(t, err)

	first := h.buildSQLContext(connCtx)
	second := h.buildSQLContext(connCtx)

	firstSess, ok := first.Session.(interface{ ID() uint32 })
	require.True(t, ok)
	secondSess, ok := second.Session.(interface{ ID() uint32 })
	require.True(t, ok)
	assert.Equal(t, firstSess.ID(), secondSess.ID(), "every statement on one connection must share the same session")
	assert.Same(t, first.Session, second.Session)
}

func TestBuildSQLContext_FallsBackWithoutConnectionSession(t *testing.T) {
	h := newTestParseHandler(t)

	// No newConnectionSessionHandler in the chain (e.g. HandleParse called
	// directly, as this package's other tests do): buildSQLContext must
	// still produce a usable, if throwaway, session rather than panicking.
	sqlCtx := h.buildSQLContext(context.Background())
	require.NotNil(t, sqlCtx.Session)
}
