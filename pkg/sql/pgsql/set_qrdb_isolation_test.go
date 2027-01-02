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

	wire "github.com/jeroenrinzema/psql-wire"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/sql/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/internal/sqltest"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/provider"
)

// TestPGWire_SetQrdbIsolation_TakesEffect is the regression test for the PG
// wire swallowing every SET as a no-op: SET qrdb_isolation reached nothing,
// so a session that asked for written+reads silently ran at the default and
// its range read was served instead of refused.
func TestPGWire_SetQrdbIsolation_TakesEffect(t *testing.T) {
	hs, closeFn, err := sqltest.NewLockingHarness()
	require.NoError(t, err)
	t.Cleanup(closeFn)
	prov := provider.NewProvider("qrdb", hs.KVSvc, provider.WithRegistry(hs.Registry))
	eng := engine.New(engine.Config{Provider: prov, Dialect: engine.DialectPostgreSQL})
	t.Cleanup(func() { _ = eng.Close() })
	h := NewParseHandler(eng, engine.NewTranslator(), "qrdb")

	ctx, err := newConnectionSessionHandler(eng.Variables())(context.Background())
	require.NoError(t, err)
	run := func(q string) error {
		_, err := h.HandleParse(ctx, wire.Query{Query: q, SimpleQuery: true})
		return err
	}

	require.NoError(t, run("CREATE TABLE notes (id BIGINT PRIMARY KEY, body VARCHAR(64))"))
	require.NoError(t, run("SET qrdb_isolation TO 'written+reads'"))
	require.NoError(t, run("BEGIN"))
	err = run("SELECT * FROM notes")
	var rangeRead *provider.IsolationRangeReadError
	require.ErrorAs(t, err, &rangeRead, "written+reads refuses a range read; the SET must have reached the session")
	require.NoError(t, run("ROLLBACK"))
}
