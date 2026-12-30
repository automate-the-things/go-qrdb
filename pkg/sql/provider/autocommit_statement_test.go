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
	"context"
	"testing"

	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/require"
)

// autocommitStatement returns a context on a fresh QRDB session with a
// transaction started, as go-mysql-server starts one before every
// statement, and the call that ends the statement the way go-mysql-server's
// autocommit does: it commits the statement's implicit transaction and
// starts the next, so a test driving table writers directly sees their
// writes in the store only once the statement ends -- as a client does.
func autocommitStatement(t *testing.T) (*sqle.Context, func() error) {
	t.Helper()
	sess := NewSession(sqle.NewBaseSessionWithVariables(engineVariables()), nil)
	ctx := sqle.NewContext(context.Background(), sqle.WithSession(sess))
	_, err := sess.StartTransaction(ctx, sqle.ReadWrite)
	require.NoError(t, err)
	end := func() error {
		if err := sess.CommitTransaction(ctx, nil); err != nil {
			return err
		}
		_, err := sess.StartTransaction(ctx, sqle.ReadWrite)
		return err
	}
	return ctx, end
}

// writeStatement runs write as one autocommit statement and ends it,
// returning the first error: the write's own, or its commit's.
func writeStatement(t *testing.T, write func(ctx *sqle.Context) error) error {
	t.Helper()
	ctx, end := autocommitStatement(t)
	if err := write(ctx); err != nil {
		return err
	}
	return end()
}
