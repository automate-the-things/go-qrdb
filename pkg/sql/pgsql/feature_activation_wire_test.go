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
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/internal/sqltest"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/provider"
)

// inactiveTxn refuses every transaction that writes while active is false,
// as a cluster does before it has activated sql-data.
type inactiveTxn struct {
	service.TransactionServicer
	active *atomic.Bool
}

func (x *inactiveTxn) Execute(ctx context.Context, compares []service.Compare, success, failure []service.Op) (*service.TransactionResponse, error) {
	if len(success)+len(failure) > 0 && !x.active.Load() {
		return nil, &feature.NotActiveError{Feature: featuregate.SQLData}
	}
	return x.TransactionServicer.Execute(ctx, compares, success, failure)
}

// inactiveKV is inactiveTxn for the single-key writes SQL makes.
type inactiveKV struct {
	service.KVServicer
	active *atomic.Bool
}

func (k *inactiveKV) Put(ctx context.Context, key string, value []byte) error {
	if !k.active.Load() {
		return &feature.NotActiveError{Feature: featuregate.SQLData}
	}
	return k.KVServicer.Put(ctx, key, value)
}

func (k *inactiveKV) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if !k.active.Load() {
		return false, &feature.NotActiveError{Feature: featuregate.SQLData}
	}
	return k.KVServicer.PutIfAbsent(ctx, key, value)
}

// newActivationConn serves the real-store relational harness through the
// PostgreSQL wire's parse handler, refusing SQL writes until active is set.
func newActivationConn(t *testing.T) (*pgLockConn, *atomic.Bool) {
	t.Helper()
	active := &atomic.Bool{}
	hs, closeFn, err := sqltest.NewLockingHarness()
	require.NoError(t, err)
	t.Cleanup(closeFn)
	inner, err := hs.Registry.TransactionService("", "")
	require.NoError(t, err)
	txn := &inactiveTxn{TransactionServicer: inner, active: active}
	hs.KVSvc = &inactiveKV{KVServicer: hs.KVSvc, active: active}
	hs.SeqSvc = service.NewSequenceService(hs.MVCCSvc, txn)
	hs.TableSvc = service.NewTableService(hs.KVSvc, hs.MVCCSvc, txn, hs.SeqSvc,
		service.WithReclaimIndex(txn, service.StorePlacementShared, "harness"))
	hs.PrivSvc = service.NewPrivilegeService(hs.KVSvc, hs.MVCCSvc, txn)
	registry, ok := hs.Registry.(*sqltest.FakeRegistry)
	require.True(t, ok)
	registry.TransactionServiceFn = func(string, string) (service.TransactionServicer, error) { return txn, nil }

	prov := provider.NewProvider("qrdb", hs.KVSvc, provider.WithRegistry(registry))
	eng := engine.New(engine.Config{Provider: prov, Dialect: engine.DialectPostgreSQL})
	t.Cleanup(func() { _ = eng.Close() })
	return NewParseHandler(eng, engine.NewTranslator(), "qrdb").lockConn(t), active
}

// TestPGWire_WriteBeforeActivation_Is40001: whichever statement writes SQL
// data first, a refusal until the cluster has activated the feature reaches
// the client as 40001, and the same statement succeeds after activation.
func TestPGWire_WriteBeforeActivation_Is40001(t *testing.T) {
	for _, query := range []string{
		"CREATE TABLE orders (id BIGINT PRIMARY KEY)",
		"CREATE VIEW v AS SELECT 1",
		"ALTER DATABASE qrdb COLLATE utf8mb4_bin",
		"GRANT SELECT ON qrdb.notes TO app",
		"SELECT nextval('ids')",
		"INSERT INTO notes (id, body) VALUES (2, 'b')",
		"UPDATE notes SET body = 'c' WHERE id = 1",
		"ALTER TABLE notes ADD COLUMN at BIGINT",
		"CREATE INDEX by_body ON notes (body)",
		"DROP TABLE notes",
	} {
		t.Run(query, func(t *testing.T) {
			conn, active := newActivationConn(t)
			active.Store(true)
			conn.must("CREATE TABLE notes (id BIGINT PRIMARY KEY, body VARCHAR(64))")
			conn.must("INSERT INTO notes (id, body) VALUES (1, 'a')")
			active.Store(false)
			err := conn.exec(query)
			require.Error(t, err)
			assert.Equal(t, "40001", psqlErrorCode(err), "%v", err)
			active.Store(true)
			conn.must(query)
		})
	}
}

// TestPGWire_CommitBeforeActivation_EndsTheTransaction: a COMMIT answered
// 40001 has rolled its transaction back, so the client's retry applies the
// writes once.
func TestPGWire_CommitBeforeActivation_EndsTheTransaction(t *testing.T) {
	conn, active := newActivationConn(t)
	active.Store(true)
	conn.must("CREATE TABLE notes (id BIGINT PRIMARY KEY, body VARCHAR(64))")
	active.Store(false)
	conn.must("BEGIN")
	conn.must("INSERT INTO notes (id, body) VALUES (1, 'a')")
	assert.Equal(t, "40001", psqlErrorCode(conn.exec("COMMIT")))
	assert.Nil(t, connectionSessionFromContext(conn.ctx).GetTransaction())

	active.Store(true)
	conn.must("BEGIN")
	conn.must("INSERT INTO notes (id, body) VALUES (1, 'a')")
	conn.must("COMMIT")
}
