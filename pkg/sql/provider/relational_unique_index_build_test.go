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
	"errors"
	"fmt"
	"strings"
	"testing"

	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// requireIndexGone asserts that index is not in shop.table's catalog entry
// and that, once its reclaim has run, storage holds no index entry of the
// table at all.
func requireIndexGone(t *testing.T, h *ddlHarness, table, index string) {
	t.Helper()
	def, err := h.tableSvc.GetTable(context.Background(), "shop", table)
	require.NoError(t, err)
	require.Nil(t, findTableIndex(def, index), "index %s must not be listed", index)
	sweepPastQuiescence(t, h)
	requireEmptyPrefix(t, h, service.TableIndexGenerationPrefix("shop", def.TableID, def.Generation),
		"no entry of the refused index may be left")
}

// TestCreateUniqueIndex_DuplicateValuesRefused: a unique index cannot be
// built over a value two rows share. The statement fails with the
// duplicate-key error, and leaves neither the index nor an entry of it.
func TestCreateUniqueIndex_DuplicateValuesRefused(t *testing.T) {
	for name, create := range map[string]string{
		"CREATE UNIQUE INDEX":          "CREATE UNIQUE INDEX e ON users (email)",
		"ALTER TABLE ADD UNIQUE INDEX": "ALTER TABLE users ADD UNIQUE INDEX e (email)",
	} {
		t.Run(name, func(t *testing.T) {
			h := newDDLHarness()
			prov := h.newDDLProvider("shop")
			mustExecQuery(t, prov, "shop", "CREATE TABLE users (id BIGINT PRIMARY KEY, email VARCHAR(64))")
			mustExecQuery(t, prov, "shop", "INSERT INTO users VALUES (1,'a'),(2,'a'),(3,'b')")

			_, _, err := execQuery(prov, "shop", create)
			require.Error(t, err)
			assert.True(t, sqle.ErrUniqueKeyViolation.Is(err), "err = %v (%T)", err, err)
			assert.Equal(t, 1062, sqle.CastSQLError(err).Num)

			requireIndexGone(t, h, "users", "e")
			_, rows := mustExecQuery(t, prov, "shop", "SELECT * FROM users WHERE email='a'")
			assert.Len(t, rows, 2)
		})
	}
}

// errStoreDown is what the stubs below fail with.
var errStoreDown = errors.New("store down")

// hookTxn is a TransactionServicer that calls before ahead of every Execute,
// numbered from 1, and fails the Execute with its error.
type hookTxn struct {
	service.TransactionServicer
	calls  int
	before func(call int) error
}

func (h *hookTxn) Execute(ctx context.Context, compares []service.Compare, successOps, failureOps []service.Op) (*service.TransactionResponse, error) {
	h.calls++
	if err := h.before(h.calls); err != nil {
		return nil, err
	}
	return h.TransactionServicer.Execute(ctx, compares, successOps, failureOps)
}

// hookMVCC fails the first failures range reads with err.
type hookMVCC struct {
	service.MVCCKVServicer
	failures int
	err      error
}

func (h *hookMVCC) Range(ctx context.Context, start, end []byte, opts ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
	if h.failures > 0 {
		h.failures--
		return nil, 0, 0, h.err
	}
	return h.MVCCKVServicer.Range(ctx, start, end, opts...)
}

// hookTables replaces DropIndex and GetTable of a TableServicer when set.
type hookTables struct {
	service.TableServicer
	dropErr error
	getErr  error
}

func (h *hookTables) DropIndex(ctx context.Context, database, table, index string) error {
	if h.dropErr != nil {
		return h.dropErr
	}
	return h.TableServicer.DropIndex(ctx, database, table, index)
}

func (h *hookTables) GetTable(ctx context.Context, database, name string) (*service.TableDef, error) {
	if h.getErr != nil {
		return nil, h.getErr
	}
	return h.TableServicer.GetTable(ctx, database, name)
}

// emailIndex is the index e on users(email) the build tests create.
func emailIndex(unique bool) sqle.IndexDef {
	def := sqle.IndexDef{Name: "e", Columns: []sqle.IndexColumn{{Name: "email"}}}
	if unique {
		def.Constraint = sqle.IndexConstraint_Unique
	}
	return def
}

// usersTable creates shop.users, runs setup on it, and returns a handle on it
// built with opts on top of the harness's own services.
func usersTable(t *testing.T, h *ddlHarness, setup []string, opts ...RelationalTableOption) *RelationalTable {
	t.Helper()
	prov := h.newDDLProvider("shop")
	mustExecQuery(t, prov, "shop", "CREATE TABLE users (id BIGINT PRIMARY KEY, email VARCHAR(64))")
	for _, q := range setup {
		mustExecQuery(t, prov, "shop", q)
	}
	def, err := h.tableSvc.GetTable(context.Background(), "shop", "users")
	require.NoError(t, err)
	opts = append([]RelationalTableOption{WithTableService(h.tableSvc), WithTransactionService(h.txnSvc)}, opts...)
	tbl, err := NewRelationalTable(def, h.kvSvc, h.mvccSvc, opts...)
	require.NoError(t, err)
	return tbl
}

// insertUsers returns one INSERT of users first..last, each with an email of
// its own.
func insertUsers(first, last int) string {
	vals := make([]string, 0, last-first+1)
	for id := first; id <= last; id++ {
		vals = append(vals, fmt.Sprintf("(%d,'u%d')", id, id))
	}
	return "INSERT INTO users VALUES " + strings.Join(vals, ",")
}

// requireIndexMatchesRows asserts that the entries of users' index e are
// exactly one per row with an email, each naming its row.
func requireIndexMatchesRows(t *testing.T, h *ddlHarness) {
	t.Helper()
	def, err := h.tableSvc.GetTable(context.Background(), "shop", "users")
	require.NoError(t, err)
	tbl, err := NewRelationalTable(def, h.kvSvc, h.mvccSvc, WithTableService(h.tableSvc))
	require.NoError(t, err)
	prefix := service.TableIndexPrefix("shop", def.TableID, def.Generation, incarnationOf(def, "e"))

	want := map[string]string{}
	withEmail := 0
	_, rows := mustExecQuery(t, h.newDDLProvider("shop"), "shop", "SELECT * FROM users")
	for _, row := range rows {
		encoded, ok, err := tbl.indexSpecs[0].encode(row)
		require.NoError(t, err)
		if !ok {
			continue
		}
		withEmail++
		pk, err := tbl.keyCodec.Encode(row)
		require.NoError(t, err)
		want[prefix+encoded] = pk
	}
	require.Len(t, want, withEmail, "every row has a value of its own")

	stored, err := h.kvSvc.Scan(context.Background(), prefix)
	require.NoError(t, err)
	got := make(map[string]string, len(stored))
	for k, v := range stored {
		got[k] = string(v)
	}
	assert.Equal(t, want, got)
}

// TestCreateUniqueIndex_DuplicateInAnotherChunkRefused: the two rows are far
// enough apart that their entries belong to different chunks of the build.
func TestCreateUniqueIndex_DuplicateInAnotherChunkRefused(t *testing.T) {
	h := newDDLHarness()
	prov := h.newDDLProvider("shop")
	last := 2*generationFencedChunkSize + 1
	usersTable(t, h, []string{insertUsers(1, last), fmt.Sprintf("INSERT INTO users VALUES (%d,'u1')", last+1)})

	_, _, err := execQuery(prov, "shop", "CREATE UNIQUE INDEX e ON users (email)")
	require.True(t, sqle.ErrUniqueKeyViolation.Is(err), "err = %v (%T)", err, err)
	requireIndexGone(t, h, "users", "e")

	mustExecQuery(t, prov, "shop", fmt.Sprintf("DELETE FROM users WHERE id=%d", last+1))
	mustExecQuery(t, prov, "shop", "CREATE UNIQUE INDEX e ON users (email)")
	requireIndexMatchesRows(t, h)
}

// TestCreateUniqueIndex_NullsAndTuplesAllowed: rows with a NULL in an indexed
// column never collide, and a composite index compares the whole tuple.
func TestCreateUniqueIndex_NullsAndTuplesAllowed(t *testing.T) {
	h := newDDLHarness()
	prov := h.newDDLProvider("shop")
	mustExecQuery(t, prov, "shop", "CREATE TABLE pairs (id BIGINT PRIMARY KEY, a VARCHAR(8), b VARCHAR(8))")
	mustExecQuery(t, prov, "shop", "INSERT INTO pairs VALUES (1,NULL,NULL),(2,NULL,NULL),(3,'a',NULL),(4,'a',NULL),(5,'a','x'),(6,'a','y')")

	mustExecQuery(t, prov, "shop", "CREATE UNIQUE INDEX ab ON pairs (a, b)")
	assert.Len(t, indexKeysOf(t, h, "pairs", "ab"), 2)

	mustExecQuery(t, prov, "shop", "INSERT INTO pairs VALUES (7,'b','x')")
	_, _, err := execQuery(prov, "shop", "CREATE UNIQUE INDEX only_a ON pairs (a)")
	require.True(t, sqle.ErrUniqueKeyViolation.Is(err), "err = %v (%T)", err, err)
	assert.Len(t, indexKeysOf(t, h, "pairs", "ab"), 3, "the other index keeps its entries")
}

// TestUniqueIndexBuild_RowsWrittenDuringTheBuild: statements that commit
// while the index is being built end up either in the finished index or in
// the build's refusal. early runs once the index is in the catalog and
// before the build reads the table; late runs after the build has read the
// table and before its first write.
func TestUniqueIndexBuild_RowsWrittenDuringTheBuild(t *testing.T) {
	for name, tc := range map[string]struct {
		setup       string
		early, late []string
		refused     bool
	}{
		"entry already written by its own row": {
			setup: "INSERT INTO users VALUES (1,'a')",
			early: []string{"INSERT INTO users VALUES (2,'b')"},
		},
		"one of two rows deleted": {
			setup: "INSERT INTO users VALUES (1,'a'),(2,'a')",
			early: []string{"DELETE FROM users WHERE id=2"},
		},
		"value taken before its entry exists": {
			setup:   "INSERT INTO users VALUES (1,'a')",
			early:   []string{"INSERT INTO users VALUES (2,'a')"},
			refused: true,
		},
		"value taken after the read": {
			setup:   "INSERT INTO users VALUES (1,'a'),(2,'b')",
			late:    []string{"INSERT INTO users VALUES (3,'a')"},
			refused: true,
		},
		"primary key moved onto a shared value": {
			setup:   "INSERT INTO users VALUES (1,'a'),(2,'a')",
			early:   []string{"UPDATE users SET id=3 WHERE id=2"},
			refused: true,
		},
		"row deleted after the read": {
			setup: "INSERT INTO users VALUES (1,'a'),(2,'b')",
			late:  []string{"DELETE FROM users WHERE id=1"},
		},
		"row changed after the read": {
			setup: "INSERT INTO users VALUES (1,'a'),(2,'b'),(3,'c')",
			late:  []string{"UPDATE users SET email='z' WHERE id=1", "UPDATE users SET email=NULL WHERE id=2"},
		},
		"value moved to another row after the read": {
			setup: "INSERT INTO users VALUES (1,'a'),(2,'b'),(3,'c')",
			late:  []string{"DELETE FROM users WHERE id=1", "INSERT INTO users VALUES (9,'a')"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newDDLHarness()
			prov := h.newDDLProvider("shop")
			run := func(stmts []string) {
				for _, q := range stmts {
					mustExecQuery(t, prov, "shop", q)
				}
			}
			txn := &hookTxn{TransactionServicer: h.txnSvc, before: func(call int) error {
				if call == 1 {
					run(tc.late)
				}
				return nil
			}}
			tbl := usersTable(t, h, []string{tc.setup}, WithTransactionService(txn))

			require.NoError(t, tbl.CreateIndex(newTestContext(), emailIndex(true)))
			ib, err := tbl.BuildIndex(newTestContext(), emailIndex(true))
			require.NoError(t, err)
			run(tc.early)
			err = ib.Close(newTestContext())

			if tc.refused {
				require.True(t, sqle.ErrUniqueKeyViolation.Is(err), "err = %v (%T)", err, err)
				requireIndexGone(t, h, "users", "e")
				return
			}
			require.NoError(t, err)
			requireIndexMatchesRows(t, h)
			_, _, err = execQuery(prov, "shop", "INSERT INTO users SELECT 100, email FROM users WHERE email IS NOT NULL LIMIT 1")
			require.Error(t, err, "the finished index enforces")
			assert.Equal(t, 1062, sqle.CastSQLError(err).Num)
		})
	}
}

// TestUniqueIndexBuild_GivesUpWhenEntriesNeverSettle: a build whose every
// write is overtaken ends with an error, not in an endless loop.
func TestUniqueIndexBuild_GivesUpWhenEntriesNeverSettle(t *testing.T) {
	h := newDDLHarness()
	// Every write of the build is followed by one more entry that no row
	// has, so every pass finds something left to do.
	var prefix string
	txn := &hookTxn{TransactionServicer: h.txnSvc, before: func(call int) error {
		return h.kvSvc.Put(context.Background(), fmt.Sprintf("%sstray%d", prefix, call), []byte("nobody"))
	}}
	tbl := usersTable(t, h, []string{"INSERT INTO users VALUES (1,'a')"}, WithTransactionService(txn))
	require.NoError(t, tbl.CreateIndex(newTestContext(), emailIndex(true)))
	def, err := h.tableSvc.GetTable(context.Background(), "shop", "users")
	require.NoError(t, err)
	prefix = service.TableIndexPrefix("shop", def.TableID, def.Generation, incarnationOf(def, "e"))
	ib, err := tbl.BuildIndex(newTestContext(), emailIndex(true))
	require.NoError(t, err)

	err = ib.Close(newTestContext())
	var exhausted *TransactionConflictRetriesExhaustedError
	require.ErrorAs(t, err, &exhausted)
	requireIndexGone(t, h, "users", "e")
}

// TestUniqueIndexBuild_FinishesUnderSustainedWrites: a row replaced ahead of
// every write of the build, for more writes than the build has passes, costs
// the build only that row's entry; the rest of the chunk is written. An
// entry the replacing statement wrote is never overwritten.
func TestUniqueIndexBuild_FinishesUnderSustainedWrites(t *testing.T) {
	const users = 2 * uniqueBuildMaxPasses
	h := newDDLHarness()
	prov := h.newDDLProvider("shop")
	entries := func() map[string]int64 {
		def, err := h.tableSvc.GetTable(context.Background(), "shop", "users")
		require.NoError(t, err)
		prefix := []byte(service.TableIndexPrefix("shop", def.TableID, def.Generation, incarnationOf(def, "e")))
		kvs, _, _, err := h.mvccSvc.Range(context.Background(), prefix, prefixEnd(prefix))
		require.NoError(t, err)
		revisions := make(map[string]int64, len(kvs))
		for _, kv := range kvs {
			revisions[string(kv.Key)] = kv.ModRevision
		}
		return revisions
	}
	written := map[string]int64{} // The entries the statements wrote.
	txn := &hookTxn{TransactionServicer: h.txnSvc, before: func(call int) error {
		if call > users {
			return nil
		}
		mustExecQuery(t, prov, "shop", fmt.Sprintf("DELETE FROM users WHERE id=%d", call))
		before := entries()
		mustExecQuery(t, prov, "shop", fmt.Sprintf("INSERT INTO users VALUES (%d,'u%d')", 100+call, call))
		for key, revision := range entries() {
			if before[key] != revision {
				written[key] = revision
			}
		}
		return nil
	}}
	tbl := usersTable(t, h, []string{insertUsers(1, users)}, WithTransactionService(txn))

	require.NoError(t, tbl.CreateIndex(newTestContext(), emailIndex(true)))
	require.NoError(t, tbl.backfillIndex(newTestContext(), emailIndex(true)))
	requireIndexMatchesRows(t, h)
	finished := entries()
	require.NotEmpty(t, written)
	for key, revision := range written {
		assert.Equal(t, revision, finished[key], "entry %q was written again", key)
	}
}

// TestIndexBuild_UnreadableRowLeavesNoIndex: the backfill's own read of the
// table failing is a failed build as well.
func TestIndexBuild_UnreadableRowLeavesNoIndex(t *testing.T) {
	for name, unique := range map[string]bool{"index": false, "unique index": true} {
		t.Run(name, func(t *testing.T) {
			h := newDDLHarness()
			tbl := usersTable(t, h, []string{"INSERT INTO users VALUES (1,'a')"})
			require.NoError(t, h.kvSvc.Put(context.Background(), tbl.gen().dataPrefix+"bad", []byte("not a row")))
			require.Error(t, tbl.CreateIndexForForeignKey(newTestContext(), emailIndex(unique)))
			requireIndexGone(t, h, "users", "e")
		})
	}
}

// TestIndexBuild_FailureLeavesNoIndex: a build that loses its store half way
// takes the index out of the catalog and reclaims the entries of the chunks
// before, whether CREATE INDEX or a foreign key asked for it.
func TestIndexBuild_FailureLeavesNoIndex(t *testing.T) {
	build := func(tbl *RelationalTable, def sqle.IndexDef) error {
		ctx := newTestContext()
		if err := tbl.CreateIndex(ctx, def); err != nil {
			return err
		}
		return tbl.backfillIndex(ctx, def)
	}
	for name, create := range map[string]func(*RelationalTable) error{
		"index":        func(tbl *RelationalTable) error { return build(tbl, emailIndex(false)) },
		"unique index": func(tbl *RelationalTable) error { return build(tbl, emailIndex(true)) },
		"foreign key index": func(tbl *RelationalTable) error {
			return tbl.CreateIndexForForeignKey(newTestContext(), emailIndex(false))
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newDDLHarness()
			txn := &hookTxn{TransactionServicer: h.txnSvc, before: func(call int) error {
				if call == 2 {
					return errStoreDown
				}
				return nil
			}}
			tbl := usersTable(t, h, []string{insertUsers(1, generationFencedChunkSize+1)}, WithTransactionService(txn))

			require.ErrorIs(t, create(tbl), errStoreDown)
			assert.Equal(t, 2, txn.calls, "nothing is written after the failure")
			requireIndexGone(t, h, "users", "e")
		})
	}
}

// TestIndexBuild_DiscardedBuildLeavesNoIndex: go-mysql-server discards a
// build whose row stream failed, and closes it afterwards.
func TestIndexBuild_DiscardedBuildLeavesNoIndex(t *testing.T) {
	h := newDDLHarness()
	tbl := usersTable(t, h, []string{"INSERT INTO users VALUES (1,'a')"})
	require.NoError(t, tbl.CreateIndex(newTestContext(), emailIndex(false)))
	ib, err := tbl.BuildIndex(newTestContext(), emailIndex(false))
	require.NoError(t, err)
	require.NoError(t, ib.Insert(newTestContext(), sqle.Row{int64(1), "a"}))

	require.NoError(t, ib.DiscardChanges(newTestContext(), errStoreDown))
	require.NoError(t, ib.Insert(newTestContext(), sqle.Row{int64(1), "a"}))
	require.NoError(t, ib.Close(newTestContext()))
	requireIndexGone(t, h, "users", "e")
}

// TestUniqueIndexBuild_CancelledStatementLeavesNoIndex: a killed statement's
// context is what failed it, and must not keep the index from being dropped.
func TestUniqueIndexBuild_CancelledStatementLeavesNoIndex(t *testing.T) {
	h := newDDLHarness()
	tbl := usersTable(t, h, []string{"INSERT INTO users VALUES (1,'a')"})
	tbl.tableSvc = &ctxTables{TableServicer: h.tableSvc}
	require.NoError(t, tbl.CreateIndex(newTestContext(), emailIndex(true)))
	ib, err := tbl.BuildIndex(newTestContext(), emailIndex(true))
	require.NoError(t, err)

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, ib.Close(sqle.NewContext(cancelled)), context.Canceled)
	requireIndexGone(t, h, "users", "e")
}

// ctxTables refuses a cancelled context, as the store behind a real
// TableServicer does and the harness's does not.
type ctxTables struct{ service.TableServicer }

func (c *ctxTables) GetTable(ctx context.Context, database, name string) (*service.TableDef, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.TableServicer.GetTable(ctx, database, name)
}

func (c *ctxTables) DropIndex(ctx context.Context, database, table, index string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.TableServicer.DropIndex(ctx, database, table, index)
}

// TestUniqueIndexBuild_CompactedRevisionIsReadAgain: a revision compacted
// under a pass costs that pass only; any other read error ends the build.
func TestUniqueIndexBuild_CompactedRevisionIsReadAgain(t *testing.T) {
	for name, tc := range map[string]struct {
		err    error
		builds bool
	}{
		"compacted": {err: &service.RevisionCompactedError{Requested: 1, Compacted: 2}, builds: true},
		"other":     {err: errStoreDown},
	} {
		t.Run(name, func(t *testing.T) {
			h := newDDLHarness()
			tbl := usersTable(t, h, []string{"INSERT INTO users VALUES (1,'a')"})
			tbl.mvccSvc = &hookMVCC{MVCCKVServicer: h.mvccSvc, failures: 1, err: tc.err}
			require.NoError(t, tbl.CreateIndex(newTestContext(), emailIndex(true)))

			err := tbl.backfillIndex(newTestContext(), emailIndex(true))
			if tc.builds {
				require.NoError(t, err)
				requireIndexMatchesRows(t, h)
				return
			}
			require.ErrorIs(t, err, tc.err)
			requireIndexGone(t, h, "users", "e")
		})
	}
}

// TestIndexBuild_DropsOnlyItsOwnIndex: the index is recognised by its
// incarnation, so a rename does not hide it and an index someone else made
// under its name meanwhile is left alone.
func TestIndexBuild_DropsOnlyItsOwnIndex(t *testing.T) {
	start := func(t *testing.T, h *ddlHarness) sqle.RowInserter {
		tbl := usersTable(t, h, []string{"INSERT INTO users VALUES (1,'a')"})
		require.NoError(t, tbl.CreateIndex(newTestContext(), emailIndex(true)))
		ib, err := tbl.BuildIndex(newTestContext(), emailIndex(true))
		require.NoError(t, err)
		return ib
	}

	t.Run("renamed", func(t *testing.T) {
		h := newDDLHarness()
		ib := start(t, h)
		mustExecQuery(t, h.newDDLProvider("shop"), "shop", "ALTER TABLE users RENAME INDEX e TO f")
		requireDefinitionStale(t, ib.Close(newTestContext()))
		requireIndexGone(t, h, "users", "f")
	})
	t.Run("replaced", func(t *testing.T) {
		h := newDDLHarness()
		ib := start(t, h)
		mustExecQuery(t, h.newDDLProvider("shop"), "shop", "DROP INDEX e ON users")
		mustExecQuery(t, h.newDDLProvider("shop"), "shop", "CREATE UNIQUE INDEX e ON users (email)")
		requireDefinitionStale(t, ib.Close(newTestContext()))
		requireIndexMatchesRows(t, h)
	})
	t.Run("table dropped", func(t *testing.T) {
		h := newDDLHarness()
		ib := start(t, h)
		mustExecQuery(t, h.newDDLProvider("shop"), "shop", "DROP TABLE users")
		requireDefinitionStale(t, ib.Close(newTestContext()))
	})
	t.Run("table replaced", func(t *testing.T) {
		h := newDDLHarness()
		ib := start(t, h)
		mustExecQuery(t, h.newDDLProvider("shop"), "shop", "DROP TABLE users")
		mustExecQuery(t, h.newDDLProvider("shop"), "shop", "CREATE TABLE users (id BIGINT PRIMARY KEY, email VARCHAR(64), UNIQUE KEY e (email))")
		requireDefinitionStale(t, ib.Close(newTestContext()))
		requireIndexMatchesRows(t, h)
	})
}

// TestIndexBuild_FailedDropIsReported: when the index cannot be taken out
// again the statement's error says so, beside what failed the build.
func TestIndexBuild_FailedDropIsReported(t *testing.T) {
	dropFailed := errors.New("drop failed")
	for name, broken := range map[string]*hookTables{
		"drop":    {dropErr: dropFailed},
		"catalog": {getErr: dropFailed},
	} {
		t.Run(name, func(t *testing.T) {
			h := newDDLHarness()
			txn := &hookTxn{TransactionServicer: h.txnSvc, before: func(int) error { return errStoreDown }}
			tbl := usersTable(t, h, []string{"INSERT INTO users VALUES (1,'a')"}, WithTransactionService(txn))
			require.NoError(t, tbl.CreateIndex(newTestContext(), emailIndex(false)))
			ib, err := tbl.BuildIndex(newTestContext(), emailIndex(false))
			require.NoError(t, err)
			require.NoError(t, ib.Insert(newTestContext(), sqle.Row{int64(1), "a"}))

			broken.TableServicer = h.tableSvc
			tbl.tableSvc = broken
			err = ib.Close(newTestContext())
			require.ErrorIs(t, err, errStoreDown)
			require.ErrorIs(t, err, dropFailed)
		})
	}
}

// TestBuildIndex_UnstartableBuildLeavesNoIndex: the catalog entry goes too
// when the build cannot even be set up.
func TestBuildIndex_UnstartableBuildLeavesNoIndex(t *testing.T) {
	h := newDDLHarness()
	tbl := usersTable(t, h, nil)
	require.NoError(t, tbl.CreateIndex(newTestContext(), emailIndex(true)))

	_, err := tbl.BuildIndex(newTestContext(), sqle.IndexDef{Name: "e", Columns: []sqle.IndexColumn{{Name: "nope"}}})
	var noColumn *ColumnNotFoundOnTableError
	require.ErrorAs(t, err, &noColumn)
	requireIndexGone(t, h, "users", "e")
}

// TestUniqueIndexBuild_NeedsItsServices: a handle without a transaction or
// an MVCC service refuses.
func TestUniqueIndexBuild_NeedsItsServices(t *testing.T) {
	for name, strip := range map[string]func(*RelationalTable){
		"transactions": func(tbl *RelationalTable) { tbl.txnSvc = nil },
		"mvcc":         func(tbl *RelationalTable) { tbl.mvccSvc = nil },
	} {
		t.Run(name, func(t *testing.T) {
			h := newDDLHarness()
			tbl := usersTable(t, h, []string{"INSERT INTO users VALUES (1,'a')"})
			require.NoError(t, tbl.CreateIndex(newTestContext(), emailIndex(true)))
			ib, err := tbl.BuildIndex(newTestContext(), emailIndex(true))
			require.NoError(t, err)
			strip(tbl)
			require.Error(t, ib.Close(newTestContext()))
			requireIndexGone(t, h, "users", "e")
		})
	}
}
