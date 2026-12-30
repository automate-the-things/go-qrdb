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

package service

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// ---------------------------------------------------------------------------
// Catalog changes during a rewrite (go-qrdb#547 B1)
//
// CompleteRewrite writes the journal's Target -- derived from the definition
// AlterTable read -- back over the metadata record. A catalog change landing
// in between would be undone by that write: a dropped index resurrected, its
// incarnation (whose entries a reclaim job is deleting) listed again. So
// every catalog change refuses while a journal exists, up front and in its
// commit's compares, and CompleteRewrite refuses a record that moved anyway.
// ---------------------------------------------------------------------------

// newRewritingTable creates db.p (a parent) and db.t with index idx_email
// and constraint fk_p, then opens a rewrite of db.t.
func newRewritingTable(t *testing.T) (*TableService, *fakeCatalogStore) {
	t.Helper()
	svc, store := newTestTableService()
	ctx := context.Background()
	_, err := svc.CreateTable(ctx, &CreateTableRequest{
		Database: "db", Name: "p", Columns: testColumns(), PrimaryKey: []PKColumn{{Name: "id"}},
	})
	require.NoError(t, err)
	_, err = svc.CreateTable(ctx, &CreateTableRequest{
		Database: "db", Name: "t", Columns: testColumns(), PrimaryKey: []PKColumn{{Name: "id"}},
		Indexes: []TableIndex{{Name: "idx_email", Columns: []IndexCol{{Name: "email"}}}},
		ForeignKeys: []ForeignKeyDef{{
			Name: "fk_p", Columns: []string{"id"}, ParentTable: "p", ParentColumns: []string{"id"},
		}},
	})
	require.NoError(t, err)
	openRewrite(t, svc)
	return svc, store
}

// openRewrite opens a rewrite of db.t by dropping its created_at column.
func openRewrite(t *testing.T, svc *TableService) {
	t.Helper()
	_, err := svc.AlterTable(context.Background(), &AlterTableRequest{
		Database: "db", Name: "t",
		Changes: []AlterTableChange{{Action: AlterDropColumn, Name: "created_at"}},
	})
	var rewrite *TableRewriteRequiredError
	require.ErrorAs(t, err, &rewrite, "precondition: a rewrite journal is in place")
}

// catalogChangesOfT is every catalog change of db.t that must refuse during
// a rewrite, by name.
func catalogChangesOfT(svc *TableService) map[string]func(context.Context) error {
	return map[string]func(context.Context) error{
		"CreateIndex": func(ctx context.Context) error {
			return svc.CreateIndex(ctx, &CreateTableIndexRequest{
				Database: "db", Table: "t",
				Index: TableIndex{Name: "idx_created", Columns: []IndexCol{{Name: "created_at"}}},
			})
		},
		"DropIndex": func(ctx context.Context) error { return svc.DropIndex(ctx, "db", "t", "idx_email") },
		"RenameIndex": func(ctx context.Context) error {
			return svc.RenameIndex(ctx, &RenameTableIndexRequest{Database: "db", Table: "t", From: "idx_email", To: "idx_mail"})
		},
		"AddForeignKey": func(ctx context.Context) error {
			return svc.AddForeignKey(ctx, &CreateTableForeignKeyRequest{
				Database: "db", Table: "t",
				ForeignKey: ForeignKeyDef{Name: "fk_q", Columns: []string{"id"}, ParentTable: "p", ParentColumns: []string{"id"}},
			})
		},
		"DropForeignKey": func(ctx context.Context) error { return svc.DropForeignKey(ctx, "db", "t", "fk_p") },
		"UpdateForeignKey": func(ctx context.Context) error {
			return svc.UpdateForeignKey(ctx, &UpdateTableForeignKeyRequest{
				Database: "db", Table: "t", Name: "fk_p",
				ForeignKey: ForeignKeyDef{Name: "fk_p2", Columns: []string{"id"}, ParentTable: "p", ParentColumns: []string{"id"}},
			})
		},
		"RenameTable": func(ctx context.Context) error {
			return svc.RenameTable(ctx, &RenameTableRequest{Database: "db", From: "t", To: "u"})
		},
	}
}

// TestTableService_CatalogChangesRefuseDuringARewrite: each change refuses
// up front, typed, without proposing anything, and the definition the
// rewrite will write back over is untouched.
func TestTableService_CatalogChangesRefuseDuringARewrite(t *testing.T) {
	svc, store := newRewritingTable(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	metaBefore, err := store.GetRevision(ctx, tableMetadataKey("db", "t"))
	require.NoError(t, err)

	for name, change := range catalogChangesOfT(svc) {
		t.Run(name, func(t *testing.T) {
			before := store.executeCallsSnapshot()
			err := change(ctx)
			var inProgress *TableRewriteInProgressError
			require.ErrorAs(t, err, &inProgress)
			assert.Equal(t, before, store.executeCallsSnapshot(), "nothing is proposed")
		})
	}

	metaAfter, err := store.GetRevision(ctx, tableMetadataKey("db", "t"))
	require.NoError(t, err)
	assert.Equal(t, metaBefore.ModRevision, metaAfter.ModRevision)
	assert.Empty(t, store.keysWithPrefix(reclaimJobPrefix), "no reclaim job was published")
}

// TestTableService_CatalogChangesAreFencedOnTheJournal is the commit half: a
// rewrite opening between a change's up-front check and its commit fails the
// commit's journal compare, and the retry refuses up front.
func TestTableService_CatalogChangesAreFencedOnTheJournal(t *testing.T) {
	for _, name := range []string{"CreateIndex", "DropIndex", "RenameIndex", "AddForeignKey", "DropForeignKey", "UpdateForeignKey", "RenameTable"} {
		t.Run(name, func(t *testing.T) {
			svc, store := newTestTableService()
			ctx := tenant.WithTenantID(context.Background(), "acme")
			_, err := svc.CreateTable(ctx, &CreateTableRequest{
				Database: "db", Name: "p", Columns: testColumns(), PrimaryKey: []PKColumn{{Name: "id"}},
			})
			require.NoError(t, err)
			_, err = svc.CreateTable(ctx, &CreateTableRequest{
				Database: "db", Name: "t", Columns: testColumns(), PrimaryKey: []PKColumn{{Name: "id"}},
				Indexes: []TableIndex{{Name: "idx_email", Columns: []IndexCol{{Name: "email"}}}},
				ForeignKeys: []ForeignKeyDef{{
					Name: "fk_p", Columns: []string{"id"}, ParentTable: "p", ParentColumns: []string{"id"},
				}},
			})
			require.NoError(t, err)

			journalKey := tableDDLJournalKey("db", "t")
			journal, err := json.Marshal(&TableDDLJournal{State: DDLStateRewriting})
			require.NoError(t, err)
			store.beforeExecute = func() {
				if !store.has(journalKey) {
					store.put(journalKey, journal)
				}
			}

			err = catalogChangesOfT(svc)[name](ctx)
			var inProgress *TableRewriteInProgressError
			require.ErrorAs(t, err, &inProgress)
			assert.Empty(t, store.keysWithPrefix(reclaimJobPrefix), "the losing commit published no job")
		})
	}
}

// TestTableService_AlterTable_JournalRecordsTheMetadataRevision: the journal
// names the metadata record its Target was derived from.
func TestTableService_AlterTable_JournalRecordsTheMetadataRevision(t *testing.T) {
	svc, store := newTestTableService()
	ctx := context.Background()
	_, err := svc.CreateTable(ctx, &CreateTableRequest{Database: "db", Name: "t", Columns: testColumns()})
	require.NoError(t, err)
	meta, err := store.GetRevision(ctx, tableMetadataKey("db", "t"))
	require.NoError(t, err)
	openRewrite(t, svc)

	journal, _, err := svc.RewriteJournal(ctx, "db", "t")
	require.NoError(t, err)
	assert.Equal(t, meta.ModRevision, journal.MetadataRevision)
}

// TestTableService_CompleteRewrite_RefusesAMovedDefinition: a metadata
// record that moved after AlterTable read it is refused, typed and without
// a retry loop, and is not overwritten.
func TestTableService_CompleteRewrite_RefusesAMovedDefinition(t *testing.T) {
	svc, store := newRewritingTable(t)
	ctx := context.Background()
	metaKey := tableMetadataKey("db", "t")
	current, err := store.Get(ctx, metaKey)
	require.NoError(t, err)
	store.put(metaKey, current) // same value, new ModRevision

	before := store.executeCallsSnapshot()
	_, err = svc.CompleteRewrite(ctx, "db", "t")
	var stale *TableDefinitionStaleError
	require.ErrorAs(t, err, &stale)
	assert.Equal(t, before, store.executeCallsSnapshot(), "refused before proposing")

	after, err := store.Get(ctx, metaKey)
	require.NoError(t, err)
	assert.Equal(t, current, after)
}

// TestTableService_CompleteRewrite_CommitIsFencedOnTheDefinition: a record
// moving between CompleteRewrite's read and its commit fails the commit's
// compare; the retry sees the move and refuses.
func TestTableService_CompleteRewrite_CommitIsFencedOnTheDefinition(t *testing.T) {
	svc, store := newRewritingTable(t)
	ctx := context.Background()
	metaKey := tableMetadataKey("db", "t")
	current, err := store.Get(ctx, metaKey)
	require.NoError(t, err)
	moved := false
	store.beforeExecute = func() {
		if !moved {
			moved = true
			store.put(metaKey, current)
		}
	}

	_, err = svc.CompleteRewrite(ctx, "db", "t")
	var stale *TableDefinitionStaleError
	require.ErrorAs(t, err, &stale)
	assert.True(t, store.has(tableDDLJournalKey("db", "t")), "the journal is not consumed")
}

// TestTableService_CompleteRewrite_Succeeds is the positive control: with
// nothing moved, the rewrite completes.
func TestTableService_CompleteRewrite_Succeeds(t *testing.T) {
	svc, store := newRewritingTable(t)
	def, err := svc.CompleteRewrite(context.Background(), "db", "t")
	require.NoError(t, err)
	assert.Len(t, def.Columns, len(testColumns())-1)
	assert.False(t, store.has(tableDDLJournalKey("db", "t")))
}

// ---------------------------------------------------------------------------
// DropTable (go-qrdb#547 N1, N3)
// ---------------------------------------------------------------------------

// TestTableService_DropTable_PublishesTheReclaim: the drop deletes nothing
// under the table's data or index keyspace itself; it publishes one job
// naming both, fenced on the definition and generation it read, and deletes
// the catalog entry, generation counter and both sequences.
func TestTableService_DropTable_PublishesTheReclaim(t *testing.T) {
	svc, store := newTestTableService()
	ctx := tenant.WithTenantID(context.Background(), "acme")
	def, err := svc.CreateTable(ctx, &CreateTableRequest{Database: "db", Name: "t", Columns: testColumns()})
	require.NoError(t, err)
	_, err = svc.TruncateTable(ctx, "db", "t", true)
	require.NoError(t, err)
	for _, name := range []string{TableAutoIncrementSequenceName(def.TableID), TableRowIDSequenceName(def.TableID)} {
		store.put(tableSequenceKey("db", name), encodeSequenceCounter(9))
	}
	row := tableDataPrefixFor("db", def.TableID, 1) + "row"
	store.put(row, []byte("v"))
	meta, err := store.GetRevision(ctx, tableMetadataKey("db", "t"))
	require.NoError(t, err)
	gen, err := store.GetRevision(ctx, tableGenerationKey("db", def.TableID))
	require.NoError(t, err)
	jobsBefore := store.keysWithPrefix(reclaimJobPrefix)

	require.NoError(t, svc.DropTable(ctx, &DropTableRequest{Database: "db", Name: "t"}))

	assert.True(t, store.has(row), "rows wait for the sweeper, past quiescence")
	for _, key := range []string{
		tableMetadataKey("db", "t"),
		tableGenerationKey("db", def.TableID),
		tableSequenceKey("db", TableAutoIncrementSequenceName(def.TableID)),
		tableSequenceKey("db", TableRowIDSequenceName(def.TableID)),
	} {
		assert.False(t, store.has(key), "%s is deleted with the definition", key)
	}

	job, entry := newestReclaimJob(t, store, jobsBefore)
	assert.ElementsMatch(t, []string{
		tableDataPrefixFor("db", def.TableID, 1),
		tableIndexGenerationPrefixFor("db", def.TableID, 1),
	}, job.KeyPrefixes)
	assert.Equal(t, []ReclaimFence{
		{Key: tableMetadataKey("db", "t"), ModRevision: meta.ModRevision},
		{Key: tableGenerationKey("db", def.TableID), ModRevision: gen.ModRevision},
	}, entry.Fences)
}

// newestReclaimJob returns the one job (and its index entry) published since
// before.
func newestReclaimJob(t *testing.T, store *fakeCatalogStore, before []string) (ReclaimJob, ReclaimIndexEntry) {
	t.Helper()
	seen := make(map[string]bool, len(before))
	for _, k := range before {
		seen[k] = true
	}
	var fresh []string
	for _, k := range store.keysWithPrefix(reclaimJobPrefix) {
		if !seen[k] {
			fresh = append(fresh, k)
		}
	}
	require.Len(t, fresh, 1)
	data, err := store.Get(context.Background(), fresh[0])
	require.NoError(t, err)
	var job ReclaimJob
	require.NoError(t, json.Unmarshal(data, &job))
	entryData, err := store.Get(context.Background(), reclaimIndexKey(job.ID))
	require.NoError(t, err)
	var entry ReclaimIndexEntry
	require.NoError(t, json.Unmarshal(entryData, &entry))
	return job, entry
}

// TestTableService_DropTable_StaleResolutionIsRefused: a drop fenced on a
// resolution a TRUNCATE or DDL has since moved is refused with the typed,
// retryable error, and nothing is dropped.
func TestTableService_DropTable_StaleResolutionIsRefused(t *testing.T) {
	cases := map[string]struct {
		move  func(t *testing.T, svc *TableService, ctx context.Context)
		check func(t *testing.T, err error)
	}{
		"truncated": {
			move: func(t *testing.T, svc *TableService, ctx context.Context) {
				_, err := svc.TruncateTable(ctx, "db", "t", true)
				require.NoError(t, err)
			},
			check: func(t *testing.T, err error) {
				var stale *TableGenerationStaleError
				require.ErrorAs(t, err, &stale)
				assert.Equal(t, uint64(0), stale.Expected)
				assert.Equal(t, uint64(1), stale.Actual)
			},
		},
		"altered": {
			move: func(t *testing.T, svc *TableService, ctx context.Context) {
				_, err := svc.AlterTable(ctx, &AlterTableRequest{
					Database: "db", Name: "t",
					Changes: []AlterTableChange{{Action: AlterAddColumn, Column: ColumnDef{Name: "note", Type: "VARCHAR(8)"}}},
				})
				require.NoError(t, err)
			},
			check: func(t *testing.T, err error) {
				var stale *TableDefinitionStaleError
				require.ErrorAs(t, err, &stale)
			},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			svc, store := newTestTableService()
			ctx := tenant.WithTenantID(context.Background(), "acme")
			_, err := svc.CreateTable(ctx, &CreateTableRequest{Database: "db", Name: "t", Columns: testColumns()})
			require.NoError(t, err)
			resolved, err := svc.GetTable(ctx, "db", "t")
			require.NoError(t, err)
			tc.move(t, svc, ctx)
			jobsBefore := len(store.keysWithPrefix(reclaimJobPrefix))

			err = svc.DropTable(ctx, &DropTableRequest{Database: "db", Name: "t", Resolution: resolved})
			tc.check(t, err)
			assert.True(t, IsTableResolutionStale(err))
			assert.True(t, store.has(tableMetadataKey("db", "t")), "the table is not dropped")
			assert.Len(t, store.keysWithPrefix(reclaimJobPrefix), jobsBefore, "no job is published")
		})
	}
}

// TestTableService_DropTable_CurrentResolutionDrops is the positive control.
func TestTableService_DropTable_CurrentResolutionDrops(t *testing.T) {
	svc, store := newTestTableService()
	ctx := tenant.WithTenantID(context.Background(), "acme")
	_, err := svc.CreateTable(ctx, &CreateTableRequest{Database: "db", Name: "t", Columns: testColumns()})
	require.NoError(t, err)
	_, err = svc.TruncateTable(ctx, "db", "t", true)
	require.NoError(t, err)
	resolved, err := svc.GetTable(ctx, "db", "t")
	require.NoError(t, err)

	require.NoError(t, svc.DropTable(ctx, &DropTableRequest{Database: "db", Name: "t", Resolution: resolved}))
	assert.False(t, store.has(tableMetadataKey("db", "t")))
}

// TestTableService_DropTable_RefusesWithoutAReclaimIndex: a drop orphans a
// keyspace, so like TRUNCATE it refuses without somewhere to publish the
// job, rather than leak the rows.
func TestTableService_DropTable_RefusesWithoutAReclaimIndex(t *testing.T) {
	store := newFakeCatalogStore()
	svc := NewTableService(store, store, store, NewSequenceService(store, store))
	ctx := context.Background()
	_, err := svc.CreateTable(ctx, &CreateTableRequest{Database: "db", Name: "t", Columns: testColumns()})
	require.NoError(t, err)

	err = svc.DropTable(ctx, &DropTableRequest{Database: "db", Name: "t"})
	var unconfigured *ReclaimIndexUnconfiguredError
	require.ErrorAs(t, err, &unconfigured)
	assert.True(t, store.has(tableMetadataKey("db", "t")))
}

// legacyDefinition is a TableDef as v0.20.0 through v0.21.0 stored it:
// Layout absent.
const legacyDefinition = `{"table_id":7,"name":"t","database":"db",` +
	`"columns":[{"name":"id","type":"BIGINT UNSIGNED","nullable":false}],"schema_version":1}`

// TestTableService_DropTable_LegacyTableNamesTheOldPrefixes: dropping a
// legacy table -- the remedy its refusal names -- reclaims the old layout's
// prefixes too.
func TestTableService_DropTable_LegacyTableNamesTheOldPrefixes(t *testing.T) {
	svc, store := newTestTableService()
	ctx := tenant.WithTenantID(context.Background(), "acme")
	store.put(tableMetadataKey("db", "t"), []byte(legacyDefinition))

	require.NoError(t, svc.DropTable(ctx, &DropTableRequest{Database: "db", Name: "t"}))
	job, _ := newestReclaimJob(t, store, nil)
	for _, prefix := range LegacyTableKeyPrefixes("db", 7) {
		assert.Contains(t, job.KeyPrefixes, prefix)
	}
}

// TestTableService_GetTable_LegacyLayoutWinsOverAnInterruptedRewrite (N3): a
// legacy table whose v0.20.x rewrite was interrupted resolves as what it is
// -- a legacy table, whose remedy is DROP -- not as a rewrite that nothing
// can resume; and DROP removes the journal with it.
func TestTableService_GetTable_LegacyLayoutWinsOverAnInterruptedRewrite(t *testing.T) {
	svc, store := newTestTableService()
	ctx := tenant.WithTenantID(context.Background(), "acme")
	store.put(tableMetadataKey("db", "t"), []byte(legacyDefinition))
	store.put(tableDDLJournalKey("db", "t"), []byte(`{"state":"rewriting"}`))

	_, err := svc.GetTable(ctx, "db", "t")
	var legacy *TableLayoutUnsupportedError
	require.ErrorAs(t, err, &legacy)

	require.NoError(t, svc.DropTable(ctx, &DropTableRequest{Database: "db", Name: "t"}))
	assert.False(t, store.has(tableDDLJournalKey("db", "t")))
	assert.False(t, store.has(tableMetadataKey("db", "t")))
}

// TestTableService_GetTable_JournalWithoutDefinitionIsARewrite: the reorder
// keeps a journal whose definition is unreadable reported as the rewrite.
func TestTableService_GetTable_JournalWithoutDefinitionIsARewrite(t *testing.T) {
	svc, store := newTestTableService()
	store.put(tableDDLJournalKey("db", "t"), []byte(`{"state":"rewriting"}`))

	_, err := svc.GetTable(context.Background(), "db", "t")
	var inProgress *TableRewriteInProgressError
	require.ErrorAs(t, err, &inProgress)
}

// ---------------------------------------------------------------------------
// Indexes a rewrite changes (go-qrdb#547)
//
// DROP COLUMN and a layout-changing MODIFY COLUMN re-encode every row, and
// every index covering the column: an index keeping its incarnation would
// keep entries encoded for its old column set, and one left with no columns
// would be dropped from the catalog with its entries never reclaimed. Such
// an index gets a NEW incarnation in the journal's Target (rebuilt by the
// rewrite), and CompleteRewrite -- in the fenced transaction that makes
// Target the definition -- publishes a reclaim job for every incarnation the
// definition stops listing.
// ---------------------------------------------------------------------------

// newIndexedTable creates db.t (id, a, b, c) with idx_ab (a, b), idx_b (b)
// and idx_c (c).
func newIndexedTable(t *testing.T) (*TableService, *fakeCatalogStore, *TableDef) {
	t.Helper()
	svc, store := newTestTableService()
	def, err := svc.CreateTable(tenantCtx("acme"), &CreateTableRequest{
		Database: "db", Name: "t",
		Columns: []ColumnDef{
			{Name: "id", Type: "BIGINT UNSIGNED"}, {Name: "a", Type: "VARCHAR(32)"},
			{Name: "b", Type: "VARCHAR(32)"}, {Name: "c", Type: "INT"},
		},
		PrimaryKey: []PKColumn{{Name: "id"}},
		Indexes: []TableIndex{
			{Name: "idx_ab", Columns: []IndexCol{{Name: "a"}, {Name: "b"}}},
			{Name: "idx_b", Columns: []IndexCol{{Name: "b"}}},
			{Name: "idx_c", Columns: []IndexCol{{Name: "c"}}},
		},
	})
	require.NoError(t, err)
	return svc, store, def
}

func incarnationNamed(t *testing.T, def *TableDef, name string) uint64 {
	t.Helper()
	for _, idx := range def.Indexes {
		if idx.Name == name {
			return idx.Incarnation
		}
	}
	t.Fatalf("%s has no index %s", def.Name, name)
	return 0
}

func hasIndexNamed(def *TableDef, name string) bool {
	for _, idx := range def.Indexes {
		if idx.Name == name {
			return true
		}
	}
	return false
}

// TestTableService_DropColumn_ReincarnatesTheIndexesItChanges: the journal's
// Target gives a narrowed index a fresh incarnation, drops an emptied one,
// and leaves an untouched one alone.
func TestTableService_DropColumn_ReincarnatesTheIndexesItChanges(t *testing.T) {
	svc, _, def := newIndexedTable(t)
	_, err := svc.AlterTable(tenantCtx("acme"), &AlterTableRequest{
		Database: "db", Name: "t", Changes: []AlterTableChange{{Action: AlterDropColumn, Name: "b"}},
	})
	var rewrite *TableRewriteRequiredError
	require.ErrorAs(t, err, &rewrite)

	journal, _, err := svc.RewriteJournal(tenantCtx("acme"), "db", "t")
	require.NoError(t, err)
	target := journal.Target
	assert.Greater(t, incarnationNamed(t, target, "idx_ab"), def.IndexIncarnations, "a narrowed index is a new incarnation")
	assert.False(t, hasIndexNamed(target, "idx_b"), "an index left with no columns is dropped")
	assert.Equal(t, incarnationNamed(t, def, "idx_c"), incarnationNamed(t, target, "idx_c"), "an untouched index keeps its incarnation")
	assert.Equal(t, incarnationNamed(t, target, "idx_ab"), target.IndexIncarnations)
}

// TestTableService_ModifyColumn_ReincarnatesTheIndexesOnIt: a MODIFY that
// changes the column's encoding re-incarnates every index on it.
func TestTableService_ModifyColumn_ReincarnatesTheIndexesOnIt(t *testing.T) {
	svc, _, def := newIndexedTable(t)
	_, err := svc.AlterTable(tenantCtx("acme"), &AlterTableRequest{
		Database: "db", Name: "t",
		Changes: []AlterTableChange{{Action: AlterModifyColumn, Name: "c", Column: ColumnDef{Name: "c", Type: "BIGINT"}}},
	})
	var rewrite *TableRewriteRequiredError
	require.ErrorAs(t, err, &rewrite)

	journal, _, err := svc.RewriteJournal(tenantCtx("acme"), "db", "t")
	require.NoError(t, err)
	assert.Greater(t, incarnationNamed(t, journal.Target, "idx_c"), def.IndexIncarnations)
	assert.Equal(t, incarnationNamed(t, def, "idx_ab"), incarnationNamed(t, journal.Target, "idx_ab"))
}

// TestTableService_RenameColumn_KeepsIncarnations: a rename re-encodes
// nothing, so it keeps every incarnation.
func TestTableService_RenameColumn_KeepsIncarnations(t *testing.T) {
	svc, _, def := newIndexedTable(t)
	updated, err := svc.AlterTable(tenantCtx("acme"), &AlterTableRequest{
		Database: "db", Name: "t",
		Changes: []AlterTableChange{{Action: AlterRenameColumn, Name: "b", NewName: "bb"}},
	})
	require.NoError(t, err)
	for _, name := range []string{"idx_ab", "idx_b", "idx_c"} {
		assert.Equal(t, incarnationNamed(t, def, name), incarnationNamed(t, updated, name), name)
	}
}

// TestTableService_CompleteRewrite_ReclaimsRetiredIncarnations: the
// transaction that makes Target the definition publishes one job naming
// every incarnation Target no longer lists -- the narrowed index's old one
// and the emptied index's -- fenced on the metadata record and generation.
func TestTableService_CompleteRewrite_ReclaimsRetiredIncarnations(t *testing.T) {
	svc, store, def := newIndexedTable(t)
	ctx := tenantCtx("acme")
	_, err := svc.AlterTable(ctx, &AlterTableRequest{
		Database: "db", Name: "t", Changes: []AlterTableChange{{Action: AlterDropColumn, Name: "b"}},
	})
	var rewrite *TableRewriteRequiredError
	require.ErrorAs(t, err, &rewrite)
	require.Empty(t, store.keysWithPrefix(reclaimJobPrefix), "nothing is reclaimed while the old definition is live")
	meta, err := store.GetRevision(ctx, tableMetadataKey("db", "t"))
	require.NoError(t, err)

	var jobsAtCommit []string
	store.beforeExecute = func() { jobsAtCommit = store.keysWithPrefix(reclaimJobPrefix) }
	completed, err := svc.CompleteRewrite(ctx, "db", "t")
	require.NoError(t, err)
	assert.Empty(t, jobsAtCommit, "the job commits with the definition, not before it")

	job, entry := newestReclaimJob(t, store, nil)
	assert.ElementsMatch(t, []string{
		tableIndexPrefixFor("db", def.TableID, 0, incarnationNamed(t, def, "idx_ab")),
		tableIndexPrefixFor("db", def.TableID, 0, incarnationNamed(t, def, "idx_b")),
	}, job.KeyPrefixes)
	assert.Equal(t, []ReclaimFence{
		{Key: tableMetadataKey("db", "t"), ModRevision: meta.ModRevision},
		{Key: tableGenerationKey("db", def.TableID), ModRevision: 0},
	}, entry.Fences)
	assert.Greater(t, incarnationNamed(t, completed, "idx_ab"), def.IndexIncarnations)
}

// TestTableService_CompleteRewrite_UnchangedIndexesPublishNothing: a rewrite
// touching no index publishes no job.
func TestTableService_CompleteRewrite_UnchangedIndexesPublishNothing(t *testing.T) {
	svc, store, _ := newIndexedTable(t)
	ctx := tenantCtx("acme")
	_, err := svc.AlterTable(ctx, &AlterTableRequest{
		Database: "db", Name: "t",
		Changes: []AlterTableChange{{Action: AlterModifyColumn, Name: "id", Column: ColumnDef{Name: "id", Type: "BIGINT UNSIGNED", Nullable: true}}},
	})
	var rewrite *TableRewriteRequiredError
	require.ErrorAs(t, err, &rewrite)
	_, err = svc.CompleteRewrite(ctx, "db", "t")
	require.NoError(t, err)
	assert.Empty(t, store.keysWithPrefix(reclaimJobPrefix))
}

// TestTableService_AbortRewrite_ReclaimsTheUnusedIncarnations: an aborted
// rewrite may have built entries for Target's fresh incarnations; the abort
// publishes their reclaim in the transaction that discards the journal.
func TestTableService_AbortRewrite_ReclaimsTheUnusedIncarnations(t *testing.T) {
	svc, store, def := newIndexedTable(t)
	ctx := tenantCtx("acme")
	_, err := svc.AlterTable(ctx, &AlterTableRequest{
		Database: "db", Name: "t", Changes: []AlterTableChange{{Action: AlterDropColumn, Name: "b"}},
	})
	var rewrite *TableRewriteRequiredError
	require.ErrorAs(t, err, &rewrite)
	journal, _, err := svc.RewriteJournal(ctx, "db", "t")
	require.NoError(t, err)

	require.NoError(t, svc.AbortRewrite(ctx, "db", "t"))
	job, _ := newestReclaimJob(t, store, nil)
	assert.Equal(t, []string{
		tableIndexPrefixFor("db", def.TableID, 0, incarnationNamed(t, journal.Target, "idx_ab")),
	}, job.KeyPrefixes)
	live, err := svc.GetTable(ctx, "db", "t")
	require.NoError(t, err)
	assert.Equal(t, incarnationNamed(t, def, "idx_ab"), incarnationNamed(t, live, "idx_ab"), "the live definition is untouched")
}

// alterTestDef returns a table with testColumns (id auto-increment, email,
// created_at) and one CHECK constraint.
func alterTestDef() *TableDef {
	return &TableDef{
		Name:          "users",
		Database:      "shop",
		Columns:       testColumns(),
		AutoIncColumn: "id",
		Checks:        []CheckDef{{Name: "email_set", Expression: "email <> ''", Enforced: true}},
	}
}

// TestApplyAlterChanges_Outcomes pins, for each ALTER action, whether it
// rewrites stored rows, whether it changes the row layout, and the
// definition it leaves.
func TestApplyAlterChanges_Outcomes(t *testing.T) {
	tests := []struct {
		name        string
		change      AlterTableChange
		wantRewrite bool
		wantLayout  bool
		check       func(t *testing.T, def *TableDef)
	}{
		{
			name:   "rename column",
			change: AlterTableChange{Action: AlterRenameColumn, Name: "email", NewName: "mail"},
			check: func(t *testing.T, def *TableDef) {
				if def.Columns[1].Name != "mail" {
					t.Fatalf("column 1 = %q, want mail", def.Columns[1].Name)
				}
			},
		},
		{
			name:   "rename column to a case variant of itself",
			change: AlterTableChange{Action: AlterRenameColumn, Name: "email", NewName: "Email"},
			check: func(t *testing.T, def *TableDef) {
				if def.Columns[1].Name != "Email" {
					t.Fatalf("column 1 = %q, want Email", def.Columns[1].Name)
				}
			},
		},
		{
			name:   "modify restating the column keeps its name",
			change: AlterTableChange{Action: AlterModifyColumn, Name: "email", Column: ColumnDef{Type: "VARCHAR(255)", Comment: "contact"}},
			check: func(t *testing.T, def *TableDef) {
				if def.Columns[1].Name != "email" || def.Columns[1].Comment != "contact" {
					t.Fatalf("column 1 = %+v, want email with the new comment", def.Columns[1])
				}
			},
		},
		{
			name:   "modify renaming without a layout change",
			change: AlterTableChange{Action: AlterModifyColumn, Name: "email", Column: ColumnDef{Name: "contact", Type: "varchar(255)"}},
			check: func(t *testing.T, def *TableDef) {
				if def.Columns[1].Name != "contact" {
					t.Fatalf("column 1 = %q, want contact", def.Columns[1].Name)
				}
			},
		},
		{
			name:        "modify changing the type",
			change:      AlterTableChange{Action: AlterModifyColumn, Name: "email", Column: ColumnDef{Type: "VARCHAR(512)"}},
			wantRewrite: true,
			wantLayout:  true,
			check: func(t *testing.T, def *TableDef) {
				if def.Columns[1].Type != "VARCHAR(512)" {
					t.Fatalf("column 1 type = %q, want VARCHAR(512)", def.Columns[1].Type)
				}
			},
		},
		{
			name:        "modify renaming and changing nullability",
			change:      AlterTableChange{Action: AlterModifyColumn, Name: "email", Column: ColumnDef{Name: "address", Type: "VARCHAR(255)", Nullable: true}},
			wantRewrite: true,
			wantLayout:  true,
			check: func(t *testing.T, def *TableDef) {
				if def.Columns[1].Name != "address" || !def.Columns[1].Nullable {
					t.Fatalf("column 1 = %+v, want nullable address", def.Columns[1])
				}
			},
		},
		{
			name:        "drop column",
			change:      AlterTableChange{Action: AlterDropColumn, Name: "created_at"},
			wantRewrite: true,
			wantLayout:  true,
			check: func(t *testing.T, def *TableDef) {
				if len(def.Columns) != 2 {
					t.Fatalf("columns = %d, want 2", len(def.Columns))
				}
			},
		},
		{
			name:       "add column",
			change:     AlterTableChange{Action: AlterAddColumn, Column: ColumnDef{Name: "nickname", Type: "VARCHAR(64)", Nullable: true}},
			wantLayout: true,
			check: func(t *testing.T, def *TableDef) {
				if len(def.Columns) != 4 || def.Columns[3].Name != "nickname" {
					t.Fatalf("columns = %+v, want nickname appended", def.Columns)
				}
			},
		},
		{
			name:   "add check",
			change: AlterTableChange{Action: AlterAddCheck, Check: CheckDef{Name: "created_set", Expression: "created_at IS NOT NULL"}},
			check: func(t *testing.T, def *TableDef) {
				if len(def.Checks) != 2 || def.Checks[1].Name != "created_set" {
					t.Fatalf("checks = %+v, want created_set appended", def.Checks)
				}
			},
		},
		{
			name:   "drop check matches case-insensitively",
			change: AlterTableChange{Action: AlterDropCheck, Name: "EMAIL_SET"},
			check: func(t *testing.T, def *TableDef) {
				if len(def.Checks) != 0 {
					t.Fatalf("checks = %+v, want none", def.Checks)
				}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			def := alterTestDef()
			rewrite, layout, err := applyAlterChanges(def, []AlterTableChange{tc.change})
			if err != nil {
				t.Fatalf("applyAlterChanges: %v", err)
			}
			if rewrite != tc.wantRewrite || layout != tc.wantLayout {
				t.Fatalf("rewrite, layout = %v, %v; want %v, %v", rewrite, layout, tc.wantRewrite, tc.wantLayout)
			}
			if def.AutoIncColumn != "id" {
				t.Fatalf("AutoIncColumn = %q, want id", def.AutoIncColumn)
			}
			tc.check(t, def)
		})
	}
}

// TestApplyAlterChanges_Refusals pins the typed error each invalid ALTER
// change is refused with.
func TestApplyAlterChanges_Refusals(t *testing.T) {
	tests := []struct {
		name   string
		change AlterTableChange
		want   func(error) bool
	}{
		{
			name:   "rename an unknown column",
			change: AlterTableChange{Action: AlterRenameColumn, Name: "missing", NewName: "other"},
			want:   func(err error) bool { var e *TableColumnNotFoundError; return errors.As(err, &e) },
		},
		{
			name:   "rename onto an existing column",
			change: AlterTableChange{Action: AlterRenameColumn, Name: "email", NewName: "ID"},
			want:   func(err error) bool { var e *TableDuplicateColumnError; return errors.As(err, &e) },
		},
		{
			name:   "rename to an empty name",
			change: AlterTableChange{Action: AlterRenameColumn, Name: "email", NewName: ""},
			want:   func(err error) bool { return err != nil },
		},
		{
			name:   "modify an unknown column",
			change: AlterTableChange{Action: AlterModifyColumn, Name: "missing", Column: ColumnDef{Type: "VARCHAR(10)"}},
			want:   func(err error) bool { var e *TableColumnNotFoundError; return errors.As(err, &e) },
		},
		{
			name:   "modify onto an existing column name",
			change: AlterTableChange{Action: AlterModifyColumn, Name: "email", Column: ColumnDef{Name: "created_at", Type: "VARCHAR(255)"}},
			want:   func(err error) bool { var e *TableDuplicateColumnError; return errors.As(err, &e) },
		},
		{
			name:   "modify to an unsupported type",
			change: AlterTableChange{Action: AlterModifyColumn, Name: "email", Column: ColumnDef{Type: "NOT_A_TYPE"}},
			want:   func(err error) bool { var e *TableUnsupportedColumnTypeError; return errors.As(err, &e) },
		},
		{
			name:   "modify into a second auto-increment column",
			change: AlterTableChange{Action: AlterModifyColumn, Name: "email", Column: ColumnDef{Type: "BIGINT UNSIGNED", AutoIncrement: true}},
			want:   func(err error) bool { var e *TableMultipleAutoIncrementError; return errors.As(err, &e) },
		},
		{
			name:   "drop an unknown column",
			change: AlterTableChange{Action: AlterDropColumn, Name: "missing"},
			want:   func(err error) bool { var e *TableColumnNotFoundError; return errors.As(err, &e) },
		},
		{
			name:   "add an existing column",
			change: AlterTableChange{Action: AlterAddColumn, Column: ColumnDef{Name: "email", Type: "VARCHAR(10)"}},
			want:   func(err error) bool { return err != nil },
		},
		{
			name:   "add a check that exists",
			change: AlterTableChange{Action: AlterAddCheck, Check: CheckDef{Name: "Email_Set", Expression: "1 = 1"}},
			want:   func(err error) bool { var e *TableCheckAlreadyExistsError; return errors.As(err, &e) },
		},
		{
			name:   "add a check without a name",
			change: AlterTableChange{Action: AlterAddCheck, Check: CheckDef{Expression: "1 = 1"}},
			want:   func(err error) bool { return err != nil },
		},
		{
			name:   "drop an unknown check",
			change: AlterTableChange{Action: AlterDropCheck, Name: "missing"},
			want:   func(err error) bool { var e *TableCheckNotFoundError; return errors.As(err, &e) },
		},
		{
			name:   "unknown action",
			change: AlterTableChange{Action: AlterAction("partition_by")},
			want:   func(err error) bool { var e *TableUnsupportedAlterActionError; return errors.As(err, &e) },
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := applyAlterChanges(alterTestDef(), []AlterTableChange{tc.change})
			if !tc.want(err) {
				t.Fatalf("unexpected error %v (%T)", err, err)
			}
		})
	}
}

// errCatalogReadTimeout is what a catalog read answers when it could not run:
// the shard between leaders, or a ReadIndex that timed out under load.
var errCatalogReadTimeout = &ReadError{Err: quicraft.ErrTimeout}

// newCatalogReadService returns a service holding table db.t, and its store.
func newCatalogReadService(t *testing.T) (*TableService, *fakeCatalogStore, context.Context) {
	t.Helper()
	svc, store := newTestTableService()
	ctx := tenant.WithTenantID(context.Background(), "acme")
	_, err := svc.CreateTable(ctx, &CreateTableRequest{Database: "db", Name: "t", Columns: testColumns()})
	require.NoError(t, err)
	return svc, store, ctx
}

// failReadsOf makes every read of key fail as a read that could not run.
func failReadsOf(store *fakeCatalogStore, key string) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.failReads = map[string]error{key: errCatalogReadTimeout}
}

// requireTheReadsOwnError asserts err is the read failure itself: retryable
// by its cause, and not the permanent answer absent would give.
func requireTheReadsOwnError(t *testing.T, err error, absent any) {
	t.Helper()
	require.Error(t, err)
	require.False(t, errors.As(err, absent), "a read that could not run was answered %T: %v", absent, err)
	require.ErrorIs(t, err, quicraft.ErrTimeout)
	require.True(t, LeadershipTransient(err), "the read's own error must stay retryable: %v", err)
}

// TestTableService_DefinitionReadThatCouldNotRunIsNotAMissingTable pins that
// only an absent definition is a missing table. Every operation that reads a
// table's definition used to answer ANY failed read with TableNotFoundError,
// a permanent answer: under contention a DROP TABLE of a table the same
// test had just created and queried was refused "table not found".
func TestTableService_DefinitionReadThatCouldNotRunIsNotAMissingTable(t *testing.T) {
	fk := ForeignKeyDef{Name: "fk_t", Columns: []string{"id"}, ParentTable: "t", ParentColumns: []string{"id"}}
	ops := map[string]func(context.Context, *TableService) error{
		"GetTable": func(ctx context.Context, svc *TableService) error {
			_, err := svc.GetTable(ctx, "db", "t")
			return err
		},
		"DropTable": func(ctx context.Context, svc *TableService) error {
			return svc.DropTable(ctx, &DropTableRequest{Database: "db", Name: "t"})
		},
		"RenameTable": func(ctx context.Context, svc *TableService) error {
			return svc.RenameTable(ctx, &RenameTableRequest{Database: "db", From: "t", To: "t2"})
		},
		"TruncateTable": func(ctx context.Context, svc *TableService) error {
			_, err := svc.TruncateTable(ctx, "db", "t", true)
			return err
		},
		"AlterTable": func(ctx context.Context, svc *TableService) error {
			_, err := svc.AlterTable(ctx, &AlterTableRequest{
				Database: "db", Name: "t",
				Changes: []AlterTableChange{{Action: AlterAddColumn, Column: ColumnDef{Name: "note", Type: "TEXT"}}},
			})
			return err
		},
		"CreateIndex": func(ctx context.Context, svc *TableService) error {
			return svc.CreateIndex(ctx, &CreateTableIndexRequest{
				Database: "db", Table: "t", Index: TableIndex{Name: "idx_email", Columns: []IndexCol{{Name: "email"}}},
			})
		},
		"DropIndex": func(ctx context.Context, svc *TableService) error {
			return svc.DropIndex(ctx, "db", "t", "idx_email")
		},
		"RenameIndex": func(ctx context.Context, svc *TableService) error {
			return svc.RenameIndex(ctx, &RenameTableIndexRequest{Database: "db", Table: "t", From: "idx_email", To: "idx_mail"})
		},
		"AddForeignKey": func(ctx context.Context, svc *TableService) error {
			return svc.AddForeignKey(ctx, &CreateTableForeignKeyRequest{Database: "db", Table: "t", ForeignKey: fk})
		},
		"DropForeignKey": func(ctx context.Context, svc *TableService) error {
			return svc.DropForeignKey(ctx, "db", "t", "fk_t")
		},
		"UpdateForeignKey": func(ctx context.Context, svc *TableService) error {
			return svc.UpdateForeignKey(ctx, &UpdateTableForeignKeyRequest{Database: "db", Table: "t", Name: "fk_t", ForeignKey: fk})
		},
	}
	for name, op := range ops {
		t.Run(name, func(t *testing.T) {
			svc, store, ctx := newCatalogReadService(t)
			failReadsOf(store, tableMetadataKey("db", "t"))
			var notFound *TableNotFoundError
			requireTheReadsOwnError(t, op(ctx, svc), &notFound)
		})
	}
}

// TestTableService_DefinitionReadOfAnAbsentTableIsStillNotFound is the other
// half: a definition the store reports absent is a missing table, through
// the same reads.
func TestTableService_DefinitionReadOfAnAbsentTableIsStillNotFound(t *testing.T) {
	svc, _ := newTestTableService()
	ctx := context.Background()
	var notFound *TableNotFoundError

	_, err := svc.GetTable(ctx, "db", "missing")
	require.ErrorAs(t, err, &notFound)
	require.ErrorAs(t, svc.DropTable(ctx, &DropTableRequest{Database: "db", Name: "missing"}), &notFound)
	require.ErrorAs(t, svc.DropIndex(ctx, "db", "missing", "idx"), &notFound)
	require.ErrorAs(t, svc.DropForeignKey(ctx, "db", "missing", "fk"), &notFound)
}

// TestTableService_JournalReadThatCouldNotRunIsNotNoRewrite pins the same
// rule for the rewrite journal. TableNoRewriteInProgressError is a final
// answer -- a caller of CompleteRewrite treats it as the rewrite having
// completed -- so a journal read that could not run must not give it.
func TestTableService_JournalReadThatCouldNotRunIsNotNoRewrite(t *testing.T) {
	ops := map[string]func(context.Context, *TableService) error{
		"RewriteJournal": func(ctx context.Context, svc *TableService) error {
			_, _, err := svc.RewriteJournal(ctx, "db", "t")
			return err
		},
		"CompleteRewrite": func(ctx context.Context, svc *TableService) error {
			_, err := svc.CompleteRewrite(ctx, "db", "t")
			return err
		},
		"AbortRewrite": func(ctx context.Context, svc *TableService) error {
			return svc.AbortRewrite(ctx, "db", "t")
		},
	}
	for name, op := range ops {
		t.Run(name, func(t *testing.T) {
			svc, store, ctx := newCatalogReadService(t)
			openRewrite(t, svc)
			failReadsOf(store, tableDDLJournalKey("db", "t"))
			var none *TableNoRewriteInProgressError
			requireTheReadsOwnError(t, op(ctx, svc), &none)
		})
	}

	// GetTable reads the journal to decide whether a rewrite is open; a
	// journal read that could not run must not decide "no rewrite" and hand
	// back the pre-rewrite definition as if it were settled.
	t.Run("GetTable", func(t *testing.T) {
		svc, store, ctx := newCatalogReadService(t)
		openRewrite(t, svc)
		failReadsOf(store, tableDDLJournalKey("db", "t"))
		_, err := svc.GetTable(ctx, "db", "t")
		var none *TableNoRewriteInProgressError
		requireTheReadsOwnError(t, err, &none)
	})

	// RewriteJournal then reads the live definition.
	t.Run("RewriteJournalDefinition", func(t *testing.T) {
		svc, store, ctx := newCatalogReadService(t)
		openRewrite(t, svc)
		failReadsOf(store, tableMetadataKey("db", "t"))
		_, _, err := svc.RewriteJournal(ctx, "db", "t")
		var notFound *TableNotFoundError
		requireTheReadsOwnError(t, err, &notFound)
	})
}

// TestTableService_ViewCatalog_Lifecycle creates, reads, lists and drops a
// view through the TableService view catalog.
func TestTableService_ViewCatalog_Lifecycle(t *testing.T) {
	svc, _ := newTestTableService()
	ctx := context.Background()

	def, err := svc.CreateView(ctx, &CreateViewRequest{
		Database:        "shop",
		Name:            "recent",
		SelectStatement: "SELECT id FROM orders",
		CreateStatement: "CREATE VIEW recent AS SELECT id FROM orders",
	})
	if err != nil {
		t.Fatalf("CreateView: %v", err)
	}
	if def.Name != "recent" || def.Database != "shop" || def.CreatedAt.IsZero() {
		t.Fatalf("CreateView returned %+v", def)
	}

	var exists *ViewAlreadyExistsError
	if _, err := svc.CreateView(ctx, &CreateViewRequest{Database: "shop", Name: "recent", SelectStatement: "SELECT 1"}); !errors.As(err, &exists) {
		t.Fatalf("second CreateView: want ViewAlreadyExistsError, got %v", err)
	}

	got, err := svc.GetView(ctx, "shop", "recent")
	if err != nil {
		t.Fatalf("GetView: %v", err)
	}
	if got.SelectStatement != "SELECT id FROM orders" || got.CreateStatement != def.CreateStatement {
		t.Fatalf("GetView returned %+v", got)
	}

	if _, err := svc.CreateView(ctx, &CreateViewRequest{Database: "shop", Name: "older", SelectStatement: "SELECT 2"}); err != nil {
		t.Fatalf("CreateView older: %v", err)
	}
	if _, err := svc.CreateView(ctx, &CreateViewRequest{Database: "other", Name: "elsewhere", SelectStatement: "SELECT 3"}); err != nil {
		t.Fatalf("CreateView other db: %v", err)
	}
	views, err := svc.ListViews(ctx, "shop")
	if err != nil {
		t.Fatalf("ListViews: %v", err)
	}
	names := map[string]bool{}
	for _, v := range views {
		names[v.Name] = true
	}
	if len(views) != 2 || !names["recent"] || !names["older"] {
		t.Fatalf("ListViews(shop) = %v, want recent and older only", names)
	}

	if err := svc.DropView(ctx, "shop", "recent"); err != nil {
		t.Fatalf("DropView: %v", err)
	}
	var notFound *ViewNotFoundError
	if _, err := svc.GetView(ctx, "shop", "recent"); !errors.As(err, &notFound) {
		t.Fatalf("GetView after drop: want ViewNotFoundError, got %v", err)
	}
	if err := svc.DropView(ctx, "shop", "recent"); !errors.As(err, &notFound) {
		t.Fatalf("second DropView: want ViewNotFoundError, got %v", err)
	}
	views, err = svc.ListViews(ctx, "shop")
	if err != nil || len(views) != 1 || views[0].Name != "older" {
		t.Fatalf("ListViews after drop = %v, %v; want [older]", views, err)
	}
}

// TestTableService_ViewCatalog_RejectsBadRequests pins the validation every
// view call runs before it touches the store.
func TestTableService_ViewCatalog_RejectsBadRequests(t *testing.T) {
	svc, store := newTestTableService()
	ctx := context.Background()

	var emptyDB *TableEmptyDatabaseError
	if _, err := svc.CreateView(ctx, &CreateViewRequest{Name: "v", SelectStatement: "SELECT 1"}); !errors.As(err, &emptyDB) {
		t.Fatalf("CreateView without database: want TableEmptyDatabaseError, got %v", err)
	}
	if err := svc.DropView(ctx, "", "v"); !errors.As(err, &emptyDB) {
		t.Fatalf("DropView without database: want TableEmptyDatabaseError, got %v", err)
	}
	if _, err := svc.GetView(ctx, "", "v"); !errors.As(err, &emptyDB) {
		t.Fatalf("GetView without database: want TableEmptyDatabaseError, got %v", err)
	}
	if _, err := svc.ListViews(ctx, ""); !errors.As(err, &emptyDB) {
		t.Fatalf("ListViews without database: want TableEmptyDatabaseError, got %v", err)
	}

	var empty *ViewDefinitionEmptyError
	if _, err := svc.CreateView(ctx, &CreateViewRequest{Database: "shop", Name: "v", SelectStatement: "  \t"}); !errors.As(err, &empty) {
		t.Fatalf("CreateView with blank SELECT: want ViewDefinitionEmptyError, got %v", err)
	}

	putErr := errors.New("put refused")
	store.injectPutIfAbsentErr = putErr
	if _, err := svc.CreateView(ctx, &CreateViewRequest{Database: "shop", Name: "v", SelectStatement: "SELECT 1"}); !errors.Is(err, putErr) {
		t.Fatalf("CreateView on a failing store: want %v, got %v", putErr, err)
	}
	if len(store.data) != 0 {
		t.Fatalf("rejected CreateView calls wrote %d keys", len(store.data))
	}
}

// TestTableService_ListViews_StoreStates covers what ListViews does with each
// shape a catalog entry can have in the store: a failed listing, a bare
// prefix key, an empty value (a view dropped between List and Get) and an
// undecodable definition.
func TestTableService_ListViews_StoreStates(t *testing.T) {
	ctx := context.Background()

	t.Run("list error", func(t *testing.T) {
		svc, store := newTestTableService()
		listErr := errors.New("list unavailable")
		store.injectListErr = listErr
		var meta *TableMetadataError
		_, err := svc.ListViews(ctx, "shop")
		if !errors.As(err, &meta) || !errors.Is(err, listErr) {
			t.Fatalf("want TableMetadataError wrapping %v, got %v", listErr, err)
		}
	})

	t.Run("bare prefix and empty value are skipped", func(t *testing.T) {
		svc, store := newTestTableService()
		if _, err := svc.CreateView(ctx, &CreateViewRequest{Database: "shop", Name: "live", SelectStatement: "SELECT 1"}); err != nil {
			t.Fatalf("CreateView: %v", err)
		}
		if _, err := store.PutIfAbsent(ctx, viewCatalogScanPrefix("shop"), []byte("{}")); err != nil {
			t.Fatalf("seed bare prefix: %v", err)
		}
		if _, err := store.PutIfAbsent(ctx, viewMetadataKey("shop", "gone"), nil); err != nil {
			t.Fatalf("seed empty value: %v", err)
		}
		views, err := svc.ListViews(ctx, "shop")
		if err != nil || len(views) != 1 || views[0].Name != "live" {
			t.Fatalf("ListViews = %v, %v; want [live]", views, err)
		}
	})

	t.Run("undecodable definition fails", func(t *testing.T) {
		svc, store := newTestTableService()
		if _, err := store.PutIfAbsent(ctx, viewMetadataKey("shop", "broken"), []byte("{not json")); err != nil {
			t.Fatalf("seed: %v", err)
		}
		var meta *TableMetadataError
		if _, err := svc.GetView(ctx, "shop", "broken"); !errors.As(err, &meta) {
			t.Fatalf("GetView: want TableMetadataError, got %v", err)
		}
		if _, err := svc.ListViews(ctx, "shop"); !errors.As(err, &meta) {
			t.Fatalf("ListViews: want TableMetadataError, got %v", err)
		}
	})
}
