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

package service

import (
	"context"
	"errors"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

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
