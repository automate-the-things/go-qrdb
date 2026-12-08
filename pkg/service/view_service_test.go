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
)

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
