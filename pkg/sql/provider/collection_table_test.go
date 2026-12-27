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
	"io"
	"strconv"
	"testing"

	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// mockCollectionService
// ---------------------------------------------------------------------------

type mockCollectionService struct {
	createFn   func(ctx context.Context, req *service.CreateCollectionRequest) (*service.CollectionInfo, error)
	dropFn     func(ctx context.Context, req *service.DropCollectionRequest) error
	listColFn  func(ctx context.Context, req *service.ListCollectionsRequest) (*service.ListCollectionsResponse, error)
	getInfoFn  func(ctx context.Context, db, name string) (*service.CollectionInfo, error)
	insertFn   func(ctx context.Context, req *service.InsertDocumentRequest) (*service.InsertDocumentResponse, error)
	getFn      func(ctx context.Context, req *service.GetDocumentRequest) (*service.GetDocumentResponse, error)
	updateFn   func(ctx context.Context, req *service.UpdateDocumentRequest) (*service.UpdateDocumentResponse, error)
	upsertFn   func(ctx context.Context, req *service.UpsertDocumentRequest) (*service.UpsertDocumentResponse, error)
	deleteFn   func(ctx context.Context, req *service.DeleteDocumentRequest) (*service.DeleteDocumentResponse, error)
	listDocsFn func(ctx context.Context, req *service.ListDocumentsRequest) (*service.ListDocumentsResponse, error)
}

func (m *mockCollectionService) CreateCollection(ctx context.Context, req *service.CreateCollectionRequest) (*service.CollectionInfo, error) {
	if m.createFn != nil {
		return m.createFn(ctx, req)
	}
	return nil, nil
}

func (m *mockCollectionService) DropCollection(ctx context.Context, req *service.DropCollectionRequest) error {
	if m.dropFn != nil {
		return m.dropFn(ctx, req)
	}
	return nil
}

func (m *mockCollectionService) ListCollections(ctx context.Context, req *service.ListCollectionsRequest) (*service.ListCollectionsResponse, error) {
	if m.listColFn != nil {
		return m.listColFn(ctx, req)
	}
	return &service.ListCollectionsResponse{}, nil
}

func (m *mockCollectionService) GetCollectionInfo(ctx context.Context, db, name string) (*service.CollectionInfo, error) {
	if m.getInfoFn != nil {
		return m.getInfoFn(ctx, db, name)
	}
	return nil, &service.CollectionNotFoundError{Database: db, Collection: name}
}

func (m *mockCollectionService) InsertDocument(ctx context.Context, req *service.InsertDocumentRequest) (*service.InsertDocumentResponse, error) {
	if m.insertFn != nil {
		return m.insertFn(ctx, req)
	}
	return &service.InsertDocumentResponse{ID: 1}, nil
}

func (m *mockCollectionService) GetDocument(ctx context.Context, req *service.GetDocumentRequest) (*service.GetDocumentResponse, error) {
	if m.getFn != nil {
		return m.getFn(ctx, req)
	}
	return nil, nil
}

func (m *mockCollectionService) UpdateDocument(ctx context.Context, req *service.UpdateDocumentRequest) (*service.UpdateDocumentResponse, error) {
	if m.updateFn != nil {
		return m.updateFn(ctx, req)
	}
	return &service.UpdateDocumentResponse{ID: req.ID}, nil
}

func (m *mockCollectionService) UpsertDocument(ctx context.Context, req *service.UpsertDocumentRequest) (*service.UpsertDocumentResponse, error) {
	if m.upsertFn != nil {
		return m.upsertFn(ctx, req)
	}
	return &service.UpsertDocumentResponse{ID: req.ID}, nil
}

func (m *mockCollectionService) DeleteDocument(ctx context.Context, req *service.DeleteDocumentRequest) (*service.DeleteDocumentResponse, error) {
	if m.deleteFn != nil {
		return m.deleteFn(ctx, req)
	}
	return &service.DeleteDocumentResponse{Deleted: true}, nil
}

func (m *mockCollectionService) ListDocuments(ctx context.Context, req *service.ListDocumentsRequest) (*service.ListDocumentsResponse, error) {
	if m.listDocsFn != nil {
		return m.listDocsFn(ctx, req)
	}
	return &service.ListDocumentsResponse{Documents: []service.GetDocumentResponse{}}, nil
}

// ---------------------------------------------------------------------------
// NewCollectionTable tests
// ---------------------------------------------------------------------------

func TestNewCollectionTable(t *testing.T) {
	svc := &mockCollectionService{}
	tbl := NewCollectionTable(svc, "mydb", "users", map[string]string{
		"name":  "VARCHAR",
		"email": "VARCHAR",
	}, nil)

	require.NotNil(t, tbl)
	assert.Equal(t, "users", tbl.Name())
	assert.Equal(t, "users", tbl.String())
}

func TestCollectionTable_Schema(t *testing.T) {
	tbl := NewCollectionTable(&mockCollectionService{}, "mydb", "users", map[string]string{
		"name":  "VARCHAR",
		"age":   "DOUBLE",
		"email": "VARCHAR",
	}, nil)

	schema := tbl.Schema(newTestContext())

	// _id + 3 fields = 4 columns
	require.Len(t, schema, 4)
	assert.Equal(t, "_id", schema[0].Name)
	assert.True(t, schema[0].PrimaryKey)
	assert.False(t, schema[0].Nullable)
	// Fields are alphabetically sorted: age, email, name
	assert.Equal(t, "age", schema[1].Name)
	assert.True(t, schema[1].Nullable)
	assert.Equal(t, "email", schema[2].Name)
	assert.Equal(t, "name", schema[3].Name)
}

func TestCollectionTable_Schema_Empty(t *testing.T) {
	tbl := NewCollectionTable(&mockCollectionService{}, "mydb", "empty", map[string]string{}, nil)

	schema := tbl.Schema(newTestContext())
	require.Len(t, schema, 1) // only _id
	assert.Equal(t, "_id", schema[0].Name)
}

func TestCollectionTable_Collation(t *testing.T) {
	tbl := NewCollectionTable(&mockCollectionService{}, "mydb", "users", nil, nil)
	assert.Equal(t, sqle.Collation_Default, tbl.Collation())
}

func TestCollectionTable_Partitions(t *testing.T) {
	tbl := NewCollectionTable(&mockCollectionService{}, "mydb", "users", nil, nil)
	ctx := newTestContext()

	iter, err := tbl.Partitions(ctx)
	require.NoError(t, err)

	p, err := iter.Next(ctx)
	require.NoError(t, err)
	assert.Equal(t, []byte("default"), p.Key())

	_, err = iter.Next(ctx)
	assert.ErrorIs(t, err, io.EOF)
}

// ---------------------------------------------------------------------------
// PartitionRows tests
// ---------------------------------------------------------------------------

func TestCollectionTable_PartitionRows_Empty(t *testing.T) {
	svc := &mockCollectionService{
		listDocsFn: func(_ context.Context, _ *service.ListDocumentsRequest) (*service.ListDocumentsResponse, error) {
			return &service.ListDocumentsResponse{Documents: []service.GetDocumentResponse{}}, nil
		},
	}
	tbl := NewCollectionTable(svc, "mydb", "users", map[string]string{"name": "VARCHAR"}, nil)
	ctx := newTestContext()

	iter, err := tbl.PartitionRows(ctx, &collectionPartition{})
	require.NoError(t, err)

	_, err = iter.Next(ctx)
	assert.ErrorIs(t, err, io.EOF)
}

func TestCollectionTable_PartitionRows_WithData(t *testing.T) {
	svc := &mockCollectionService{
		listDocsFn: func(_ context.Context, _ *service.ListDocumentsRequest) (*service.ListDocumentsResponse, error) {
			return &service.ListDocumentsResponse{
				Documents: []service.GetDocumentResponse{
					{ID: 1, Document: map[string]interface{}{"name": "Alice", "age": float64(30)}},
					{ID: 2, Document: map[string]interface{}{"name": "Bob"}},
				},
			}, nil
		},
	}
	tbl := NewCollectionTable(svc, "mydb", "users", map[string]string{
		"name": "VARCHAR",
		"age":  "DOUBLE",
	}, nil)
	ctx := newTestContext()

	iter, err := tbl.PartitionRows(ctx, &collectionPartition{})
	require.NoError(t, err)

	row1, err := iter.Next(ctx)
	require.NoError(t, err)
	// [_id, age, name] (fields sorted alphabetically)
	assert.Equal(t, uint64(1), row1[0])
	assert.Equal(t, float64(30), row1[1]) // age
	assert.Equal(t, "Alice", row1[2])     // name

	row2, err := iter.Next(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), row2[0])
	assert.Nil(t, row2[1])          // age is nil (missing)
	assert.Equal(t, "Bob", row2[2]) // name

	_, err = iter.Next(ctx)
	assert.ErrorIs(t, err, io.EOF)
}

func TestCollectionTable_PartitionRows_ListError(t *testing.T) {
	listErr := &service.CollectionNotFoundError{Database: "mydb", Collection: "users"}
	svc := &mockCollectionService{
		listDocsFn: func(_ context.Context, _ *service.ListDocumentsRequest) (*service.ListDocumentsResponse, error) {
			return nil, listErr
		},
	}
	tbl := NewCollectionTable(svc, "mydb", "users", nil, nil)
	ctx := newTestContext()

	_, err := tbl.PartitionRows(ctx, &collectionPartition{})
	assert.Equal(t, listErr, err)
}

// pagedDocuments serves total documents, with IDs from 1, at most perPage of
// them a call and never more than the request asks for. The page token is the
// offset of the next page, as service.CollectionService spells it.
func pagedDocuments(total, perPage int) func(context.Context, *service.ListDocumentsRequest) (*service.ListDocumentsResponse, error) {
	return func(_ context.Context, req *service.ListDocumentsRequest) (*service.ListDocumentsResponse, error) {
		offset := 0
		if req.PageToken != "" {
			parsed, err := strconv.Atoi(req.PageToken)
			if err != nil {
				return nil, &service.InvalidPageTokenError{Token: req.PageToken}
			}
			offset = parsed
		}
		end := min(offset+min(perPage, int(req.PageSize)), total)
		resp := &service.ListDocumentsResponse{TotalCount: int64(total)}
		for i := offset; i < end; i++ {
			resp.Documents = append(resp.Documents, service.GetDocumentResponse{ID: uint64(i + 1)})
		}
		if end < total {
			resp.NextPageToken = strconv.Itoa(end)
		}
		return resp, nil
	}
}

// TestCollectionTable_PartitionRows_FollowsEveryPage proves a scan returns
// every document of a collection the service serves in several pages
// (go-qrdb#3355).
func TestCollectionTable_PartitionRows_FollowsEveryPage(t *testing.T) {
	const total = 7
	tbl := NewCollectionTable(&mockCollectionService{listDocsFn: pagedDocuments(total, 3)}, "mydb", "users", nil, nil)
	ctx := newTestContext()

	iter, err := tbl.PartitionRows(ctx, &collectionPartition{})
	require.NoError(t, err)
	rows, err := sqle.RowIterToRows(ctx, iter)
	require.NoError(t, err)

	require.Len(t, rows, total)
	for i, row := range rows {
		assert.Equal(t, uint64(i+1), row[0])
	}
}

// TestCollectionTable_PartitionRows_LaterPageError proves an error on a later
// page fails the scan instead of returning the pages read before it.
func TestCollectionTable_PartitionRows_LaterPageError(t *testing.T) {
	listErr := &service.CollectionNotFoundError{Database: "mydb", Collection: "users"}
	pages := pagedDocuments(7, 3)
	svc := &mockCollectionService{
		listDocsFn: func(ctx context.Context, req *service.ListDocumentsRequest) (*service.ListDocumentsResponse, error) {
			if req.PageToken != "" {
				return nil, listErr
			}
			return pages(ctx, req)
		},
	}
	tbl := NewCollectionTable(svc, "mydb", "users", nil, nil)

	iter, err := tbl.PartitionRows(newTestContext(), &collectionPartition{})
	assert.Equal(t, listErr, err)
	assert.Nil(t, iter)
}

// TestCollectionTable_PartitionRows_StopsWithTheStatement proves no further
// page is read once the statement's context has ended.
func TestCollectionTable_PartitionRows_StopsWithTheStatement(t *testing.T) {
	stmtCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	calls := 0
	pages := pagedDocuments(7, 3)
	svc := &mockCollectionService{
		listDocsFn: func(ctx context.Context, req *service.ListDocumentsRequest) (*service.ListDocumentsResponse, error) {
			calls++
			cancel()
			return pages(ctx, req)
		},
	}
	tbl := NewCollectionTable(svc, "mydb", "users", nil, nil)

	_, err := tbl.PartitionRows(sqle.NewContext(stmtCtx), &collectionPartition{})
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 1, calls)
}

// ---------------------------------------------------------------------------
// Inserter tests
// ---------------------------------------------------------------------------

func TestCollectionTable_Insert(t *testing.T) {
	var insertedDoc map[string]interface{}
	svc := &mockCollectionService{
		insertFn: func(_ context.Context, req *service.InsertDocumentRequest) (*service.InsertDocumentResponse, error) {
			insertedDoc = req.Document
			return &service.InsertDocumentResponse{ID: 42}, nil
		},
	}
	tbl := NewCollectionTable(svc, "mydb", "users", map[string]string{
		"email": "VARCHAR",
		"name":  "VARCHAR",
	}, nil)
	ctx := newTestContext()

	inserter := tbl.Inserter(ctx)
	require.NotNil(t, inserter)

	// Row: [_id, email, name] (sorted field order)
	err := inserter.Insert(ctx, sqle.Row{nil, "alice@example.com", "Alice"})
	require.NoError(t, err)

	assert.Equal(t, "alice@example.com", insertedDoc["email"])
	assert.Equal(t, "Alice", insertedDoc["name"])
}

func TestCollectionTable_Insert_Error(t *testing.T) {
	insertErr := &service.CollectionNotFoundError{Database: "mydb", Collection: "users"}
	svc := &mockCollectionService{
		insertFn: func(_ context.Context, _ *service.InsertDocumentRequest) (*service.InsertDocumentResponse, error) {
			return nil, insertErr
		},
	}
	tbl := NewCollectionTable(svc, "mydb", "users", map[string]string{"name": "VARCHAR"}, nil)
	ctx := newTestContext()

	inserter := tbl.Inserter(ctx)
	err := inserter.Insert(ctx, sqle.Row{nil, "Alice"})
	assert.Equal(t, insertErr, err)
}

// ---------------------------------------------------------------------------
// Deleter tests
// ---------------------------------------------------------------------------

func TestCollectionTable_Delete(t *testing.T) {
	var deletedID uint64
	svc := &mockCollectionService{
		deleteFn: func(_ context.Context, req *service.DeleteDocumentRequest) (*service.DeleteDocumentResponse, error) {
			deletedID = req.ID
			return &service.DeleteDocumentResponse{Deleted: true}, nil
		},
	}
	tbl := NewCollectionTable(svc, "mydb", "users", map[string]string{"name": "VARCHAR"}, nil)
	ctx := newTestContext()

	deleter := tbl.Deleter(ctx)
	err := deleter.Delete(ctx, sqle.Row{uint64(42), "Alice"})
	require.NoError(t, err)
	assert.Equal(t, uint64(42), deletedID)
}

func TestCollectionTable_Delete_EmptyRow(t *testing.T) {
	tbl := NewCollectionTable(&mockCollectionService{}, "mydb", "users", nil, nil)
	ctx := newTestContext()

	deleter := tbl.Deleter(ctx)
	err := deleter.Delete(ctx, sqle.Row{})
	assert.IsType(t, &InvalidKeyError{}, err)
}

func TestCollectionTable_Delete_NilID(t *testing.T) {
	tbl := NewCollectionTable(&mockCollectionService{}, "mydb", "users", nil, nil)
	ctx := newTestContext()

	deleter := tbl.Deleter(ctx)
	err := deleter.Delete(ctx, sqle.Row{nil})
	assert.IsType(t, &InvalidKeyError{}, err)
}

// ---------------------------------------------------------------------------
// Updater tests
// ---------------------------------------------------------------------------

// TestCollectionTable_Update pins the guarded shape of an UPDATE
// (go-qrdb#497): the stored row is read back and the new document is written
// only against the revision that read returned.
func TestCollectionTable_Update(t *testing.T) {
	var updatedID uint64
	var updatedDoc map[string]interface{}
	var guard string
	svc := &mockCollectionService{
		getFn: func(_ context.Context, req *service.GetDocumentRequest) (*service.GetDocumentResponse, error) {
			return &service.GetDocumentResponse{ID: req.ID, Document: map[string]interface{}{"name": "Old"}, Revision: "r1"}, nil
		},
		upsertFn: func(_ context.Context, req *service.UpsertDocumentRequest) (*service.UpsertDocumentResponse, error) {
			updatedID = req.ID
			updatedDoc = req.Document
			guard = req.IfRevision
			return &service.UpsertDocumentResponse{ID: req.ID, Replaced: true}, nil
		},
	}
	tbl := NewCollectionTable(svc, "mydb", "users", map[string]string{"name": "VARCHAR"}, nil)
	ctx := newTestContext()

	updater := tbl.Updater(ctx)
	err := updater.Update(ctx,
		sqle.Row{uint64(1), "Old"},
		sqle.Row{uint64(1), "New"},
	)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), updatedID)
	assert.Equal(t, "New", updatedDoc["name"])
	assert.Equal(t, "r1", guard, "the write must be guarded by the revision read")
}

// TestCollectionTable_Update_StaleRowIsADeadlock is the lost-update half of
// #497: the stored document no longer matches the row the statement computed
// its write from, so nothing is written and the client is told to retry with
// MySQL 1213.
func TestCollectionTable_Update_StaleRowIsADeadlock(t *testing.T) {
	wrote := false
	svc := &mockCollectionService{
		getFn: func(_ context.Context, req *service.GetDocumentRequest) (*service.GetDocumentResponse, error) {
			return &service.GetDocumentResponse{ID: req.ID, Document: map[string]interface{}{"name": "Changed"}, Revision: "r2"}, nil
		},
		upsertFn: func(_ context.Context, req *service.UpsertDocumentRequest) (*service.UpsertDocumentResponse, error) {
			wrote = true
			return &service.UpsertDocumentResponse{ID: req.ID}, nil
		},
	}
	tbl := NewCollectionTable(svc, "mydb", "users", map[string]string{"name": "VARCHAR"}, nil)
	ctx := newTestContext()

	err := tbl.Updater(ctx).Update(ctx, sqle.Row{uint64(1), "Old"}, sqle.Row{uint64(1), "New"})
	require.Error(t, err)
	assert.True(t, sqle.ErrLockDeadlock.Is(err), "a lost race is MySQL 1213, got %v", err)
	assert.False(t, wrote)

	// A row that disappeared is the same lost race.
	svc.getFn = func(_ context.Context, req *service.GetDocumentRequest) (*service.GetDocumentResponse, error) {
		return nil, &service.CollectionDocumentNotFoundError{Database: req.Database, Collection: req.Collection, ID: req.ID}
	}
	err = tbl.Updater(ctx).Update(ctx, sqle.Row{uint64(1), "Old"}, sqle.Row{uint64(1), "New"})
	assert.True(t, sqle.ErrLockDeadlock.Is(err), "got %v", err)

	// A document that gained a field outside the table's columns is not the
	// document the row describes, even though every column matches.
	svc.getFn = func(_ context.Context, req *service.GetDocumentRequest) (*service.GetDocumentResponse, error) {
		return &service.GetDocumentResponse{ID: req.ID, Document: map[string]interface{}{"name": "Old", "added": "later"}, Revision: "r3"}, nil
	}
	wrote = false
	err = tbl.Updater(ctx).Update(ctx, sqle.Row{uint64(1), "Old"}, sqle.Row{uint64(1), "New"})
	assert.True(t, sqle.ErrLockDeadlock.Is(err), "a field the row cannot see is a conflict, got %v", err)
	assert.False(t, wrote, "the row-shaped write would have dropped the new field")

	// And a guarded write that loses at the store is too.
	svc.getFn = func(_ context.Context, req *service.GetDocumentRequest) (*service.GetDocumentResponse, error) {
		return &service.GetDocumentResponse{ID: req.ID, Document: map[string]interface{}{"name": "Old"}, Revision: "r1"}, nil
	}
	svc.upsertFn = func(_ context.Context, req *service.UpsertDocumentRequest) (*service.UpsertDocumentResponse, error) {
		return nil, &service.CollectionDocumentConflictError{Database: req.Database, Collection: req.Collection, ID: req.ID}
	}
	err = tbl.Updater(ctx).Update(ctx, sqle.Row{uint64(1), "Old"}, sqle.Row{uint64(1), "New"})
	assert.True(t, sqle.ErrLockDeadlock.Is(err), "got %v", err)
}

// TestCollectionTable_Update_KeyChanged pins the ORDER of a
// re-identification: the document is claimed under its new _id first and
// released from the old one only afterwards.
//
// Until go-qrdb#467 this ran the other way round -- delete the old ID, then
// UpdateDocument the new one -- and UpdateDocument requires the document to
// already exist, so the statement failed with a not-found AFTER destroying
// the document it was moving. This test asserted the call order that produced
// that, which is why it needed rewriting rather than merely passing.
func TestCollectionTable_Update_KeyChanged(t *testing.T) {
	var calls []string
	var deletedID, insertedID uint64
	var deleteGuard string
	svc := &mockCollectionService{
		getFn: func(_ context.Context, req *service.GetDocumentRequest) (*service.GetDocumentResponse, error) {
			return &service.GetDocumentResponse{ID: req.ID, Document: map[string]interface{}{"name": "Old"}, Revision: "r1"}, nil
		},
		deleteFn: func(_ context.Context, req *service.DeleteDocumentRequest) (*service.DeleteDocumentResponse, error) {
			calls = append(calls, "delete")
			deletedID = req.ID
			deleteGuard = req.IfRevision
			return &service.DeleteDocumentResponse{Deleted: true}, nil
		},
		insertFn: func(_ context.Context, req *service.InsertDocumentRequest) (*service.InsertDocumentResponse, error) {
			calls = append(calls, "insert")
			insertedID = uint64(req.Document[service.DocumentIDField].(uint64))
			return &service.InsertDocumentResponse{ID: insertedID}, nil
		},
		updateFn: func(_ context.Context, _ *service.UpdateDocumentRequest) (*service.UpdateDocumentResponse, error) {
			calls = append(calls, "update")
			return nil, nil
		},
	}
	tbl := NewCollectionTable(svc, "mydb", "users", map[string]string{"name": "VARCHAR"}, nil)
	ctx := newTestContext()

	updater := tbl.Updater(ctx)
	err := updater.Update(ctx,
		sqle.Row{uint64(1), "Old"},
		sqle.Row{uint64(2), "New"},
	)
	require.NoError(t, err)
	assert.Equal(t, []string{"insert", "delete"}, calls,
		"the new identity must be claimed before the old one is released")
	assert.Equal(t, uint64(2), insertedID, "the new _id is claimed explicitly")
	assert.Equal(t, uint64(1), deletedID)
	assert.Equal(t, "r1", deleteGuard, "the old identity is released only if it is still the row read")
}

// TestCollectionTable_Update_KeyChanged_ConcurrentWriteWithdrawsTheCopy
// covers the release losing its guard: the old document was written by
// somebody else after the statement read it. The copy under the new _id is
// withdrawn -- guarded by the revision the claim wrote -- and the statement
// fails with 1213, so the move neither duplicates the document nor discards
// the concurrent write.
func TestCollectionTable_Update_KeyChanged_ConcurrentWriteWithdrawsTheCopy(t *testing.T) {
	var deletes []service.DeleteDocumentRequest
	svc := &mockCollectionService{
		getFn: func(_ context.Context, req *service.GetDocumentRequest) (*service.GetDocumentResponse, error) {
			return &service.GetDocumentResponse{ID: req.ID, Document: map[string]interface{}{"name": "Old"}, Revision: "r1"}, nil
		},
		insertFn: func(_ context.Context, req *service.InsertDocumentRequest) (*service.InsertDocumentResponse, error) {
			return &service.InsertDocumentResponse{ID: 2, Revision: "claimed"}, nil
		},
		deleteFn: func(_ context.Context, req *service.DeleteDocumentRequest) (*service.DeleteDocumentResponse, error) {
			deletes = append(deletes, *req)
			if req.ID == 1 {
				return nil, &service.CollectionDocumentConflictError{Database: req.Database, Collection: req.Collection, ID: 1}
			}
			return &service.DeleteDocumentResponse{Deleted: true}, nil
		},
	}
	tbl := NewCollectionTable(svc, "mydb", "users", map[string]string{"name": "VARCHAR"}, nil)
	ctx := newTestContext()

	err := tbl.Updater(ctx).Update(ctx, sqle.Row{uint64(1), "Old"}, sqle.Row{uint64(2), "New"})
	require.Error(t, err)
	assert.True(t, sqle.ErrLockDeadlock.Is(err), "got %v", err)
	require.Len(t, deletes, 2)
	assert.Equal(t, uint64(2), deletes[1].ID, "the copy under the new _id is withdrawn")
	assert.Equal(t, "claimed", deletes[1].IfRevision, "only the copy this statement wrote")
}

// TestCollectionTable_Update_KeyChanged_RefusedClaimLeavesTheDocument is the
// half that matters: when the new _id is already taken, nothing is deleted.
func TestCollectionTable_Update_KeyChanged_RefusedClaimLeavesTheDocument(t *testing.T) {
	deleted := false
	svc := &mockCollectionService{
		insertFn: func(_ context.Context, req *service.InsertDocumentRequest) (*service.InsertDocumentResponse, error) {
			return nil, &service.CollectionDocumentExistsError{
				Database: req.Database, Collection: req.Collection, ID: 2, Explicit: true,
			}
		},
		getFn: func(_ context.Context, req *service.GetDocumentRequest) (*service.GetDocumentResponse, error) {
			if req.ID == 1 {
				return &service.GetDocumentResponse{ID: 1, Document: map[string]interface{}{"name": "Old"}, Revision: "r1"}, nil
			}
			return &service.GetDocumentResponse{ID: req.ID, Document: map[string]interface{}{"name": "Occupant"}}, nil
		},
		deleteFn: func(_ context.Context, _ *service.DeleteDocumentRequest) (*service.DeleteDocumentResponse, error) {
			deleted = true
			return &service.DeleteDocumentResponse{Deleted: true}, nil
		},
	}
	tbl := NewCollectionTable(svc, "mydb", "users", map[string]string{"name": "VARCHAR"}, nil)
	ctx := newTestContext()

	err := tbl.Updater(ctx).Update(ctx, sqle.Row{uint64(1), "Old"}, sqle.Row{uint64(2), "New"})
	require.Error(t, err)
	assert.True(t, sqle.ErrPrimaryKeyViolation.Is(err), "a taken _id is a primary key violation")
	assert.False(t, deleted, "a refused re-identification must not delete the original")
}

func TestCollectionTable_Update_InvalidOldKey(t *testing.T) {
	tbl := NewCollectionTable(&mockCollectionService{}, "mydb", "users", nil, nil)
	ctx := newTestContext()

	updater := tbl.Updater(ctx)
	err := updater.Update(ctx, sqle.Row{}, sqle.Row{uint64(1)})
	assert.IsType(t, &InvalidKeyError{}, err)
}

func TestCollectionTable_Update_InvalidNewKey(t *testing.T) {
	tbl := NewCollectionTable(&mockCollectionService{}, "mydb", "users", nil, nil)
	ctx := newTestContext()

	updater := tbl.Updater(ctx)
	err := updater.Update(ctx, sqle.Row{uint64(1)}, sqle.Row{})
	assert.IsType(t, &InvalidKeyError{}, err)
}

// ---------------------------------------------------------------------------
// Replacer tests
// ---------------------------------------------------------------------------

func TestCollectionTable_Replacer(t *testing.T) {
	svc := &mockCollectionService{
		insertFn: func(_ context.Context, _ *service.InsertDocumentRequest) (*service.InsertDocumentResponse, error) {
			return &service.InsertDocumentResponse{ID: 1}, nil
		},
	}
	tbl := NewCollectionTable(svc, "mydb", "users", map[string]string{"name": "VARCHAR"}, nil)
	ctx := newTestContext()

	replacer := tbl.Replacer(ctx)
	require.NotNil(t, replacer)

	err := replacer.Insert(ctx, sqle.Row{nil, "Alice"})
	require.NoError(t, err)
}

// TestCollectionTable_Replacer_GuardedUpsert pins REPLACE INTO's shape on a
// collection table (go-qrdb#497). The first insert is the guarded upsert and
// does all the writing; when it replaced a document it reports the primary
// key violation carrying exactly the displaced document -- which is how
// go-mysql-server counts two affected rows -- and the delete and re-insert
// go-mysql-server then issues for that row write nothing.
func TestCollectionTable_Replacer_GuardedUpsert(t *testing.T) {
	var upserts []service.UpsertDocumentRequest
	deleted := false
	svc := &mockCollectionService{
		upsertFn: func(_ context.Context, req *service.UpsertDocumentRequest) (*service.UpsertDocumentResponse, error) {
			upserts = append(upserts, *req)
			return &service.UpsertDocumentResponse{ID: req.ID, Replaced: true, Previous: map[string]interface{}{"name": "Before"}}, nil
		},
		deleteFn: func(_ context.Context, _ *service.DeleteDocumentRequest) (*service.DeleteDocumentResponse, error) {
			deleted = true
			return &service.DeleteDocumentResponse{Deleted: true}, nil
		},
	}
	tbl := NewCollectionTable(svc, "mydb", "users", map[string]string{"name": "VARCHAR"}, nil)
	ctx := newTestContext()
	replacer := tbl.Replacer(ctx)

	err := replacer.Insert(ctx, sqle.Row{uint64(5), "After"})
	require.Error(t, err)
	require.True(t, sqle.ErrPrimaryKeyViolation.Is(err))
	var ue sqle.UniqueKeyError
	require.True(t, extractUniqueKeyErr(err, &ue))
	assert.Equal(t, sqle.Row{uint64(5), "Before"}, ue.Existing, "the violation carries the displaced document")

	require.NoError(t, replacer.Delete(ctx, ue.Existing))
	require.NoError(t, replacer.Insert(ctx, sqle.Row{uint64(5), "After"}))
	assert.False(t, deleted, "the replacement was already stored; nothing may be deleted")
	require.Len(t, upserts, 1, "exactly one guarded write for the row")
	assert.Equal(t, "After", upserts[0].Document["name"])

	// An insert-shaped outcome reports nothing and writes once.
	svc.upsertFn = func(_ context.Context, req *service.UpsertDocumentRequest) (*service.UpsertDocumentResponse, error) {
		return &service.UpsertDocumentResponse{ID: req.ID}, nil
	}
	require.NoError(t, tbl.Replacer(ctx).Insert(ctx, sqle.Row{uint64(6), "New"}))

	// A guarded write that loses is 1213.
	svc.upsertFn = func(_ context.Context, req *service.UpsertDocumentRequest) (*service.UpsertDocumentResponse, error) {
		return nil, &service.CollectionDocumentConflictError{ID: req.ID}
	}
	err = tbl.Replacer(ctx).Insert(ctx, sqle.Row{uint64(7), "X"})
	assert.True(t, sqle.ErrLockDeadlock.Is(err), "got %v", err)
}

// extractUniqueKeyErr unwraps go-mysql-server's go-errors wrapper, which does
// not take part in errors.As, to reach the UniqueKeyError it carries.
func extractUniqueKeyErr(err error, out *sqle.UniqueKeyError) bool {
	type causer interface{ Cause() error }
	c, ok := err.(causer)
	if !ok {
		return false
	}
	ue, ok := c.Cause().(sqle.UniqueKeyError)
	if ok {
		*out = ue
	}
	return ok
}

// ---------------------------------------------------------------------------
// collectionWriter lifecycle tests
// ---------------------------------------------------------------------------

func TestCollectionWriter_StatementBegin(t *testing.T) {
	w := &collectionWriter{}
	ctx := newTestContext()
	w.StatementBegin(ctx) // should not panic
}

func TestCollectionWriter_DiscardChanges(t *testing.T) {
	w := &collectionWriter{}
	ctx := newTestContext()
	err := w.DiscardChanges(ctx, nil)
	assert.NoError(t, err)
}

func TestCollectionWriter_StatementComplete(t *testing.T) {
	w := &collectionWriter{}
	ctx := newTestContext()
	err := w.StatementComplete(ctx)
	assert.NoError(t, err)
}

func TestCollectionWriter_Close(t *testing.T) {
	w := &collectionWriter{}
	ctx := newTestContext()
	err := w.Close(ctx)
	assert.NoError(t, err)
}

// ---------------------------------------------------------------------------
// extractDocID tests
// ---------------------------------------------------------------------------

func TestExtractDocID_Uint64(t *testing.T) {
	id, err := extractDocID(sqle.Row{uint64(42)})
	require.NoError(t, err)
	assert.Equal(t, uint64(42), id)
}

func TestExtractDocID_Int64(t *testing.T) {
	id, err := extractDocID(sqle.Row{int64(42)})
	require.NoError(t, err)
	assert.Equal(t, uint64(42), id)
}

func TestExtractDocID_Float64(t *testing.T) {
	id, err := extractDocID(sqle.Row{float64(42)})
	require.NoError(t, err)
	assert.Equal(t, uint64(42), id)
}

func TestExtractDocID_String(t *testing.T) {
	id, err := extractDocID(sqle.Row{"42"})
	require.NoError(t, err)
	assert.Equal(t, uint64(42), id)
}

func TestExtractDocID_InvalidString(t *testing.T) {
	_, err := extractDocID(sqle.Row{"notanumber"})
	assert.IsType(t, &InvalidKeyError{}, err)
}

func TestExtractDocID_Nil(t *testing.T) {
	_, err := extractDocID(sqle.Row{nil})
	assert.IsType(t, &InvalidKeyError{}, err)
}

func TestExtractDocID_EmptyRow(t *testing.T) {
	_, err := extractDocID(sqle.Row{})
	assert.IsType(t, &InvalidKeyError{}, err)
}

func TestExtractDocID_UnsupportedType(t *testing.T) {
	_, err := extractDocID(sqle.Row{true})
	assert.IsType(t, &InvalidKeyError{}, err)
}

// ---------------------------------------------------------------------------
// Schema builder tests
// ---------------------------------------------------------------------------

func TestBuildCollectionSchema_WithFields(t *testing.T) {
	schema, fields := buildCollectionSchema("users", map[string]string{
		"name":   "VARCHAR",
		"age":    "DOUBLE",
		"active": "BOOLEAN",
	})

	assert.Len(t, schema, 4) // _id + 3 fields
	assert.Equal(t, "_id", schema[0].Name)
	assert.Equal(t, []string{"active", "age", "name"}, fields)
}

func TestBuildCollectionSchema_Empty(t *testing.T) {
	schema, fields := buildCollectionSchema("empty", map[string]string{})
	assert.Len(t, schema, 1) // only _id
	assert.Empty(t, fields)
}

func TestBuildCollectionSchema_NilMap(t *testing.T) {
	schema, fields := buildCollectionSchema("nil", nil)
	assert.Len(t, schema, 1) // only _id
	assert.Empty(t, fields)
}

func TestSQLTypeFromString(t *testing.T) {
	tests := []struct {
		input  string
		notNil bool
	}{
		{"VARCHAR", true},
		{"DOUBLE", true},
		{"BOOLEAN", true},
		{"BIGINT", true},
		{"JSON", true},
		{"UNKNOWN", true}, // defaults to VARCHAR
	}
	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			result := sqlTypeFromString(tt.input)
			assert.NotNil(t, result)
		})
	}
}

// ---------------------------------------------------------------------------
// coerceToSQL tests
// ---------------------------------------------------------------------------

func TestCoerceToSQL_Passthrough(t *testing.T) {
	assert.Equal(t, "hello", coerceToSQL("hello"))
	assert.Equal(t, float64(42), coerceToSQL(float64(42)))
	assert.Equal(t, true, coerceToSQL(true))
}

func TestCoerceToSQL_Map(t *testing.T) {
	result := coerceToSQL(map[string]interface{}{"a": "b"})
	assert.Equal(t, `{"a":"b"}`, result)
}

func TestCoerceToSQL_Slice(t *testing.T) {
	result := coerceToSQL([]interface{}{1, 2, 3})
	assert.Equal(t, `[1,2,3]`, result)
}

// ---------------------------------------------------------------------------
// collectionPartition tests
// ---------------------------------------------------------------------------

func TestCollectionPartition_Key(t *testing.T) {
	p := &collectionPartition{}
	assert.Equal(t, []byte("default"), p.Key())
}

// ---------------------------------------------------------------------------
// collectionRowIter tests
// ---------------------------------------------------------------------------

func TestCollectionRowIter_Empty(t *testing.T) {
	iter := &collectionRowIter{}
	ctx := newTestContext()
	_, err := iter.Next(ctx)
	assert.ErrorIs(t, err, io.EOF)
}

func TestCollectionRowIter_IteratesAll(t *testing.T) {
	rows := []sqle.Row{
		{uint64(1), "a"},
		{uint64(2), "b"},
	}
	iter := &collectionRowIter{rows: rows}
	ctx := newTestContext()

	r1, err := iter.Next(ctx)
	require.NoError(t, err)
	assert.Equal(t, rows[0], r1)

	r2, err := iter.Next(ctx)
	require.NoError(t, err)
	assert.Equal(t, rows[1], r2)

	_, err = iter.Next(ctx)
	assert.ErrorIs(t, err, io.EOF)
}

func TestCollectionRowIter_Close(t *testing.T) {
	iter := &collectionRowIter{rows: []sqle.Row{{uint64(1)}}}
	ctx := newTestContext()
	err := iter.Close(ctx)
	require.NoError(t, err)
	assert.Nil(t, iter.rows)
}

// ---------------------------------------------------------------------------
// rowToDocument tests
// ---------------------------------------------------------------------------

func TestRowToDocument(t *testing.T) {
	w := &collectionWriter{
		fieldOrder: []string{"age", "email", "name"},
	}

	doc := w.rowToDocument(sqle.Row{uint64(1), float64(30), "alice@test.com", "Alice"})
	assert.Equal(t, float64(30), doc["age"])
	assert.Equal(t, "alice@test.com", doc["email"])
	assert.Equal(t, "Alice", doc["name"])
}

func TestRowToDocument_NilValues(t *testing.T) {
	w := &collectionWriter{
		fieldOrder: []string{"age", "name"},
	}

	doc := w.rowToDocument(sqle.Row{uint64(1), nil, "Bob"})
	_, ageExists := doc["age"]
	assert.False(t, ageExists)
	assert.Equal(t, "Bob", doc["name"])
}

func TestRowToDocument_ShortRow(t *testing.T) {
	w := &collectionWriter{
		fieldOrder: []string{"age", "name", "email"},
	}

	doc := w.rowToDocument(sqle.Row{uint64(1), float64(25)})
	assert.Equal(t, float64(25), doc["age"])
	_, nameExists := doc["name"]
	assert.False(t, nameExists)
}
