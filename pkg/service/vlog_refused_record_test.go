// Copyright 2026 Jeremy Hahn

//go:build qrdb_vlog

package service

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/database/objstoredb"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// unreachedLogResolver fails the test when a log request reaches a group.
type unreachedLogResolver struct{ t *testing.T }

func (r unreachedLogResolver) ResolveAuditShard(context.Context, string) (Host, uint64, error) {
	r.t.Error("a log request on a refused record reached the tenant's group")
	return nil, 0, errors.New("unreached")
}

// A record this node registered but refuses to open (here an objstore
// database another node writes) serves no verifiable log: a read and an
// append are refused with the record's open refusal before any group is
// resolved, so the placeholder's BarrierEnabled=false never routes them to
// the tenant's group as plain logs.
func TestLogService_RefusesARecordTheNodeDoesNotServe(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "acme")
	dataDir := t.TempDir()
	root := filepath.Join(t.TempDir(), "objects")

	first := databasetest.NewManager(nil, dataDir, database.WithBackendFactory(objstoredb.NewBackendFactory()))
	if _, err := first.Create(database.DatabaseConfig{
		TenantID: "acme",
		Name:     "blobs",
		Backend:  database.BackendObjstore,
		Objstore: &database.DatabaseObjstoreConfig{Provider: "local", Settings: map[string]string{"path": root}},
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	next := databasetest.NewManager(nil, dataDir, database.WithBackendFactory(objstoredb.NewBackendFactory()))
	t.Cleanup(func() { _ = next.Close() })
	next.SetLocalNode("node-b")
	if err := next.OpenAll(context.Background()); err != nil {
		t.Fatalf("OpenAll: %v", err)
	}

	svc, err := NewLogService(LogServiceConfig{Resolver: unreachedLogResolver{t: t}, Databases: next})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	ref := LogRef{Database: "blobs", Log: "events"}
	var refused *database.SingleWriterBackendError
	if _, err := svc.Append(ctx, &AppendRequest{LogRef: ref, Entries: [][]byte{[]byte("e")}}); !errors.As(err, &refused) {
		t.Fatalf("Append on a refused record = %v, want *database.SingleWriterBackendError", err)
	}
	if _, err := svc.GetEntries(ctx, &GetEntriesRequest{LogRef: ref, Limit: 1}); !errors.As(err, &refused) {
		t.Fatalf("GetEntries on a refused record = %v, want *database.SingleWriterBackendError", err)
	}
	if _, err := svc.Head(ctx, &HeadRequest{LogRef: ref}); !errors.As(err, &refused) {
		t.Fatalf("Head on a refused record = %v, want *database.SingleWriterBackendError", err)
	}
}
