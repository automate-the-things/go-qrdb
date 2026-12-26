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

package database

import (
	"context"
	"os"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// ObjstoreStore names the store of one objstore-backed database.
type ObjstoreStore struct {
	// TenantID and Name identify the database for errors and logs. Neither
	// is ever part of an object name.
	TenantID, Name string
	// DataDir is the database's data directory: the store keeps its local
	// state (WAL, MANIFEST, cache, markers) under it.
	DataDir string
	// Root, when set, is DataDir opened by a drop that proved it the
	// database's own (invariants D1 and D4, docs/plans/923.md): Destroy
	// reads and removes the store's local state through it alone, so a
	// directory renamed into DataDir's place meanwhile is never touched.
	// The caller closes it.
	Root *os.Root
}

// ObjstoreOpener opens and reclaims the store of an objstore-backed database
// (backend "objstore"). The node supplies it (WithObjstoreOpener); this
// package imports no go-objstore and no Pebble remote storage, so an embedder
// that never uses the backend carries neither.
type ObjstoreOpener interface {
	// Open opens the database's store, creating it on first use.
	Open(s ObjstoreStore) (storage.Storage, error)
	// Destroy deletes the store's bucket objects and its local state. The
	// store must be closed. Destroy is idempotent: a store already gone is
	// success.
	Destroy(ctx context.Context, s ObjstoreStore) error
}

// WithObjstoreOpener sets the opener a Manager's default backend factory uses
// for databases with backend "objstore", and the Manager uses to reclaim
// their stores on drop and on a failed create. With none, such a database is
// refused with *ObjstoreOpenerRequiredError.
func WithObjstoreOpener(o ObjstoreOpener) ManagerOption {
	return func(m *Manager) {
		m.objstore = o
	}
}

// objstoreStoreFor names the store of the database cfg describes, whose data
// directory is dataDir.
func objstoreStoreFor(cfg DatabaseConfig, dataDir string) ObjstoreStore {
	return ObjstoreStore{TenantID: cfg.TenantID, Name: cfg.Name, DataDir: dataDir}
}
