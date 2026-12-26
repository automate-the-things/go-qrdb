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

package sqlitevfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// ErrNilAdmissionChecker is returned by Admit when a new database needs a
// check and the entitlement or quota checker is nil: admission fails closed.
var ErrNilAdmissionChecker = errors.New("sqlitevfs: nil entitlement or quota checker")

// Admit is the creation gate of Q5 A (docs/sqlite-vfs/architecture.md): a
// tenant may create a SQLite database in its page store only with the
// quota.FeatureSQLiteVFS entitlement and while its count of databases is
// under its quota.ResourceSQLiteDatabases limit.
//
// Admit takes the tenant's Backend and checkers as inputs and picks no place
// where a Store is constructed. The page store lives in the application, so
// its caller is the server's write-path gate: the commit or staged publish
// that puts a database's meta record while none is live is admitted here
// before it is applied (pkg/server, withSQLiteAdmission). It validates db first
// (ValidateDatabaseName). A database whose meta record is live at the newest
// revision already exists, and opening it is not creation: Admit returns nil
// without either check. Otherwise it calls ents.CheckFeature (a
// *quota.EntitlementError is returned unchanged) and then lim.Check for
// quota.ResourceSQLiteDatabases (a *quota.ExceededError likewise). The
// server's counter for that resource is the tenant's persisted
// sqlite_databases usage, which the gate moves by one on each create and
// drop; CountDatabases counts the same databases from the Backend. The
// system tenant is implicitly entitled and
// uncapped, as tenant.Service.CheckFeature treats it.
//
// Admit does not create the database: its first committed Txn does. The
// check and that commit are not atomic, so two concurrent creators can both
// pass at the limit minus one; the count cap is a soft bound on growth by
// design, and the tenant's storage quota is the hard bound.
func Admit(ctx context.Context, b Backend, tenantID, db string, ents quota.EntitlementChecker, lim quota.Checker) error {
	metaKey, err := MetaKey(db)
	if err != nil {
		return err
	}
	if b == nil {
		return ErrNilBackend
	}
	rev, err := b.Revision(ctx)
	if err != nil {
		return fmt.Errorf("sqlitevfs: admit %q: %w", db, err)
	}
	_, found, err := b.GetAt(ctx, metaKey, rev)
	if err != nil {
		return fmt.Errorf("sqlitevfs: admit %q: read meta at revision %d: %w", db, rev, err)
	}
	if found || tenantid.IsSystem(tenantID) {
		return nil
	}
	if ents == nil || lim == nil {
		return ErrNilAdmissionChecker
	}
	if err := ents.CheckFeature(ctx, tenantID, quota.FeatureSQLiteVFS); err != nil {
		return err
	}
	return lim.Check(ctx, tenantID, quota.ResourceSQLiteDatabases)
}

// CountDatabases returns the number of databases in b's page store at its
// newest revision: the keys under sqlite/ that are a meta record
// (sqlite/<db>/meta). Page, stage and writer keys never count, including a
// page key whose page-number bytes happen to spell "meta", since a database
// name holds no '/'. It is the quota.ResourceSQLiteDatabases counter for the
// tenant whose scope b reads.
func CountDatabases(ctx context.Context, b Backend) (int64, error) {
	if b == nil {
		return 0, ErrNilBackend
	}
	rev, err := b.Revision(ctx)
	if err != nil {
		return 0, fmt.Errorf("sqlitevfs: count databases: %w", err)
	}
	keys, err := b.Keys(ctx, []byte(keyRoot), rev)
	if err != nil {
		return 0, fmt.Errorf("sqlitevfs: count databases: %w", err)
	}
	var n int64
	for _, key := range keys {
		if isMetaKey(key) {
			n++
		}
	}
	return n, nil
}

// isMetaKey reports whether key is MetaKey(db) for a database db that
// DatabaseOfKey names: the predicate admission uses, so CountDatabases
// counts exactly the databases admission would see (never ".", "..", an
// over-long name or one with a control byte).
func isMetaKey(key []byte) bool {
	db, ok := DatabaseOfKey(key)
	if !ok {
		return false
	}
	meta, err := MetaKey(db)
	return err == nil && bytes.Equal(key, meta)
}

// DatabaseOfKey returns the name of the database a key of the package's
// layout belongs to: for any key under sqlite/<db>/ (meta, pages, stage
// keys) it is <db> and true. Any other key is "" and false. A restore uses
// it to find the databases whose keys it touched.
func DatabaseOfKey(key []byte) (string, bool) {
	if !bytes.HasPrefix(key, []byte(keyRoot)) {
		return "", false
	}
	rest := key[len(keyRoot):]
	end := bytes.IndexByte(rest, '/')
	if end <= 0 {
		return "", false
	}
	name := string(rest[:end])
	if ValidateDatabaseName(name) != nil {
		return "", false
	}
	return name, true
}
