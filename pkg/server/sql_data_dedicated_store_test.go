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

package server

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/store"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// storedCollationKey is where ALTER DATABASE ... COLLATE keeps a database's
// collation.
const storedCollationKey = "__sys:db/collation"

// objstoreKV returns the key-value service a registry resolves for a
// `backend: objstore` database, on a standalone node whose activation ledger
// is in ledgerDir.
func objstoreKV(t *testing.T, ledgerDir string) service.KVServicer {
	t.Helper()
	machine := store.NewMVCCStateMachine(&pebble.Options{FS: vfs.NewMem()})
	if _, err := machine.Open(context.Background(), "/node", make(chan struct{})); err != nil {
		t.Fatalf("open state machine: %v", err)
	}
	host := backend.NewLocalBackendWithLedger(machine, featuregate.NewDataLedger(ledgerDir))
	t.Cleanup(func() { _ = host.Close() })

	dbReg := NewDatabaseServiceRegistry("system")
	dbReg.Register("system", &DatabaseServices{Name: "system", KV: service.NewKVService(host, 1)})
	mgr, _, _ := newObjstoreBarrierDatabase(t, "lake")
	kv, err := NewRESTServiceRegistry(dbReg, nil, tenantid.System, WithRegistryDatabaseManager(mgr)).KVService(tenantid.System, "lake")
	if err != nil {
		t.Fatalf("KVService: %v", err)
	}
	return kv
}

// A database with a store of its own keeps its collation in the node's data
// directory, so the node's ledger records sql-data for it, and for no ordinary
// key of that database.
func TestObjstoreDatabase_CollationRecordsSQLData(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	kv := objstoreKV(t, dir)
	recorded := func() bool {
		t.Helper()
		features, err := featuregate.ReadLedger(dir)
		if err != nil {
			t.Fatalf("read ledger: %v", err)
		}
		return slices.Contains(features, featuregate.SQLData)
	}

	if err := kv.Put(ctx, "plain", []byte("v")); err != nil {
		t.Fatalf("Put of an ordinary key: %v", err)
	}
	if recorded() {
		t.Fatal("an ordinary key recorded sql-data")
	}
	if err := kv.Put(ctx, storedCollationKey, []byte("utf8mb4_bin")); err != nil {
		t.Fatalf("Put of the collation: %v", err)
	}
	if !recorded() {
		t.Fatal("the collation was stored without sql-data recorded")
	}
}

// A collation the node cannot record sql-data for is refused and not stored.
func TestObjstoreDatabase_UnrecordedCollationIsRefused(t *testing.T) {
	ctx := context.Background()
	notADir := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(notADir, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	kv := objstoreKV(t, notADir)

	var ledgerErr *featuregate.LedgerError
	if err := kv.Put(ctx, storedCollationKey, []byte("utf8mb4_bin")); !errors.As(err, &ledgerErr) {
		t.Fatalf("Put of the collation: %v; want *featuregate.LedgerError", err)
	}
	var notFound *service.KeyNotFoundError
	if got, err := kv.Get(ctx, storedCollationKey); !errors.As(err, &notFound) {
		t.Fatalf("Get of the refused collation = %q, %v; want *service.KeyNotFoundError", got, err)
	}
}
