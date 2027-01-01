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

package service_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/store"
)

// sqlLedgerSM is a real MVCC state machine that counts its applies, and those
// that ran while the ledger under dir did not yet record sql-data.
type sqlLedgerSM struct {
	*store.MVCCStateMachine
	dir                 string
	applies, unrecorded atomic.Int64
}

func (m *sqlLedgerSM) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	recorded, err := featuregate.ReadLedger(m.dir)
	if err != nil {
		return err
	}
	m.applies.Add(1)
	if !slices.Contains(recorded, featuregate.SQLData) {
		m.unrecorded.Add(1)
	}
	return m.MVCCStateMachine.Update(ctx, entries, results)
}

// newSQLLedgerHost returns a single-process host that keeps its ledger in
// ledgerDir, over a state machine that reads the ledger in readDir.
func newSQLLedgerHost(t *testing.T, ledgerDir, readDir string) (*backend.LocalBackend, *sqlLedgerSM) {
	t.Helper()
	machine := store.NewMVCCStateMachine(&pebble.Options{FS: vfs.NewMem()})
	if _, err := machine.Open(context.Background(), "/sql", make(chan struct{})); err != nil {
		t.Fatalf("open state machine: %v", err)
	}
	probe := &sqlLedgerSM{MVCCStateMachine: machine, dir: readDir}
	host := backend.NewLocalBackendWithLedger(probe, featuregate.NewDataLedger(ledgerDir))
	t.Cleanup(func() { _ = host.Close() })
	return host, probe
}

func newSQLTables(host service.Host) *service.TableService {
	mvcc := service.NewMVCCKVService(host, 1)
	txn := service.NewTransactionService(host, 1)
	return service.NewTableService(service.NewKVService(host, 1), mvcc, txn, service.NewSequenceService(mvcc, txn))
}

func createOrders(host service.Host) error {
	_, err := newSQLTables(host).CreateTable(context.Background(), &service.CreateTableRequest{
		Database:   "shop",
		Name:       "orders",
		Columns:    []service.ColumnDef{{Name: "id", Type: "bigint"}},
		PrimaryKey: []service.PKColumn{{Name: "id"}},
	})
	return err
}

func sqlRecorded(t *testing.T, dir string) bool {
	t.Helper()
	recorded, err := featuregate.ReadLedger(dir)
	if err != nil {
		t.Fatalf("read ledger: %v", err)
	}
	return slices.Contains(recorded, featuregate.SQLData)
}

// A fresh directory's ledger names no sql-data until the first table is
// created, whatever is read or written as plain KV before, and names it before
// any part of that table is applied, so before the write is acknowledged.
func TestSQLData_RecordedBeforeTheFirstTable(t *testing.T) {
	dir := t.TempDir()
	host, probe := newSQLLedgerHost(t, dir, dir)
	ctx := context.Background()

	if err := service.NewKVService(host, 1).Put(ctx, "plain", []byte("v")); err != nil {
		t.Fatalf("plain Put: %v", err)
	}
	if _, err := newSQLTables(host).ListTables(ctx, "shop"); err != nil {
		t.Fatalf("ListTables: %v", err)
	}
	if _, err := newSQLTables(host).GetTable(ctx, "shop", "orders"); err == nil {
		t.Fatal("GetTable found a table nothing created")
	}
	if sqlRecorded(t, dir) {
		t.Fatal("sql-data recorded before any SQL write")
	}

	plain := probe.applies.Load()
	probe.unrecorded.Store(0)
	if err := createOrders(host); err != nil {
		t.Fatalf("CreateTable: %v", err)
	}
	if probe.applies.Load() == plain {
		t.Fatal("CreateTable applied nothing")
	}
	if n := probe.unrecorded.Load(); n != 0 {
		t.Fatalf("%d SQL applies ran before sql-data was recorded", n)
	}
	if !sqlRecorded(t, dir) {
		t.Fatal("CreateTable acknowledged without sql-data recorded")
	}
}

// The SQL engine writes rows through the transaction service, past
// TableService: the first of those records sql-data as well.
func TestSQLData_RecordedBeforeTheFirstRow(t *testing.T) {
	dir := t.TempDir()
	host, probe := newSQLLedgerHost(t, dir, dir)
	row := service.Op{Type: service.OpPut, Key: []byte("acme/shop/__tbl:1:1"), Value: []byte("v")}
	if _, err := service.NewTransactionService(host, 1).Execute(context.Background(), nil, []service.Op{row}, nil); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if probe.applies.Load() != 1 || probe.unrecorded.Load() != 0 || !sqlRecorded(t, dir) {
		t.Fatalf("applies %d, unrecorded %d, recorded %v; want one apply with sql-data recorded",
			probe.applies.Load(), probe.unrecorded.Load(), sqlRecorded(t, dir))
	}
}

// A view, a sequence and an index entry are SQL data too: whichever of them a
// fresh directory holds first, sql-data is recorded before it is applied.
func TestSQLData_RecordedBeforeTheFirstOfEachKind(t *testing.T) {
	writes := map[string]func(context.Context, service.Host) error{
		"view": func(ctx context.Context, host service.Host) error {
			_, err := newSQLTables(host).CreateView(ctx, &service.CreateViewRequest{
				Database: "shop", Name: "recent", SelectStatement: "SELECT 1",
			})
			return err
		},
		"sequence": func(ctx context.Context, host service.Host) error {
			mvcc := service.NewMVCCKVService(host, 1)
			sequences := service.NewSequenceService(mvcc, service.NewTransactionService(host, 1))
			_, _, err := sequences.Allocate(ctx, "shop", "order_ids", 1)
			return err
		},
		"grant": func(ctx context.Context, host service.Host) error {
			mvcc := service.NewMVCCKVService(host, 1)
			privileges := service.NewPrivilegeService(service.NewKVService(host, 1), mvcc, service.NewTransactionService(host, 1))
			return privileges.Grant(ctx, &service.GrantPrivilegesRequest{
				Database: "shop", Grantee: "app", Grants: []service.PrivilegeGrant{{Table: "orders", Privileges: service.PrivilegeSelect}},
			})
		},
		"index entry": func(ctx context.Context, host service.Host) error {
			entry := service.Op{Type: service.OpPut, Key: []byte("acme/shop/__idx:1:1:a:1"), Value: []byte("v")}
			_, err := service.NewTransactionService(host, 1).Execute(ctx, nil, []service.Op{entry}, nil)
			return err
		},
	}
	for kind, write := range writes {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			host, probe := newSQLLedgerHost(t, dir, dir)
			if sqlRecorded(t, dir) {
				t.Fatal("sql-data recorded in a fresh directory")
			}
			if err := write(context.Background(), host); err != nil {
				t.Fatalf("write: %v", err)
			}
			if probe.applies.Load() == 0 || probe.unrecorded.Load() != 0 || !sqlRecorded(t, dir) {
				t.Fatalf("applies %d, unrecorded %d, recorded %v; want every apply after sql-data is recorded",
					probe.applies.Load(), probe.unrecorded.Load(), sqlRecorded(t, dir))
			}
		})
	}
}

// A move that turns a plain key into SQL data records sql-data before it is
// applied, however little of the SQL key its destination names. A move whose
// keys can never be SQL data records nothing.
func TestMovePrefix_RecordsSQLDataBeforeItCanStoreSome(t *testing.T) {
	for name, tc := range map[string]struct {
		source, dst, moved string
		want               bool
	}{
		"tenant":           {"other/db/staged/shop/__tbl:1:1", "acme/", "acme/shop/__tbl:1:1", true},
		"namespace":        {"other/db/staged/__tbl:1:1", "acme/shop/", "acme/shop/__tbl:1:1", true},
		"scoped partial":   {"other/db/staged/l:1:1", "acme/shop/__tb", "acme/shop/__tbl:1:1", true},
		"unscoped partial": {"other/db/staged/l:1:1", "__tb", "__tbl:1:1", true},
		"ordinary":         {"other/db/staged/__tbl:1:1", "acme/shop/moved/", "acme/shop/moved/__tbl:1:1", false},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			host, probe := newSQLLedgerHost(t, dir, dir)
			mvcc := service.NewMVCCKVService(host, 1).(*service.MVCCKVService)
			if err := mvcc.Put(ctx, tc.source, []byte("v")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			if sqlRecorded(t, dir) {
				t.Fatal("sql-data recorded by the write of a plain key")
			}
			probe.unrecorded.Store(0)
			if _, err := mvcc.MovePrefix(ctx, &service.MovePrefixRequest{Src: "other/db/staged/", Dst: tc.dst, ExpectedKeys: 1}); err != nil {
				t.Fatalf("MovePrefix: %v", err)
			}
			if _, err := mvcc.Get(ctx, tc.moved); err != nil {
				t.Fatalf("Get moved key: %v", err)
			}
			if got := sqlRecorded(t, dir); got != tc.want {
				t.Fatalf("sql-data recorded %v, want %v", got, tc.want)
			}
			if n := probe.unrecorded.Load(); tc.want && n != 0 {
				t.Fatalf("%d applies ran before sql-data was recorded", n)
			}
		})
	}
}

// A SQL write whose feature cannot be recorded is refused and applies nothing.
func TestSQLData_FailedRecordRefusesTheWrite(t *testing.T) {
	parent := t.TempDir()
	notADir := filepath.Join(parent, "not-a-dir")
	if err := os.WriteFile(notADir, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	host, probe := newSQLLedgerHost(t, notADir, parent)

	var ledgerErr *featuregate.LedgerError
	if err := createOrders(host); !errors.As(err, &ledgerErr) {
		t.Fatalf("CreateTable err %v; want *featuregate.LedgerError", err)
	}
	if n := probe.applies.Load(); n != 0 {
		t.Fatalf("%d applies; a refused SQL write must apply nothing", n)
	}
}
