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
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/store"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// storedSQLKey matches the SQL keys the tests of this file store.
var storedSQLKey = regexp.MustCompile(`^([^/]+/[^/]+/)?__(tbl|idx|seq|sys):`)

// sqlLedgerSM is a real MVCC state machine that counts its applies, and those
// that left a SQL key stored although the ledger under dir did not record
// sql-data when they started.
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
	if err := m.MVCCStateMachine.Update(ctx, entries, results); err != nil || slices.Contains(recorded, featuregate.SQLData) {
		return err
	}
	stored, err := m.Lookup(ctx, service.MVCCRangeQuery{Start: []byte{0}, End: []byte{0xff}, KeysOnly: true})
	if err != nil {
		return err
	}
	if slices.ContainsFunc(stored.(*service.MVCCRangeResult).KeyValues, func(kv *service.KeyValue) bool { return storedSQLKey.Match(kv.Key) }) {
		m.unrecorded.Add(1)
	}
	return nil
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
		"ordinary key to a prefix a SQL key can start with": {"other/db/staged/item", "live/", "live/item", false},
		"ordinary key to a namespace":                       {"other/db/staged/item", "acme/shop/", "acme/shop/item", false},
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

// listingHost runs listed after each listing of a move's source, before the
// move itself is proposed.
type listingHost struct {
	*backend.LocalBackend
	listed func(n int)
	n      int
}

func (h *listingHost) SyncRead(ctx context.Context, shardID uint64, query any) (any, error) {
	result, err := h.LocalBackend.SyncRead(ctx, shardID, query)
	if q, ok := query.(service.MVCCRangeQuery); ok && string(q.Start) == "staged/" {
		h.n++
		h.listed(h.n)
	}
	return result, err
}

// inactiveListingHost is a listingHost of a cluster that has not activated
// sql-data.
type inactiveListingHost struct{ *listingHost }

func (inactiveListingHost) NodeIdentity() string { return "node-1" }

func (inactiveListingHost) RecordDataFeature(shardID uint64, f feature.Feature) error {
	return &feature.NotActiveError{Feature: f, ShardID: shardID}
}

// A move of ordinary keys moves no SQL key that was written to its source
// after the service looked at it, unless sql-data is recorded first. A
// cluster that has not activated sql-data never moves one.
func TestMovePrefix_AWriteAfterTheCheckMovesNoSQLDataUnrecorded(t *testing.T) {
	type outcome struct {
		moved    string // the key the destination holds after the move, if any
		recorded bool
		err      any // what errors.As finds in the move's error, or nil
	}
	for name, tc := range map[string]struct {
		expected   int64
		compares   []service.Compare
		listed     func(t *testing.T, kv service.KVServicer, n int)
		standalone outcome
		cluster    outcome
	}{
		"nothing": {
			expected:   1,
			standalone: outcome{moved: "acme/shop/item"},
			cluster:    outcome{moved: "acme/shop/item"},
		},
		"a SQL key takes the place of the listed one": {
			expected: 1,
			listed: func(t *testing.T, kv service.KVServicer, n int) {
				if n == 1 {
					replaceKey(t, kv, "staged/item", "staged/__tbl:1:1")
				}
			},
			standalone: outcome{moved: "acme/shop/__tbl:1:1", recorded: true},
			cluster:    outcome{err: new(*feature.NotActiveError)},
		},
		"a SQL key joins the listed one": {
			expected:   1,
			listed:     func(t *testing.T, kv service.KVServicer, _ int) { replaceKey(t, kv, "", "staged/__tbl:1:1") },
			standalone: outcome{err: new(*service.CommandConflictError)},
			cluster:    outcome{err: new(*service.CommandConflictError)},
		},
		"a SQL key makes up the expected count": {
			expected:   2,
			listed:     func(t *testing.T, kv service.KVServicer, _ int) { replaceKey(t, kv, "", "staged/__tbl:1:1") },
			standalone: outcome{err: new(*service.CommandConflictError)},
			cluster:    outcome{err: new(*service.CommandConflictError)},
		},
		"the listed key is replaced every time": {
			expected: 1,
			listed: func(t *testing.T, kv service.KVServicer, n int) {
				from := "staged/item"
				if n > 1 {
					from = fmt.Sprintf("staged/item%d", n-1)
				}
				replaceKey(t, kv, from, fmt.Sprintf("staged/item%d", n))
			},
			standalone: outcome{moved: "acme/shop/item3", recorded: true},
			cluster:    outcome{err: new(*feature.NotActiveError)},
		},
		"the caller's compare does not hold": {
			expected:   1,
			compares:   []service.Compare{{Key: []byte("staged/item"), Target: service.CompareVersion, Result: service.CompareEqual}},
			standalone: outcome{err: new(*service.WriteGuardRefusedError)},
			cluster:    outcome{err: new(*service.WriteGuardRefusedError)},
		},
		"the caller's compare does not hold for a wrong count": {
			expected:   2,
			compares:   []service.Compare{{Key: []byte("latch"), Target: service.CompareVersion, Result: service.CompareGreater}},
			standalone: outcome{err: new(*service.WriteGuardRefusedError)},
			cluster:    outcome{err: new(*service.WriteGuardRefusedError)},
		},
	} {
		for _, clustered := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/cluster=%v", name, clustered), func(t *testing.T) {
				ctx := context.Background()
				dir := t.TempDir()
				local, probe := newSQLLedgerHost(t, dir, dir)
				kv := service.NewMVCCKVService(local, 1)
				replaceKey(t, kv, "", "staged/item")
				listing := &listingHost{LocalBackend: local, listed: func(n int) {
					if tc.listed != nil {
						tc.listed(t, kv, n)
					}
				}}
				var host service.Host = listing
				want := tc.standalone
				if clustered {
					host, want = inactiveListingHost{listing}, tc.cluster
				}

				_, err := service.NewMVCCKVService(host, 1).(*service.MVCCKVService).MovePrefix(ctx,
					&service.MovePrefixRequest{Src: "staged/", Dst: "acme/shop/", ExpectedKeys: tc.expected, Compares: tc.compares})
				if want.err == nil && err != nil || want.err != nil && !errors.As(err, want.err) {
					t.Fatalf("MovePrefix err %v, want %T", err, want.err)
				}
				moved, err := kv.ListAll(ctx, "acme/shop/")
				if err != nil {
					t.Fatalf("ListAll: %v", err)
				}
				if got := strings.Join(moved, " "); got != want.moved {
					t.Fatalf("destination holds %q, want %q", got, want.moved)
				}
				if got := sqlRecorded(t, dir); got != want.recorded || probe.unrecorded.Load() != 0 {
					t.Fatalf("recorded %v, want %v; %d applies stored SQL data unrecorded", got, want.recorded, probe.unrecorded.Load())
				}
			})
		}
	}
}

// replaceKey deletes old, unless it is empty, and puts next.
func replaceKey(t *testing.T, kv service.KVServicer, old, next string) {
	t.Helper()
	if old != "" {
		if err := kv.Delete(context.Background(), old); err != nil {
			t.Fatalf("Delete %s: %v", old, err)
		}
	}
	if err := kv.Put(context.Background(), next, []byte("v")); err != nil {
		t.Fatalf("Put %s: %v", next, err)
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
	if n := probe.unrecorded.Load(); n != 0 {
		t.Fatalf("%d applies stored SQL data; a refused SQL write must store none", n)
	}
	key := "acme/shop/__tbl:1:1"
	if err := service.NewKVService(host, 1).Put(context.Background(), key, []byte("v")); !errors.As(err, &ledgerErr) {
		t.Fatalf("Put err %v; want *featuregate.LedgerError", err)
	}
	if _, err := service.NewKVService(host, 1).Get(context.Background(), key); err == nil {
		t.Fatal("a refused SQL write was stored")
	}
}

// ledgerWrite writes row through one service of a host and reports whether
// its condition held.
type ledgerWrite func(ctx context.Context, host service.Host, row string) (bool, error)

// On a fresh directory a SQL write no command can carry records nothing: it
// is refused before the host is asked to record sql-data.
func TestSQLData_AWriteThatCannotBeEncodedRecordsNothing(t *testing.T) {
	put := func(row string) []service.Op {
		return []service.Op{{Type: service.OpPut, Key: []byte(row), Value: []byte("v")}}
	}
	for name, write := range map[string]ledgerWrite{
		"kv put": func(ctx context.Context, h service.Host, row string) (bool, error) {
			return false, service.NewKVService(h, 1).Put(ctx, row, []byte("v"))
		},
		"kv put if absent": func(ctx context.Context, h service.Host, row string) (bool, error) {
			return service.NewKVService(h, 1).PutIfAbsent(ctx, row, []byte("v"))
		},
		"kv put with mode": func(ctx context.Context, h service.Host, row string) (bool, error) {
			return false, service.NewKVService(h, 1).PutWithMode(ctx, row, []byte("v"), writemode.Sync)
		},
		"kv compare and swap": func(ctx context.Context, h service.Host, row string) (bool, error) {
			return service.NewKVService(h, 1).CompareAndSwap(ctx, row, []byte("a"), []byte("v"))
		},
		"mvcc put": func(ctx context.Context, h service.Host, row string) (bool, error) {
			return false, service.NewMVCCKVService(h, 1).Put(ctx, row, []byte("v"))
		},
		"mvcc put if absent": func(ctx context.Context, h service.Host, row string) (bool, error) {
			return service.NewMVCCKVService(h, 1).PutIfAbsent(ctx, row, []byte("v"))
		},
		"mvcc put with mode": func(ctx context.Context, h service.Host, row string) (bool, error) {
			return false, service.NewMVCCKVService(h, 1).PutWithMode(ctx, row, []byte("v"), writemode.Sync)
		},
		"mvcc put with lease": func(ctx context.Context, h service.Host, row string) (bool, error) {
			_, err := service.NewMVCCKVService(h, 1).PutWithLease(ctx, row, []byte("v"), 7)
			return false, err
		},
		"mvcc put with lease and mode": func(ctx context.Context, h service.Host, row string) (bool, error) {
			_, err := service.NewMVCCKVService(h, 1).PutWithLeaseAndMode(ctx, row, []byte("v"), 7, writemode.Sync)
			return false, err
		},
		"mvcc compare and swap": func(ctx context.Context, h service.Host, row string) (bool, error) {
			return service.NewMVCCKVService(h, 1).CompareAndSwap(ctx, row, []byte("a"), []byte("v"))
		},
		"batch": func(ctx context.Context, h service.Host, row string) (bool, error) {
			_, err := service.NewBatchService(h, 1).Execute(ctx, put(row))
			return false, err
		},
		"batch entity": func(ctx context.Context, h service.Host, row string) (bool, error) {
			_, err := service.NewBatchService(h, 1).ExecuteEntity(ctx, &service.BatchEntityRequest{
				Ops: []service.BatchEntityOp{{Type: "put", EntityType: "acme", ID: strings.TrimPrefix(row, "acme/"), Data: []byte("v")}},
			})
			return false, err
		},
		"txn": func(ctx context.Context, h service.Host, row string) (bool, error) {
			_, err := service.NewTransactionService(h, 1).Execute(ctx, nil, put(row), nil)
			return false, err
		},
		"txn entity": func(ctx context.Context, h service.Host, row string) (bool, error) {
			_, err := service.NewTransactionService(h, 1).ExecuteEntity(ctx, &service.TransactionEntityRequest{
				Success: []service.TransactionEntityOp{{Type: "put", EntityType: "acme", ID: strings.TrimPrefix(row, "acme/"), Data: []byte("v")}},
			})
			return false, err
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			host, probe := newSQLLedgerHost(t, dir, dir)
			tooLong := "acme/shop/__tbl:1:" + strings.Repeat("k", protocol.MaxClientKeyLength)
			var refused *service.EncodeRequestError
			if _, err := write(context.Background(), host, tooLong); !errors.As(err, &refused) {
				t.Fatalf("err %v, want *service.EncodeRequestError", err)
			}
			if sqlRecorded(t, dir) || probe.applies.Load() != 0 {
				t.Fatalf("recorded %v after %d applies; want neither", sqlRecorded(t, dir), probe.applies.Load())
			}
		})
	}
}

// On a standalone node a conditional SQL write records sql-data only when its
// condition chooses the SQL write, and then before the row is applied.
func TestSQLData_RecordedOnlyWhenTheConditionHolds(t *testing.T) {
	const row = "acme/shop/__tbl:1:1"
	entity := func(id string) service.TransactionEntityOp {
		return service.TransactionEntityOp{Type: "put", EntityType: "acme", ID: id, Data: []byte("new")}
	}
	put := func(key string) []service.Op {
		return []service.Op{{Type: service.OpPut, Key: []byte(key), Value: []byte("new")}}
	}
	// txn stores the row in one branch and "acme/shop/other" in the other.
	txn := func(rowOnSuccess bool, execute func(context.Context, service.Host, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error)) ledgerWrite {
		return func(ctx context.Context, h service.Host, row string) (bool, error) {
			flag := service.Compare{Key: []byte("flag"), Target: service.CompareValue, Result: service.CompareEqual, Value: []byte("on")}
			success, failure := put(row), put("acme/shop/other")
			if !rowOnSuccess {
				flag.Result = service.CompareNotEqual
				success, failure = failure, success
			}
			resp, err := execute(ctx, h, []service.Compare{flag}, success, failure)
			if err != nil {
				return false, err
			}
			return resp.Succeeded == rowOnSuccess, nil
		}
	}
	execute := func(ctx context.Context, h service.Host, c []service.Compare, s, f []service.Op) (*service.TransactionResponse, error) {
		return service.NewTransactionService(h, 1).Execute(ctx, c, s, f)
	}
	withMode := func(ctx context.Context, h service.Host, c []service.Compare, s, f []service.Op) (*service.TransactionResponse, error) {
		return service.NewTransactionService(h, 1).ExecuteWithMode(ctx, c, s, f, writemode.Sync)
	}
	txnEntity := func(rowOnSuccess bool) ledgerWrite {
		return func(ctx context.Context, h service.Host, row string) (bool, error) {
			req := &service.TransactionEntityRequest{
				Compares: []service.EntityCompare{{EntityType: "acme", ID: "flag", Target: service.CompareValue, Result: service.CompareEqual, Value: []byte("on")}},
				Success:  []service.TransactionEntityOp{entity(strings.TrimPrefix(row, "acme/"))},
				Failure:  []service.TransactionEntityOp{entity("shop/other")},
			}
			if !rowOnSuccess {
				req.Compares[0].Result = service.CompareNotEqual
				req.Success, req.Failure = req.Failure, req.Success
			}
			resp, err := service.NewTransactionService(h, 1).ExecuteEntity(ctx, req)
			if err != nil {
				return false, err
			}
			return resp.Succeeded == rowOnSuccess, nil
		}
	}
	for name, tc := range map[string]struct {
		write ledgerWrite
		other bool // writes "acme/shop/other" when the condition does not hold
	}{
		"kv compare and swap": {write: func(ctx context.Context, h service.Host, row string) (bool, error) {
			// The swap's condition is the plain value the row replaces.
			return service.NewKVService(h, 1).CompareAndSwap(ctx, row, []byte("on"), []byte("new"))
		}},
		"mvcc compare and swap": {write: func(ctx context.Context, h service.Host, row string) (bool, error) {
			return service.NewMVCCKVService(h, 1).CompareAndSwap(ctx, row, []byte("on"), []byte("new"))
		}},
		"txn success":           {write: txn(true, execute), other: true},
		"txn failure":           {write: txn(false, execute), other: true},
		"txn with mode success": {write: txn(true, withMode), other: true},
		"txn with mode failure": {write: txn(false, withMode), other: true},
		"txn entity success":    {write: txnEntity(true), other: true},
		"txn entity failure":    {write: txnEntity(false), other: true},
	} {
		for _, holds := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/%v", name, holds), func(t *testing.T) {
				ctx := context.Background()
				dir := t.TempDir()
				host, probe := newSQLLedgerHost(t, dir, dir)
				if holds {
					// Stored below the services, so nothing records sql-data
					// for the row a swap compares.
					seed := []string{"flag", "acme/flag"}
					if !tc.other {
						seed = []string{row}
					}
					for _, key := range seed {
						cmd, err := protocol.EncodeMVCCPut([]byte(key), []byte("on"), 0)
						if err != nil {
							t.Fatal(err)
						}
						if _, err := host.SyncPropose(ctx, 1, cmd); err != nil {
							t.Fatalf("seed %s: %v", key, err)
						}
					}
				}
				probe.unrecorded.Store(0)

				got, err := tc.write(ctx, host, row)
				if err != nil || got != holds {
					t.Fatalf("write held %v, err %v; want %v", got, err, holds)
				}
				if recorded := sqlRecorded(t, dir); recorded != holds {
					t.Fatalf("sql-data recorded %v, want %v", recorded, holds)
				}
				if tc.other && probe.unrecorded.Load() != 0 {
					t.Fatal("the row was applied before sql-data was recorded")
				}
				kv := service.NewKVService(host, 1)
				if value, err := kv.Get(ctx, row); holds != (err == nil && string(value) == "new") {
					t.Fatalf("row is %q, err %v; stored must be %v", value, err, holds)
				}
				if value, err := kv.Get(ctx, "acme/shop/other"); (tc.other && !holds) != (err == nil && string(value) == "new") {
					t.Fatalf("the other branch's key is %q, err %v", value, err)
				}
			})
		}
	}
}
